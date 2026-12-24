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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.jit.JitUtil;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class SecurityTest extends AbstractCairoTest {
    private static final AtomicInteger nCheckInterruptedCalls = new AtomicInteger();
    private static long circuitBreakerCallLimit = Long.MAX_VALUE;
    private static long circuitBreakerTimeoutDeadline = Long.MAX_VALUE;
    private static SqlCompiler memoryRestrictedCompiler;
    private static CairoEngine memoryRestrictedEngine;
    private static SqlExecutionContext readOnlyExecutionContext;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.getCsvRoot();
        AbstractCairoTest.setUpStatic();
        CairoConfiguration readOnlyConfiguration = new DefaultTestCairoConfiguration(root) {

            @Override
            public int getSqlJoinMetadataPageSize() {
                return 64;
            }

            @Override
            public int getSqlMapMaxResizes() {
                return 2;
            }

            @Override
            public long getSqlSmallMapPageSize() {
                return 64;
            }

            @Override
            public long getSqlSortKeyMaxBytes() {
                return 120;
            }

            @Override
            public long getSqlSortKeyPageSize() {
                return 64;
            }

            @Override
            public long getSqlSortLightValueMaxBytes() {
                return 80;
            }

            @Override
            public long getSqlSortLightValuePageSize() {
                return 32;
            }

            @Override
            public boolean isSqlParallelFilterEnabled() {
                // Async factories use a special circuit breaker (see PageFrameSequence),
                // so we make sure to use a single-threaded factory in this test.
                return false;
            }

            @Override
            public boolean isSqlParallelGroupByEnabled() {
                // Async factories use a special circuit breaker (see PageFrameSequence),
                // so we make sure to use a single-threaded factory in this test.
                return false;
            }
        };
        memoryRestrictedEngine = new CairoEngine(readOnlyConfiguration);
        SqlExecutionCircuitBreaker dummyCircuitBreaker = new SqlExecutionCircuitBreaker() {
            private long deadline;

            @Override
            public void cancel() {
            }

            @Override
            public boolean checkIfTripped() {
                return false;
            }

            @Override
            public AtomicBoolean getCancelledFlag() {
                return null;
            }

            @Override
            public long getFd() {
                return -1L;
            }

            @Override
            public int getState() {
                return SqlExecutionCircuitBreaker.STATE_OK;
            }

            @Override
            public int getState(long millis, long fd) {
                return SqlExecutionCircuitBreaker.STATE_OK;
            }

            @Override
            public long getTimeout() {
                return -1L;
            }

            @Override
            public boolean isThreadSafe() {
                return true;
            }

            @Override
            public boolean isTimerSet() {
                return false;
            }

            @Override
            public void resetTimer() {
                deadline = circuitBreakerTimeoutDeadline;
            }

            @Override
            public void setCancelledFlag(AtomicBoolean cancelledFlag) {

            }

            @Override
            public void statefulThrowExceptionIfTripped() {
                int nCalls = nCheckInterruptedCalls.incrementAndGet();
                long max = circuitBreakerCallLimit;
                if (nCalls > max || MicrosecondClockImpl.INSTANCE.getTicks() > deadline) {
                    throw CairoException.critical(0).put("Interrupting SQL processing, max calls is ").put(max);
                }
            }

            @Override
            public void statefulThrowExceptionIfTrippedNoThrottle() {
                statefulThrowExceptionIfTripped();
            }

            @Override
            public void unsetTimer() {
            }
        };

        readOnlyExecutionContext = new SqlExecutionContextImpl(memoryRestrictedEngine, 1)
                .with(
                        ReadOnlySecurityContext.INSTANCE,
                        bindVariableService,
                        null,
                        -1,
                        dummyCircuitBreaker
                );
        memoryRestrictedCompiler = memoryRestrictedEngine.getSqlCompiler();
    }

    @AfterClass
    public static void tearDownStatic() {
        memoryRestrictedCompiler = Misc.free(memoryRestrictedCompiler);
        memoryRestrictedEngine = Misc.free(memoryRestrictedEngine);
        AbstractCairoTest.tearDownStatic();
    }

    @After
    public void tearDown() throws Exception {
        // we've to close id file, otherwise parent tearDown() fails on TestUtils.removeTestPath(root) in Windows
        memoryRestrictedEngine.getTableIdGenerator().close();
        memoryRestrictedEngine.clear();
        memoryRestrictedEngine.getTableSequencerAPI().releaseInactive();
        memoryRestrictedEngine.closeNameRegistry();
        super.tearDown();
    }

    @Test
    public void testAlterTableDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table balances(cust_id int, ccy symbol, balance double)");

            execute("insert into balances values (1, 'EUR', 140.6)");
            assertQuery("select * from balances")
                    .expectSize()
                    .returns("cust_id\tccy\tbalance\n1\tEUR\t140.6\n");

            assertQuery("alter table balances add column newcol int")
                    .withContext(readOnlyExecutionContext)
                    .noLeakCheck()
                    .failsWith("permission denied");
            assertQuery("select * from balances")
                    .noLeakCheck()
                    .expectSize()
                    .returns("cust_id\tccy\tbalance\n1\tEUR\t140.6\n");
        });
    }

    @Test
    public void testCircuitBreakerTimeout() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tab as (select" +
                    " rnd_double(2) d" +
                    " from long_sequence(1000000))");
            memoryRestrictedEngine.reloadTableNames();

            try {
                setMaxCircuitBreakerChecks(Long.MAX_VALUE);
                circuitBreakerTimeoutDeadline = MicrosecondClockImpl.INSTANCE.getTicks() + 10; // 10ms query timeout
                TestUtils.printSql(
                        engine,
                        readOnlyExecutionContext,
                        "tab order by d",
                        sink
                );
                Assert.fail();
            } catch (Exception ex) {
                Assert.assertTrue(ex.toString().contains("Interrupting SQL processing"));
            } finally {
                circuitBreakerTimeoutDeadline = Long.MAX_VALUE;
            }
        });
    }

    @Test
    public void testCircuitBreakerTimeoutForCrossJoin() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("""
                     CREATE TABLE 'bench' (
                        symbol SYMBOL capacity 256 CACHE,
                        timestamp TIMESTAMP,
                        price DOUBLE,
                        amount DOUBLE
                    ) timestamp (timestamp) PARTITION BY DAY WAL;""");
            execute("""
                    insert into bench
                    select rnd_symbol('a', 'b', 'c') symbol,\s
                    rnd_timestamp('2022-03-08T00:00:00Z', '2022-03-08T23:59:59Z', 0) timestamp,\s
                    rnd_double() price, rnd_double() amount from long_sequence(100000)""");
            drainWalQueue();
            memoryRestrictedEngine.reloadTableNames();

            try {
                setMaxCircuitBreakerChecks(Long.MAX_VALUE);
                circuitBreakerTimeoutDeadline = MicrosecondClockImpl.INSTANCE.getTicks() + 10; // 10ms query timeout
                TestUtils.printSql(
                        engine,
                        readOnlyExecutionContext,
                        """
                                select t1.*, t2.* from (SELECT * FROM bench LIMIT 100000) t1\s
                                join (SELECT * FROM bench LIMIT 100000) t2\s
                                on t1.symbol=concat(t2.price, '') and t1.symbol = cast(t2.symbol as varchar)
                                where t1.timestamp between '2022-03-08T00:00:00Z' and '2022-03-08T23:59:59Z'
                                and t2.timestamp between '2022-03-08T00:00:00Z' and '2022-03-08T23:59:59Z'""",
                        sink
                );
                Assert.fail();
            } catch (Exception ex) {
                Assert.assertTrue(ex.toString().contains("Interrupting SQL processing"));
            } finally {
                circuitBreakerTimeoutDeadline = Long.MAX_VALUE;
            }
        });
    }

    @Test
    public void testCircuitBreakerWithNonKeyedAgg() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(3,3,3,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000000000) ts1" +
                    " from long_sequence(10000)) timestamp(ts1)");

            assertQuery("select sum(d1) from tb1 where d1 < 0.2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum
                            165.6121723103405
                            """);
            Assert.assertTrue(nCheckInterruptedCalls.get() > 0);
            setMaxCircuitBreakerChecks(2);
            assertQuery("select sum(d1) from tb1 where d1 < 0.2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("Interrupting SQL processing, max calls is 2");
        });
    }

    @Test
    public void testCircuitBreakerWithUnion() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(3,3,3,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000000000) ts1" +
                    " from long_sequence(10)) timestamp(ts1)");
            execute("create table tb2 as (select" +
                    " rnd_symbol(20,3,3,20000) sym1," +
                    " rnd_double(2) d2," +
                    " timestamp_sequence(10000000000, 1000000000) ts2" +
                    " from long_sequence(100)) timestamp(ts2)");
            assertQuery("select sym1 from tb1 where d1 < 0.2 union select sym1 from tb2 where d2 < 0.1")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .noRandomAccess()
                    .returns("sym1\nWCP\nICC\nUOJ\nFJG\nOZZ\nGHV\nWEK\nVDZ\nETJ\nUED\n");
            Assert.assertTrue(nCheckInterruptedCalls.get() > 0);
            setMaxCircuitBreakerChecks(2);
            assertQuery("select sym1 from tb1 where d1 < 0.2 union select sym1 from tb2 where d2 < 0.1")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("Interrupting SQL processing, max calls is 2");
        });
    }

    @Test
    public void testCopyDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table testDisallowCopySerial (l long)");
            assertQuery("copy testDisallowCopySerial from '/test-alltypes.csv' with header true")
                    .withContext(readOnlyExecutionContext)
                    .noLeakCheck()
                    .failsWith("permission denied");
        });
    }

    @Test
    public void testCreateLiveViewAuthorizesEveryColumnItsSelectReads() throws Exception {
        // CREATE LIVE VIEW opens no cursor of its SELECT, so it checks the reads of the plan of the SELECT as a plain
        // SELECT checks them as its cursor opens: every column the SELECT names, including one only its filter names,
        // whether or not the plan keeps that filter, and every column the plan scans. A column the SELECT never names
        // needs no permission. The check does not depend on a JIT filter, whose compile opens a page frame cursor.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, y INT, secret INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String window = "count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) rn";
            final String[] selects = {
                    "SELECT ts, x, " + window + " FROM base WHERE y > 0",
                    "SELECT ts, x, " + window + " FROM base WHERE x > 0 OR y > 0 AND 1 = 0"
            };
            // the plan of the second SELECT keeps no filter on y
            assertQuery(selects[1]).noLeakCheck().assertsPlanContaining("filter: 0<x\n");
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                for (String select : selects) {
                    final String sql = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " + select;
                    for (String column : new String[]{"ts", "x", "y"}) {
                        try (SqlExecutionContext context = denyColumnContext(column, jitMode)) {
                            engine.execute(sql, context);
                            Assert.fail(sql + " must need SELECT on " + column);
                        } catch (Exception e) {
                            TestUtils.assertContains(e.getMessage(), "permission denied [table=base, column=" + column + ']');
                        }
                        Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    }
                    try (SqlExecutionContext context = denyColumnContext("secret", jitMode)) {
                        engine.execute(sql, context);
                    }
                    Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    execute("DROP LIVE VIEW lv");
                }
            }
        });
    }

    @Test
    public void testExplainCreateLiveViewAuthorizesEveryColumnItsSelectReads() throws Exception {
        // EXPLAIN CREATE LIVE VIEW opens the cursor of the plan of the SELECT, which checks its reads as a plain SELECT
        // does, and creates nothing
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, y INT, secret INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String window = "count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) rn";
            final String[] selects = {
                    "SELECT ts, x, " + window + " FROM base WHERE y > 0",
                    "SELECT ts, x, " + window + " FROM base WHERE x > 0 OR y > 0 AND 1 = 0"
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                for (String select : selects) {
                    final String sql = "EXPLAIN CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " + select;
                    for (String column : new String[]{"ts", "x", "y"}) {
                        try (SqlExecutionContext context = denyColumnContext(column, jitMode)) {
                            TestUtils.printSql(engine, context, sql, sink);
                            Assert.fail(sql + " must need SELECT on " + column);
                        } catch (Exception e) {
                            TestUtils.assertContains(e.getMessage(), "permission denied [table=base, column=" + column + ']');
                        }
                    }
                    try (SqlExecutionContext context = denyColumnContext("secret", jitMode)) {
                        TestUtils.printSql(engine, context, sql, sink);
                    }
                    TestUtils.assertContains(sink, "Create live view");
                    Assert.assertNull(engine.getTableTokenIfExists("lv"));
                }
            }
        });
    }

    @Test
    public void testFoldedWhereConjunctionsAndTemporalPredicatesAuthorizeColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        a INT,
                        secret INT,
                        secret_ts TIMESTAMP,
                        secret_date DATE
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 's1', 1, 99, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000Z')");
            drainWalQueue();

            final String[][] cases = {
                    {"secret", "SELECT a FROM base WHERE secret > 0 AND 1 = 0", "a\n"},
                    {"secret", "SELECT a FROM base WHERE 1 = 0 AND secret > 0", "a\n"},
                    {"secret", "SELECT a FROM base WHERE secret > 0 AND false", "a\n"},
                    {"secret", "SELECT a FROM base WHERE false AND secret > 0", "a\n"},
                    {"secret", "SELECT a FROM base WHERE secret > 0 AND NULL", "a\n"},
                    {"secret", "SELECT a FROM base WHERE NULL AND secret > 0", "a\n"},
                    {"secret", "DECLARE @f := false SELECT a FROM base WHERE secret > 0 AND @f", "a\n"},
                    {"secret", "DECLARE @f := false SELECT a FROM base WHERE @f AND secret > 0", "a\n"},
                    {"secret_ts", "SELECT a FROM base WHERE secret_ts != '2024-01-01T00:00:00.0000001Z'", "a\n1\n"},
                    {"secret_ts", "SELECT a FROM base WHERE secret_ts = '2024-01-01T00:00:00.0000001Z'", "a\n"},
                    {"secret_ts", "SELECT a FROM base WHERE secret_ts IN '2024-01-06#workday'", "a\n"},
                    {"secret_ts", "SELECT a FROM base WHERE secret_ts IN ('2024-01-01T00:00:00.0000001Z', '2024-01-01T00:00:00.0000002Z')", "a\n"},
                    {"secret_ts", "SELECT a FROM base WHERE secret_ts BETWEEN '2024-01-01T00:00:00.0000002Z' AND '2024-01-01T00:00:00.0000005Z'", "a\n"},
                    {"secret_date", "SELECT a FROM base WHERE secret_date != '2024-01-01T00:00:00.000001Z'", "a\n1\n"},
            };

            for (String[] testCase : cases) {
                final String deniedColumn = testCase[0];
                final String selectSql = testCase[1];
                final String expectedRows = testCase[2];
                final String expectedError = "permission denied [table=base, column=" + deniedColumn + ']';

                // Authorized principal gets exact expected rows.
                assertQuery(selectSql).noLeakCheck().expectSize().returns(expectedRows);

                try (SqlExecutionContext denyCtx = denyColumnContext(deniedColumn, SqlJitMode.JIT_MODE_DISABLED)) {
                    // Direct SELECT must deny the folded column.
                    assertQuery(selectSql).withContext(denyCtx).noLeakCheck().failsWith(expectedError);

                    // CREATE VIEW must deny the folded column.
                    try {
                        engine.execute("CREATE VIEW v_folded AS (" + selectSql + ")", denyCtx);
                        Assert.fail("CREATE VIEW must deny " + deniedColumn + " for: " + selectSql);
                    } catch (Exception e) {
                        TestUtils.assertContains(e.getMessage(), expectedError);
                    }
                    Assert.assertNull(engine.getTableTokenIfExists("v_folded"));
                }
            }

            // CREATE LIVE VIEW and EXPLAIN CREATE LIVE VIEW must also deny folded conjunction and temporal predicates.
            final String window = "count(*) OVER (PARTITION BY a ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) rn";
            final String foldedTrueExplain = """
                    QUERY PLAN
                    Create live view
                        Window
                          functions: [count(*) over (partition by [a] rows between 1 preceding and current row)]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: base
                    """;
            final String filteredAExplain = JitUtil.isJitSupported()
                    ? """
                    QUERY PLAN
                    Create live view
                        Window
                          functions: [count(*) over (partition by [a] rows between 1 preceding and current row)]
                            Async JIT Filter workers: 1
                              filter: 0<a
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: base
                    """
                    : """
                    QUERY PLAN
                    Create live view
                        Window
                          functions: [count(*) over (partition by [a] rows between 1 preceding and current row)]
                            Async Filter workers: 1
                              filter: a>0
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: base
                    """;
            final String emptySubqueryExplain = """
                    QUERY PLAN
                    Create live view
                        Window
                          functions: [count(*) over (partition by [a] rows between 1 preceding and current row)]
                            Async Filter workers: 1
                              filter: sym in cursor\s
                                Empty table [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: base
                    """;
            final String[][] liveViewCases = {
                    {"secret_ts", "SELECT ts, a, " + window + " FROM base WHERE secret_ts != '2024-01-01T00:00:00.0000001Z'", foldedTrueExplain},
                    {"secret_ts", "SELECT ts, a, " + window + " FROM base WHERE a > 0 AND secret_ts != '2024-01-01T00:00:00.0000001Z'", filteredAExplain},
                    {"secret_date", "SELECT ts, a, " + window + " FROM base WHERE secret_date != '2024-01-01T00:00:00.000001Z'", foldedTrueExplain},
                    {"secret", "SELECT ts, a, " + window + " FROM base WHERE sym IN (SELECT sym FROM base WHERE secret > 0 AND 1 = 0)", emptySubqueryExplain},
                    {"secret", "SELECT ts, a, " + window + " FROM base WHERE sym IN (SELECT sym FROM base WHERE secret > 0 AND false)", emptySubqueryExplain},
                    {"secret", "SELECT ts, a, " + window + " FROM base WHERE sym IN (SELECT sym FROM base WHERE secret > 0 AND NULL)", emptySubqueryExplain},
                    {"secret_ts", "SELECT ts, a, " + window + " FROM base WHERE sym IN (SELECT sym FROM base WHERE secret_ts IN '2024-01-06#workday')", emptySubqueryExplain},
            };
            for (String[] testCase : liveViewCases) {
                final String deniedColumn = testCase[0];
                final String selectSql = testCase[1];
                final String expectedExplain = testCase[2];
                final String expectedError = "permission denied [table=base, column=" + deniedColumn + ']';
                final String createLiveViewSql = "CREATE LIVE VIEW lv_folded FLUSH EVERY 1s START FROM NOW AS " + selectSql;
                final String explainLiveViewSql = "EXPLAIN " + createLiveViewSql;

                try (SqlExecutionContext denyCtx = denyColumnContext(deniedColumn, SqlJitMode.JIT_MODE_DISABLED)) {
                    assertQuery(createLiveViewSql)
                            .noLeakCheck()
                            .withContext(denyCtx)
                            .failsWith(expectedError);
                    Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv_folded"));

                    assertQuery(explainLiveViewSql)
                            .noLeakCheck()
                            .withContext(denyCtx)
                            .failsWith(expectedError);
                    Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv_folded"));
                }

                // Authorized principal can create and explain the live view.
                assertQuery(explainLiveViewSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expectedExplain);
                execute(createLiveViewSql);
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv_folded"));
                execute("DROP LIVE VIEW lv_folded");
            }
        });
    }

    @Test
    public void testCreateLiveViewAuthorizesColumnsItsSubQueryReads() throws Exception {
        // a sub-query of the SELECT of a live view reads its table as the principal that creates the view
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE other (k SYMBOL, secret INT)");
            final String sql = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT ts, x, "
                    + "count(*) OVER (PARTITION BY x ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) rn "
                    + "FROM base WHERE sym IN (SELECT k FROM other)";
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                try (SqlExecutionContext context = denyColumnContext("k", jitMode)) {
                    engine.execute(sql, context);
                    Assert.fail(sql + " must need SELECT on k");
                } catch (Exception e) {
                    TestUtils.assertContains(e.getMessage(), "permission denied [table=other, column=k]");
                }
                Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                try (SqlExecutionContext context = denyColumnContext("secret", jitMode)) {
                    engine.execute(sql, context);
                }
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                execute("DROP LIVE VIEW lv");
            }
        });
    }

    @Test
    public void testCreateLiveViewAuthorizesOnlyReferencedBaseColumns() throws Exception {
        // The base read CREATE authorizes must be exactly the columns the view reads, and
        // nothing else: a coarser check (SELECT on any column) would let a principal with
        // access to one harmless column read every other column through a view it creates.
        //
        // The view deliberately carries no WHERE clause. A residual filter makes
        // FilterFactoryGenerator open a page-frame cursor at code-generation time,
        // which authorizes the base read as a side effect - so a filtered view was already
        // covered by accident, and asserting on one would pass with or without the explicit
        // check. Unfiltered is the shape that reached CREATE with no base-read authorization
        // at all.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int, y int, secret int) timestamp(ts) partition by day wal");
            final RecordingSelectSecurityContext recorder = new RecordingSelectSecurityContext();
            try (SqlExecutionContext recordingContext = new SqlExecutionContextImpl(engine, 1)
                    .with(recorder, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                engine.execute(
                        "create live view lv flush every 1s start from now as " +
                                "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base",
                        recordingContext
                );
            }
            Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            Assert.assertEquals("base", recorder.selectTable);
            // ts + x only: y and secret are never read, so they must not be demanded.
            Assert.assertEquals("[ts,x]", recorder.selectColumns.toString());
            // The coarse fallback must not have been taken.
            Assert.assertFalse(recorder.anyColumnAuthorized);

            execute("drop live view lv");
        });
    }

    @Test
    public void testCreateLiveViewAuthorizesOnlyReferencedBaseColumnsLegacyPlanner() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            try {
                execute("create table base (ts timestamp, x int, y int, secret int) timestamp(ts) partition by day wal");
                final String window = "count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn";
                final String unfilteredSql = "create live view lv flush every 1s start from now as select ts, x, " + window + " from base";
                final String filteredSql = "create live view lv flush every 1s start from now as select ts, x, " + window + " from base where y > 0";

                // Unfiltered: authorizes only [ts, x], never demanding y or secret.
                final RecordingSelectSecurityContext unfilteredRecorder = new RecordingSelectSecurityContext();
                try (SqlExecutionContext recordingContext = new SqlExecutionContextImpl(engine, 1)
                        .with(unfilteredRecorder, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                    engine.execute(unfilteredSql, recordingContext);
                }
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                Assert.assertEquals("base", unfilteredRecorder.selectTable);
                unfilteredRecorder.selectColumns.sort(Chars::compare);
                Assert.assertEquals("[ts,x]", unfilteredRecorder.selectColumns.toString());
                Assert.assertFalse(unfilteredRecorder.anyColumnAuthorized);
                execute("drop live view lv");

                for (String column : new String[]{"ts", "x"}) {
                    try (SqlExecutionContext context = denyColumnContext(column, SqlJitMode.JIT_MODE_DISABLED)) {
                        engine.execute(unfilteredSql, context);
                        Assert.fail(unfilteredSql + " must need SELECT on " + column);
                    } catch (Exception e) {
                        TestUtils.assertContains(e.getMessage(), "permission denied [table=base, column=" + column + ']');
                    }
                    Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                }
                try (SqlExecutionContext context = denyColumnContext("secret", SqlJitMode.JIT_MODE_DISABLED)) {
                    engine.execute(unfilteredSql, context);
                }
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                execute("drop live view lv");

                // Filtered: authorizes [ts, x, y] under both JIT modes, never demanding secret.
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    final RecordingSelectSecurityContext filteredRecorder = new RecordingSelectSecurityContext();
                    try (SqlExecutionContext recordingContext = new SqlExecutionContextImpl(engine, 1)
                            .with(filteredRecorder, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                        recordingContext.setJitMode(jitMode);
                        engine.execute(filteredSql, recordingContext);
                    }
                    Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    Assert.assertEquals("base", filteredRecorder.selectTable);
                    filteredRecorder.selectColumns.sort(Chars::compare);
                    Assert.assertEquals("[ts,x,y]", filteredRecorder.selectColumns.toString());
                    Assert.assertFalse(filteredRecorder.anyColumnAuthorized);
                    execute("drop live view lv");

                    for (String column : new String[]{"ts", "x", "y"}) {
                        try (SqlExecutionContext context = denyColumnContext(column, jitMode)) {
                            engine.execute(filteredSql, context);
                            Assert.fail(filteredSql + " must need SELECT on " + column);
                        } catch (Exception e) {
                            TestUtils.assertContains(e.getMessage(), "permission denied [table=base, column=" + column + ']');
                        }
                        Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    }
                    try (SqlExecutionContext context = denyColumnContext("secret", jitMode)) {
                        engine.execute(filteredSql, context);
                    }
                    Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    execute("drop live view lv");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            }
        });
    }

    @Test
    public void testCreateLiveViewDeniedOnNoBaseTableSelectLegacyPlanner() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            try {
                execute("create table base (ts timestamp, x int, y int) timestamp(ts) partition by day wal");
                final String window = "count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn";
                final String[] sqls = {
                        "create live view lv flush every 1s start from now as select ts, x, " + window + " from base",
                        "create live view lv flush every 1s start from now as select ts, x, " + window + " from base where y > 0"
                };
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (String sql : sqls) {
                        try (SqlExecutionContext denyContext = new SqlExecutionContextImpl(engine, 1)
                                .with(new DenyBaseTableSelectSecurityContext(), null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                            denyContext.setJitMode(jitMode);
                            engine.execute(sql, denyContext);
                            Assert.fail("expected permission denied for: " + sql);
                        } catch (Exception ex) {
                            TestUtils.assertContains(ex.getMessage(), "permission denied");
                        }
                        Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                        assertQuery("select count() from lv")
                                .noLeakCheck()
                                .failsWith("table does not exist");
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            }
        });
    }

    @Test
    public void testCreateLiveViewDeniedOnNoBaseTableSelect() throws Exception {
        // A principal allowed to create live views but holding no SELECT on the base
        // must not be able to read the base's columns through a view it creates.
        // CREATE LIVE VIEW compiles the SELECT but never opens a cursor over it, so the
        // cursor-open authorizeSelect that guards a plain SELECT never fires here;
        // the compile of the SELECT checks the reads of its plan instead.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            try (SqlExecutionContext denyContext = new SqlExecutionContextImpl(engine, 1)
                    .with(new DenyBaseTableSelectSecurityContext(), null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                engine.execute(
                        "create live view lv flush every 1s start from now as " +
                                "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base",
                        denyContext
                );
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            // The denial must not have created the view.
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            assertQuery("select count() from lv")
                    .noLeakCheck()
                    .failsWith("table does not exist");
        });
    }

    @Test
    public void testCreateLiveViewDeniedOnNoWriteAccess() throws Exception {
        // Compile CREATE LIVE VIEW through a read-only security context and assert
        // authorizeLiveViewCreate() denies it. The base table exists so compilation
        // reaches execution, where the ACL fires before the view is created.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            final SqlExecutionContext roContext = new SqlExecutionContextImpl(engine, 1)
                    .with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            try {
                engine.execute(
                        "create live view lv flush every 1s start from now as " +
                                "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base",
                        roContext
                );
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            // The denial must not have created the view.
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            assertQuery("select count() from lv")
                    .noLeakCheck()
                    .failsWith("table does not exist");
        });
    }

    @Test
    public void testCreateTableDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            try {
                try (SqlCompiler compiler = memoryRestrictedEngine.getSqlCompiler()) {
                    compiler.setFullFatJoins(false);
                    CompiledQuery cq = compiler.compile("create table balances(cust_id int, ccy symbol, balance double)", readOnlyExecutionContext);
                    if (cq.getRecordCursorFactory() != null) {
                        try (
                                RecordCursorFactory factory = cq.getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(readOnlyExecutionContext)
                        ) {
                            cursor.hasNext();
                        }
                    } else {
                        execute(compiler, "create table balances(cust_id int, ccy symbol, balance double)", readOnlyExecutionContext);
                    }
                }
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            assertQuery("select count() from balances")
                    .noLeakCheck()
                    .failsWith("table does not exist");
        });
    }

    @Test
    public void testDropLiveViewDeniedOnNoWriteAccess() throws Exception {
        // Compile DROP LIVE VIEW through a read-only security context and assert
        // authorizeLiveViewDrop() denies it after the existence check passes. The
        // view must survive the denied drop.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base");
            final SqlExecutionContext roContext = new SqlExecutionContextImpl(engine, 1)
                    .with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            try {
                engine.execute("drop live view lv", roContext);
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            // The denied DROP must leave the view registered and droppable by a
            // privileged context.
            Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            execute("drop live view lv");
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
        });
    }

    @Test
    public void testResumeLiveViewDeniedOnNoWriteAccess() throws Exception {
        // Compile ALTER LIVE VIEW ... RESUME WAL through a read-only security context
        // and assert authorizeResumeWal() denies it. The view must stay suspended.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base");
            final TableToken lvToken = engine.verifyTableName("lv");
            // Suspend through the privileged context so RESUME has something to clear.
            execute("alter live view lv suspend wal");
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(lvToken));

            final SqlExecutionContext roContext = new SqlExecutionContextImpl(engine, 1)
                    .with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            try {
                engine.execute("alter live view lv resume wal", roContext);
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            // The denied RESUME must leave the view suspended.
            Assert.assertTrue("denied RESUME WAL must leave the view suspended",
                    engine.getTableSequencerAPI().isSuspended(lvToken));

            execute("alter live view lv resume wal");
            execute("drop live view lv");
            execute("drop table base");
        });
    }

    @Test
    public void testSuspendLiveViewDeniedOnNoWriteAccess() throws Exception {
        // Compile ALTER LIVE VIEW ... SUSPEND WAL through a read-only security context
        // and assert authorizeSuspendWal() denies it. The view must stay un-suspended.
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base");
            final TableToken lvToken = engine.verifyTableName("lv");

            final SqlExecutionContext roContext = new SqlExecutionContextImpl(engine, 1)
                    .with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            try {
                engine.execute("alter live view lv suspend wal", roContext);
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            // The denied SUSPEND must not have changed the view's state.
            Assert.assertFalse("denied SUSPEND WAL must not suspend the view",
                    engine.getTableSequencerAPI().isSuspended(lvToken));
            Assert.assertFalse(engine.isWalApplySuspended(lvToken));

            execute("drop live view lv");
            execute("drop table base");
        });
    }

    @Test
    public void testDropTableDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            engine.execute("create table balances(cust_id int, ccy symbol, balance double)", sqlExecutionContext);
            memoryRestrictedEngine.reloadTableNames();
            try {
                try (SqlCompiler compiler = memoryRestrictedEngine.getSqlCompiler()) {
                    compiler.setFullFatJoins(false);
                    CompiledQuery cq = compiler.compile("drop table balances", readOnlyExecutionContext);
                    if (cq.getRecordCursorFactory() != null) {
                        try (
                                RecordCursorFactory factory = cq.getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(readOnlyExecutionContext)
                        ) {
                            cursor.hasNext();
                        }
                    } else {
                        memoryRestrictedEngine.execute("drop table balances", readOnlyExecutionContext);
                    }
                }
                Assert.fail();
            } catch (Exception ex) {
                TestUtils.assertContains(ex.getMessage(), "permission denied");
            }
            assertQuery("select count() from balances")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testInsertDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table balances(cust_id int, ccy symbol, balance double)");

            assertQuery("select count() from balances")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");

            execute("insert into balances values (1, 'EUR', 140.6)");
            assertQuery("select count() from balances")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");

            try {
                execute("insert into balances values (2, 'ZAR', 140.6)", readOnlyExecutionContext);
                Assert.fail();
            } catch (Exception ex) {
                Assert.assertTrue(ex.toString().contains("permission denied"));
            }

            assertQuery("select count() from balances")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testMemoryResizesWithImplicitGroupBy() throws Exception {
        SqlExecutionContext readOnlyExecutionContext = new SqlExecutionContextImpl(engine, 1)
                .with(
                        ReadOnlySecurityContext.INSTANCE,
                        bindVariableService,
                        null,
                        -1,
                        null
                );
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_symbol(2,2,2,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(1000)) timestamp(ts)");
            assertQuery("select sym2, d from tb1 where d < 0.01 order by sym2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .returns("""
                            sym2\td
                            GZ\t0.0011075361080621349
                            GZ\t0.007985454958725269
                            GZ\t0.007868356216637062
                            GZ\t0.0014986299883373855
                            GZ\t0.006817672510656014
                            RX\t0.0016532800623808575
                            RX\t0.0072398675350549
                            RX\t6.503932953429992E-4
                            RX\t0.006651203432318287
                            RX\t4.016718301054212E-4
                            """);
            assertQuery("select sym2, d from tb1 order by sym2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("memory exceeded in EncodedSort");
        });
    }

    @Test
    public void testMemoryRestrictionsWithFullFatInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute(
                    "create table tb1 as (select" +
                            " rnd_symbol(4,4,4,20000) sym1," +
                            " rnd_double(2) d1," +
                            " timestamp_sequence(0, 1000000000) ts1" +
                            " from long_sequence(10)) timestamp(ts1)"
            );

            execute(
                    "create table tb2 as (select" +
                            " rnd_symbol(3,3,3,20000) sym2," +
                            " rnd_double(2) d2," +
                            " timestamp_sequence(0, 1000000000) ts2" +
                            " from long_sequence(1000)) timestamp(ts2)"
            );

            assertQuery("select sym1, sym2 from tb1 inner join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noRandomAccess()
                    .expectSize()
                    .fullFatJoins()
                    .noLeakCheck()
                    .returns("sym1\tsym2\nVTJW\tFJG\nVTJW\tULO\n");
            memoryRestrictedCompiler.setFullFatJoins(true);
            try {
                assertQuery("select sym1, sym2 from tb1 inner join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                        .noLeakCheck()
                        .withCompiler(memoryRestrictedCompiler)
                        .withContext(readOnlyExecutionContext)
                        .failsWith("limit of 2 resizes exceeded");
            } finally {
                memoryRestrictedCompiler.setFullFatJoins(false);
            }
        });
    }

    @Test
    public void testMemoryRestrictionsWithFullFatOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute(
                    "create table tb1 as (select" +
                            " rnd_symbol(4,4,4,20000) sym1," +
                            " rnd_double(2) d1," +
                            " timestamp_sequence(0, 1000000000) ts1" +
                            " from long_sequence(10)) timestamp(ts1)"
            );
            execute(
                    "create table tb2 as (select" +
                            " rnd_symbol(3,3,3,20000) sym2," +
                            " rnd_double(2) d2," +
                            " timestamp_sequence(0, 1000000000) ts2" +
                            " from long_sequence(1000)) timestamp(ts2)"
            );

            assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noRandomAccess()
                    .fullFatJoins()
                    .noLeakCheck()
                    .returns("sym1\tsym2\nVTJW\tFJG\nVTJW\tULO\n");

            memoryRestrictedCompiler.setFullFatJoins(true);
            try {
                assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                        .noLeakCheck()
                        .withCompiler(memoryRestrictedCompiler)
                        .withContext(readOnlyExecutionContext)
                        .failsWith("limit of 2 resizes exceeded");
            } finally {
                memoryRestrictedCompiler.setFullFatJoins(false);
            }
        });
    }

    @Test
    public void testMemoryRestrictionsWithInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            // the restricted join map overflows on either input, whichever one the plan hashes
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000000000) ts1" +
                    " from long_sequence(10_000)) timestamp(ts1)");
            execute("create table tb2 as (select" +
                    " rnd_symbol(3,3,3,20000) sym2," +
                    " rnd_double(2) d2," +
                    " timestamp_sequence(9_990_000_000_000, 1000000000) ts2" +
                    " from long_sequence(1000)) timestamp(ts2)");
            assertQuery("select sym1, sym2 from tb1 inner join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noRandomAccess()
                    .returns("""
                            sym1\tsym2
                            PEHN\tVKU
                            HYRX\tGTH
                            PEHN\tVKU
                            """);

            assertQuery("select sym1, sym2 from tb1 inner join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithLatestBy() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_symbol(4,4,4,20000) sym2," +
                    " rnd_long() d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(100)) timestamp(ts)");
            assertQuery("select ts, d from tb1 LATEST ON ts PARTITION BY d")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithLeftHashJoinWithFilter() throws Exception {
        assertLeftHashJoin(false);
    }

    @Test
    public void testMemoryRestrictionsWithLeftHashJoinWithFilterFullFat() throws Exception {
        assertLeftHashJoin(true);
    }

    @Test
    public void testMemoryRestrictionsWithOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000000000) ts1" +
                    " from long_sequence(10)) timestamp(ts1)");
            execute("create table tb2 as (select" +
                    " rnd_symbol(3,3,3,20000) sym2," +
                    " rnd_double(2) d2," +
                    " timestamp_sequence(0, 1000000000) ts2" +
                    " from long_sequence(1000)) timestamp(ts2)");

            assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noRandomAccess()
                    .returns("sym1\tsym2\nVTJW\tFJG\nVTJW\tULO\n");

            assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 where d1 < 0.3")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithRandomAccessOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(20)) timestamp(ts)");

            assertQuery("select sym, d from tb1 where d < 0.2 ORDER BY d")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .returns("""
                            sym\td
                            VTJW\t0.05384400312338511
                            PEHN\t0.16474369169931913
                            HYRX\t0.17370570324289436
                            VTJW\t0.18769708157331322
                            VTJW\t0.1985581797355932
                            """);

            assertQuery("select sym, d from tb1 ORDER BY d")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("memory exceeded in EncodedSort");
        });
    }

    @Test
    public void testMemoryRestrictionsWithSampleByFillLinear() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_symbol(4,4,4,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(10000)) timestamp(ts)");

            assertQuery("select ts, sum(d) from tb1 SAMPLE BY 1d FILL(linear) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");

            assertQuery("select ts, sum(d) from tb1 SAMPLE BY 1d FILL(linear) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithSampleByFillNone() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(100,4,4,20000) sym1," +
                    " rnd_symbol(20,4,4,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(10000)) timestamp(ts)");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(none) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(none) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithSampleByFillNull() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(20,4,4,20000) sym1," +
                    " rnd_symbol(20,4,4,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(10000)) timestamp(ts)");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(null) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(null) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithSampleByFillPrev() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(20,4,4,20000) sym1," +
                    " rnd_symbol(4,4,4,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(10000)) timestamp(ts)");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(prev) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(prev) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithSampleByFillValue() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(20,4,4,20000) sym1," +
                    " rnd_symbol(20,4,4,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 100000000000) ts" +
                    " from long_sequence(1000)) timestamp(ts)");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(2.0) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");

            assertQuery("select sym1, sum(d) from tb1 SAMPLE BY 5d FILL(2.0) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithUnion() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(3,3,3,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000000000) ts1" +
                    " from long_sequence(10)) timestamp(ts1)");
            execute("create table tb2 as (select" +
                    " rnd_symbol(20,3,3,20000) sym1," +
                    " rnd_double(2) d2," +
                    " timestamp_sequence(10000000000, 1000000000) ts2" +
                    " from long_sequence(100)) timestamp(ts2)");

            assertQuery("select sym1 from tb1 where d1 < 0.2 union select sym1 from tb2 where d2 < 0.1")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .noRandomAccess()
                    .returns("sym1\nWCP\nICC\nUOJ\nFJG\nOZZ\nGHV\nWEK\nVDZ\nETJ\nUED\n");
            assertQuery("select sym1 from tb1 where d1 < 0.2 union select sym1 from tb2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("limit of 2 resizes exceeded");
        });
    }

    @Test
    public void testMemoryRestrictionsWithoutRandomAccessOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(4,4,4,20000) sym1," +
                    " rnd_double(2) d1," +
                    " timestamp_sequence(0, 1000001000) ts1" +
                    " from long_sequence(10)) timestamp(ts1)");
            execute("create table tb2 as (select" +
                    " rnd_symbol(3,3,3,20000) sym2," +
                    " rnd_double(2) d2," +
                    " timestamp_sequence(0, 1000000000) ts2" +
                    " from long_sequence(10)) timestamp(ts2)");

            assertQuery("select sym1, sym2 from tb1 asof join tb2 where d1 < 0.3 ORDER BY d1")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .returns("sym1\tsym2\nVTJW\tFJG\nVTJW\tULO\n");
            assertQuery("select sym1, sym2 from tb1 asof join tb2 where d1 < 0.9 ORDER BY d1")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("memory exceeded in EncodedSort");
        });
    }

    @Test
    public void testRenameTableDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table balances(cust_id int, ccy symbol, balance double)");
            assertQuery("rename table balances to newname")
                    .withContext(readOnlyExecutionContext)
                    .noLeakCheck()
                    .failsWith("permission denied");
            assertQuery("select count() from balances")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testTreeResizesWithImplicitGroupBy() throws Exception {
        SqlExecutionContext readOnlyExecutionContext = new SqlExecutionContextImpl(engine, 1)
                .with(
                        ReadOnlySecurityContext.INSTANCE,
                        bindVariableService,
                        null,
                        -1,
                        null
                );
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute("create table tb1 as (select" +
                    " rnd_symbol(8,8,8,20000) sym1," +
                    " rnd_symbol(2,2,2,20000) sym2," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(4000)) timestamp(ts)");

            assertQuery("select sym2, count() from tb1 order by sym2")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .expectSize()
                    .returns("""
                            sym2\tcount
                            ED\t1968
                            RQ\t2032
                            """);

            assertQuery("select sym1, count() from tb1 order by sym1, count()")
                    .noLeakCheck()
                    .withCompiler(memoryRestrictedCompiler)
                    .withContext(readOnlyExecutionContext)
                    .failsWith("memory exceeded in EncodedSort");
        });
    }

    @Test
    public void testVacuumAuthorizesTableTokenForNonPartitionedAndPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            final String[] tables = {"t_np", "t_np_ts", "t_part", "t_wal"};
            for (boolean legacyPlanner : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, String.valueOf(legacyPlanner));
                try {
                    execute("CREATE TABLE t_np (x LONG, s STRING)");
                    execute("CREATE TABLE t_np_ts (ts TIMESTAMP, x LONG, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE");
                    execute("CREATE TABLE t_part (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("CREATE TABLE t_wal (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                    final RecordingVacuumSecurityContext recorder = new RecordingVacuumSecurityContext();
                    try (SqlExecutionContext recordingCtx = new SqlExecutionContextImpl(engine, 1)
                            .with(recorder, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                        for (String table : tables) {
                            recorder.reset();
                            engine.execute("VACUUM TABLE " + table, recordingCtx);
                            Assert.assertEquals("authorizeTableVacuum call count for " + table + " (legacy=" + legacyPlanner + ")", 1, recorder.vacuumCalls);
                            Assert.assertEquals(engine.verifyTableName(table), recorder.lastTableToken);
                        }
                    }

                    for (String table : tables) {
                        execute("DROP TABLE " + table);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
                }
            }
        });
    }

    @Test
    public void testVacuumDeniedOnNoWriteAccess() throws Exception {
        assertMemoryLeak(() -> {
            final String[] tables = {"t_np", "t_np_ts", "t_part", "t_wal"};
            for (boolean legacyPlanner : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, String.valueOf(legacyPlanner));
                try {
                    execute("CREATE TABLE t_np (x LONG, s STRING)");
                    execute("CREATE TABLE t_np_ts (ts TIMESTAMP, x LONG, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE");
                    execute("CREATE TABLE t_part (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("CREATE TABLE t_wal (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("CREATE VIEW v_vac AS (SELECT * FROM t_np)");
                    execute("CREATE MATERIALIZED VIEW mv_vac AS (SELECT ts, count() AS cnt FROM t_wal SAMPLE BY 1h) PARTITION BY DAY");

                    try (SqlExecutionContextImpl roCtx = new SqlExecutionContextImpl(engine, 1)) {
                        roCtx.with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        for (String table : tables) {
                            for (String keyword : new String[]{"TABLE", "PARTITIONS"}) {
                                final String sql = "VACUUM " + keyword + " " + table;
                                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                                    compiler.compile(sql, roCtx);
                                    Assert.fail(sql + " must fail under ReadOnlySecurityContext (legacy=" + legacyPlanner + ")");
                                } catch (CairoException ex) {
                                    Assert.assertTrue("expected authorization error for " + sql, ex.isAuthorizationError());
                                    TestUtils.assertContains(ex.getFlyweightMessage(), "Write permission denied");
                                }
                            }
                        }

                        assertSqlException("VACUUM TABLE v_vac", roCtx, "cannot modify view [view=v_vac]");
                        assertSqlException("VACUUM TABLE mv_vac", roCtx, "cannot modify materialized view [view=mv_vac]");
                    }

                    // Invisible table must fail like a missing table rather than leaking existence.
                    try (SqlExecutionContext denyAllCtx = new SqlExecutionContextImpl(engine, 1)
                            .with(DenyAllSecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER)) {
                        assertSqlException("VACUUM TABLE t_np", denyAllCtx, "table does not exist [table=t_np]");
                    }

                    assertSqlException("VACUUM PARTITIONS t_np", sqlExecutionContext, "table 't_np' is not partitioned");

                    execute("DROP VIEW v_vac");
                    execute("DROP MATERIALIZED VIEW mv_vac");
                    for (String table : tables) {
                        execute("DROP TABLE " + table);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
                }
            }
        });
    }

    @Test
    public void testVacuumNonPartitionedDeniedLeavesStaleFilesAndAuthorizedPurgesThem() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean legacyPlanner : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, String.valueOf(legacyPlanner));
                try {
                    execute("CREATE TABLE t_np (x LONG, s STRING)");
                    execute("INSERT INTO t_np VALUES (1, 'a'), (2, 'b')");

                    // Hold a reader open across UPDATE so the pre-UPDATE x.d remains on disk after the reader closes.
                    try (TableReader rdr = getReader("t_np")) {
                        update("UPDATE t_np SET x = 10");
                        rdr.openPartition(0);
                    }
                    engine.releaseInactive();

                    final TableToken token = engine.verifyTableName("t_np");
                    final File staleFile = new File(new File(new File(root.toString(), token.getDirName()), "default"), "x.d");
                    Assert.assertTrue("stale x.d must exist before VACUUM", staleFile.exists());

                    try (SqlExecutionContextImpl roCtx = new SqlExecutionContextImpl(engine, 1)) {
                        roCtx.with(ReadOnlySecurityContext.INSTANCE, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        try {
                            engine.execute("VACUUM TABLE t_np", roCtx);
                            Assert.fail("unauthorized VACUUM TABLE on non-partitioned table must fail (legacy=" + legacyPlanner + ")");
                        } catch (CairoException ex) {
                            Assert.assertTrue(ex.isAuthorizationError());
                            TestUtils.assertContains(ex.getFlyweightMessage(), "Write permission denied");
                        }
                        Assert.assertTrue("denied VACUUM TABLE must leave stale x.d untouched", staleFile.exists());

                        // Validation-only mode checks syntax without purging column files on disk.
                        roCtx.setValidationOnly(true);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            CompiledQuery cq = compiler.compile("VACUUM TABLE t_np", roCtx);
                            Assert.assertEquals(CompiledQuery.VACUUM, cq.getType());
                        }
                        Assert.assertTrue("validation-only VACUUM TABLE must leave stale x.d untouched", staleFile.exists());
                    }

                    execute("VACUUM TABLE t_np");
                    Assert.assertFalse("authorized VACUUM TABLE must purge stale x.d", staleFile.exists());

                    assertQuery("SELECT * FROM t_np")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    x\ts
                                    10\ta
                                    10\tb
                                    """);

                    execute("DROP TABLE t_np");
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
                }
            }
        });
    }

    private static void assertSqlException(String sql, SqlExecutionContext context, String expectedMessage) {
        try {
            engine.execute(sql, context);
            Assert.fail(sql + " must fail");
        } catch (SqlException ex) {
            TestUtils.assertContains(ex.getFlyweightMessage(), expectedMessage);
        }
    }

    private static SqlExecutionContext denyColumnContext(String deniedColumn, int jitMode) {
        final SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(
                new DenyColumnSecurityContext(deniedColumn),
                null,
                null,
                -1,
                SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
        );
        context.setJitMode(jitMode);
        return context;
    }

    private static void setMaxCircuitBreakerChecks(long max) {
        nCheckInterruptedCalls.set(0);
        circuitBreakerCallLimit = max;
    }

    private void assertLeftHashJoin(boolean fullFat) throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.getRandom().reset();
            execute(
                    "create table tb1 as (select" +
                            " rnd_symbol(4,4,4,20000) sym1," +
                            " rnd_double(2) d1," +
                            " timestamp_sequence(0, 1000000000) ts1" +
                            " from long_sequence(10)) timestamp(ts1)"
            );
            execute(
                    "create table tb2 as (select" +
                            " rnd_symbol(3,3,3,20000) sym2," +
                            " rnd_double(2) d2," +
                            " timestamp_sequence(0, 1000000000) ts2" +
                            " from long_sequence(1000)) timestamp(ts2)"
            );

            assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 and tb2.ts2::long > 0  where d1 < 0.3")
                    .noRandomAccess()
                    .returns("sym1\tsym2\nVTJW\tFJG\nVTJW\tULO\n");
            memoryRestrictedCompiler.setFullFatJoins(fullFat);
            try {
                assertQuery("select sym1, sym2 from tb1 left join tb2 on tb2.ts2=tb1.ts1 and tb2.ts2::long > 0  where d1 < 0.3")
                        .noLeakCheck()
                        .withCompiler(memoryRestrictedCompiler)
                        .withContext(readOnlyExecutionContext)
                        .failsWith("limit of 2 resizes exceeded");
            } finally {
                memoryRestrictedCompiler.setFullFatJoins(false);
            }
        });
    }

    protected static void assertMemoryLeak(TestUtils.LeakProneCode code) throws Exception {
        memoryRestrictedEngine.releaseInactive();
        memoryRestrictedEngine.releaseInactiveTableSequencers();
        memoryRestrictedEngine.closeNameRegistry();
        TestUtils.assertMemoryLeak(() -> {
            try {
                circuitBreakerCallLimit = Integer.MAX_VALUE;
                nCheckInterruptedCalls.set(0);
                code.run();
                engine.releaseInactive();
                Assert.assertEquals("engine's busy writer count", 0, engine.getBusyWriterCount());
                Assert.assertEquals("engine's busy reader count", 0, engine.getBusyReaderCount());
                memoryRestrictedEngine.releaseInactive();
                memoryRestrictedEngine.releaseInactiveTableSequencers();
                memoryRestrictedEngine.closeNameRegistry();
                Assert.assertEquals("restricted engine's busy writer count", 0, memoryRestrictedEngine.getBusyWriterCount());
                Assert.assertEquals("restricted engine's busy reader count", 0, memoryRestrictedEngine.getBusyReaderCount());
            } finally {
                engine.clear();
                memoryRestrictedEngine.clear();
            }
        });
    }

    @Override
    protected void prepareForQueryAssertion() {
        memoryRestrictedEngine.reloadTableNames();
    }

    /**
     * Grants everything except per-column SELECT, so a CREATE that is otherwise permitted
     * still trips on the base-table read it needs.
     */
    private static final class DenyBaseTableSelectSecurityContext extends AllowAllSecurityContext {
        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            throw CairoException.nonCritical().put("permission denied [table=").put(tableToken.getTableName()).put(']');
        }
    }

    // Allows everything but a read of one column of any table.
    private static final class DenyColumnSecurityContext extends AllowAllSecurityContext {
        private final String deniedColumn;

        private DenyColumnSecurityContext(String deniedColumn) {
            this.deniedColumn = deniedColumn;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                if (Chars.equalsIgnoreCase(columnNames.getQuick(i), deniedColumn)) {
                    throw CairoException.nonCritical().put("permission denied [table=").put(tableToken.getTableName())
                            .put(", column=").put(deniedColumn).put(']');
                }
            }
        }
    }

    /**
     * Allows everything and records which base table + columns the SELECT authorization
     * demanded, so a test can pin the exact read set a statement asks for.
     */
    private static final class RecordingSelectSecurityContext extends AllowAllSecurityContext {
        final ObjList<CharSequence> selectColumns = new ObjList<>();
        boolean anyColumnAuthorized;
        String selectTable;

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            selectTable = tableToken.getTableName();
            selectColumns.clear();
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                selectColumns.add(Chars.toString(columnNames.getQuick(i)));
            }
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            anyColumnAuthorized = true;
        }
    }

    private static final class RecordingVacuumSecurityContext extends AllowAllSecurityContext {
        TableToken lastTableToken;
        int vacuumCalls;

        @Override
        public void authorizeTableVacuum(TableToken tableToken) {
            vacuumCalls++;
            lastTableToken = tableToken;
        }

        void reset() {
            vacuumCalls = 0;
            lastTableToken = null;
        }
    }
}
