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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TableFunctionTestUtils.CloseCountingRecordCursorFactory;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.griffin.engine.ops.CreateMatViewOperationImpl.AGGREGATING_TIMESTAMP_ERROR;
import static org.junit.Assert.*;

public class CreateMatViewTest extends AbstractCairoTest {
    private static final String TABLE1 = "table1";
    private static final String TABLE2 = "table2";
    private static final String TABLE3 = "table3";
    private static final String VIEW1 = "view1";

    @Before
    public void beforeAll() {
        node1.setProperty(PropertyKey.CAIRO_METADATA_CACHE_SNAPSHOT_ORDERED, true);
    }

    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @Test
    public void testCreateDropConcurrent() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final int iterations = 50;
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final AtomicInteger errorCounter = new AtomicInteger();
            final AtomicInteger createCounter = new AtomicInteger();

            final Thread creator = new Thread(() -> {
                try (
                        MatViewRefreshJob refreshJob = createMatViewRefreshJob(engine);
                        SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)
                ) {
                    barrier.await();
                    for (int i = 0; i < iterations; i++) {
                        // Use test alloc() function to make sure that we always free the factory.
                        execute(
                                "create materialized view if not exists price_1h as (" +
                                        "  select sym, alloc(42) as alloc, last(price) as price, ts from base_price sample by 1h" +
                                        ") partition by DAY",
                                executionContext
                        );
                        execute("insert into base_price values('gbpusd', 1.320, now())", executionContext);
                        drainWalQueue();
                        drainMatViewQueue(refreshJob);
                        createCounter.incrementAndGet();
                    }
                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    errorCounter.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });
            creator.start();

            final Thread dropper = new Thread(() -> {
                try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                    barrier.await();
                    int knownCount;
                    int droppedAt = 0;
                    while ((knownCount = createCounter.get()) < iterations && errorCounter.get() == 0) {
                        if (knownCount > droppedAt) {
                            execute("drop materialized view if exists price_1h", executionContext);
                            droppedAt = createCounter.get();
                            drainWalQueue();
                        } else {
                            Os.sleep(1);
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    errorCounter.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });
            dropper.start();

            creator.join();
            dropper.join();

            Assert.assertEquals(0, errorCounter.get());
        });
    }

    @Test
    public void testCreateImmediateMatViewModelToSink() throws Exception {
        final String query = "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 45s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "create materialized view test as (" + query + "), index (k capacity 1024) partition by day ttl 3 days" +
                                (Os.isWindows() ? "" : " in volume vol1"),
                        "create materialized view test with base " + TABLE1 + " refresh immediate as (" +
                                "select-choose ts, k, avg(v) avg from (table1 sample by 45s align to calendar with offset '00:00')" +
                                "), index(k capacity 1024) partition by DAY TTL 3 DAYS" +
                                (Os.isWindows() ? "" : " in volume 'vol1'")
                ),
                new DdlSerializationTest(
                        "create materialized view test refresh immediate deferred as (" + query + "), index (k capacity 1024) partition by day ttl 3 days" +
                                (Os.isWindows() ? "" : " in volume vol1"),
                        "create materialized view test with base " + TABLE1 + " refresh immediate deferred as (" +
                                "select-choose ts, k, avg(v) avg from (table1 sample by 45s align to calendar with offset '00:00')" +
                                "), index(k capacity 1024) partition by DAY TTL 3 DAYS" +
                                (Os.isWindows() ? "" : " in volume 'vol1'")
                ),
        };
        testModelToSink(tests);
    }

    @Test
    public void testCreateManualMatViewModelToSink() throws Exception {
        final String query = "select ts, k, max(v) as max from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "create materialized view test refresh manual as " + query,
                        "create materialized view test with base " + TABLE1 + " refresh manual as (" +
                                "select-choose ts, k, max(v) max from (table1 sample by 30s align to calendar with offset '00:00')" +
                                ")"
                ),
                new DdlSerializationTest(
                        "create materialized view test refresh manual deferred as " + query,
                        "create materialized view test with base " + TABLE1 + " refresh manual deferred as (" +
                                "select-choose ts, k, max(v) max from (table1 sample by 30s align to calendar with offset '00:00')" +
                                ")"
                ),
        };
        testModelToSink(tests);
    }

    @Test
    public void testCreateMatViewAsExpectedPosition() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("create materialized view test select as sym")
                    .noLeakCheck()
                    .fails(30, "'refresh' or 'as' expected");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewBaseReplacedAfterBind() throws Exception {
        // Plain SAMPLE BY and timestamp_floor() views already recover from a single base-table recreate via
        // PlanTables.refresh(), whereas passthrough views (isPassthroughQuery), nested timestamp_floor() with
        // an outer stride that requires fitting to the inner SAMPLE BY (SamplingGrid.readTimestampFloorAlignment),
        // and empty-filter case renames (ColumnTrace.baseColumnIndex) rely on isBaseTableScan() to detect the
        // stale token and retry.
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"mv_pass", "CREATE MATERIALIZED VIEW mv_pass AS (SELECT ts, k, v FROM " + TABLE1 + ") PARTITION BY DAY", "replace"},
                    {"mv_agg", "CREATE MATERIALIZED VIEW mv_agg AS (SELECT ts, k, avg(v) AS avg_v FROM " + TABLE1 + " SAMPLE BY 1h) PARTITION BY DAY", "replace"},
                    {"mv_floor", "CREATE MATERIALIZED VIEW mv_floor AS (SELECT timestamp_floor('1h', ts) AS ts, k, avg(v) AS avg_v FROM " + TABLE1 + " GROUP BY ts, k) PARTITION BY DAY", "replace"},
                    {
                            "mv_nested_floor",
                            "CREATE MATERIALIZED VIEW mv_nested_floor AS " +
                                    "(SELECT timestamp_floor('1500n', ts) AS ts, sum(s) AS s FROM (SELECT ts, sum(v) AS s FROM " + TABLE1 + " SAMPLE BY 1h)) PARTITION BY DAY",
                            "replace"
                    },
                    {
                            "mv_empty_case_rename",
                            "CREATE MATERIALIZED VIEW mv_empty_case_rename AS (SELECT ts, k, avg(v) AS avg_v FROM " + TABLE1 + " WHERE 1 = 0 SAMPLE BY 1h) PARTITION BY DAY",
                            "case_rename"
                    },
            };
            for (String[] testCase : cases) {
                final String viewName = testCase[0];
                final String createViewSql = testCase[1];
                final boolean isCaseRename = "case_rename".equals(testCase[2]);
                createTable(TABLE1);
                final AtomicInteger bindCount = new AtomicInteger();
                try (
                        SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                            @Override
                            public void setMatViewCompile(boolean isMatViewCompile) {
                                super.setMatViewCompile(isMatViewCompile);
                                if (!isMatViewCompile && bindCount.getAndIncrement() == 0) {
                                    try {
                                        if (isCaseRename) {
                                            execute("RENAME TABLE " + TABLE1 + " TO " + TABLE1 + "_tmp");
                                            execute("RENAME TABLE " + TABLE1 + "_tmp TO " + TABLE1.toUpperCase());
                                        } else {
                                            execute("DROP TABLE " + TABLE1);
                                            createTable(TABLE1);
                                        }
                                    } catch (Exception e) {
                                        throw new AssertionError(e);
                                    }
                                }
                            }
                        };
                        SqlCompiler compiler = engine.getSqlCompiler();
                        Operation op = compiler.compile(createViewSql, context).getOperation()
                ) {
                    context.with(sqlExecutionContext.getSecurityContext());
                    try (OperationFuture future = op.execute(context, null)) {
                        future.await();
                    }
                }
                Assert.assertEquals(viewName, 2, bindCount.get());
                assertNotNull(viewName, getMatViewDefinition(viewName));
                execute("DROP MATERIALIZED VIEW " + viewName);
                execute("DROP TABLE " + (isCaseRename ? TABLE1.toUpperCase() : TABLE1));
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCreateMatViewBaseTableDoesNotExist() throws Exception {
        assertQuery("create materialized view testView as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                .fails(68, "table does not exist [table=" + TABLE1 + "]");
        assertNull(getMatViewDefinition("testView"));
    }

    @Test
    public void testCreateMatViewBaseTableNoReference() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);
            final String sql = "with t as (select ts, avg(v) as avgv from " + TABLE2 + ") select ts, avgv from t sample by 30s";
            assertQuery("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day")
                    .noLeakCheck()
                    .fails(40, "base table is not referenced in materialized view query");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewBaseTableNoReferenceAndDoesNotExist() throws Exception {
        // Regression test: when WITH BASE specifies a table that doesn't exist
        // and isn't referenced in the query, getTableTokenIfExists() returns null
        // and the subsequent .isView() call throws NPE instead of SqlException.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, avg(v) as avg from " + TABLE1 + " sample by 30s";
            assertQuery("create materialized view test with base nonexistent_table as (" + sql + ") partition by day")
                    .noLeakCheck()
                    .fails(40, "base table is not referenced in materialized view query");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewBaseTableSelfUnion() throws Exception {
        testCreateMatViewBaseTableSelfUnion("timestamp");
    }

    @Test
    public void testCreateMatViewBaseTableSelfUnionWithNanos() throws Exception {
        testCreateMatViewBaseTableSelfUnion("timestamp_ns");
    }

    @Test
    public void testCreateMatViewBasedOnView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            execute("create view " + VIEW1 + " as select ts, avg(v) as v from " + TABLE1 + " sample by 1m");
            final String sql = "select ts, max(v) as max from " + VIEW1 + " sample by 1h";
            assertQuery("create materialized view test with base " + VIEW1 + " as (" + sql + ") partition by day")
                    .noLeakCheck()
                    .fails(40, "base table should be a physical table, cannot be a view: view1");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewBasedOnViewReferencesMultipleTables() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            execute("create view " + VIEW1 + " as select t1.ts, avg(t1.v) as v from " + TABLE1 + " as t1 join " + TABLE2 + " as t2 on v sample by 1m");

            // view references multiple physical tables, and no base table selected
            // error expected
            assertQuery("create materialized view test as (select ts, min(v) as min from " + VIEW1 + " sample by 1h) partition by day")
                    .noLeakCheck()
                    .fails(34, "query references multiple tables (views are expanded to their underlying physical tables), use 'WITH BASE' to explicitly select the base table");
            assertNull(getMatViewDefinition("test"));

            // view references multiple physical tables, and the view selected as base table
            // error expected, base table has to be a physical table
            assertQuery("create materialized view test with base " + VIEW1 + " as (select ts, min(v) as min from " + VIEW1 + " sample by 1h) partition by day")
                    .noLeakCheck()
                    .fails(40, "base table should be a physical table, cannot be a view: view1");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewBasedOnViewReferencesSingleTable() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            execute("create view " + VIEW1 + " as select ts, avg(v) as v from " + TABLE1 + " sample by 1m");

            // view references a single physical table which becomes the base table for the mat view
            // no error expected
            execute("create materialized view test as (select ts, min(v) as min from " + VIEW1 + " sample by 1h) partition by day");
            assertNotNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewConcurrentParse() throws Exception {
        // Regression: SqlParser.tableNamePositions and tableNames used to be
        // static fields shared across all parser instances, which meant
        // concurrent CREATE MATERIALIZED VIEW compilations could clobber each
        // other's collected base-table names mid-validation and report a
        // spurious "base table is not referenced" or "query references
        // multiple tables" error. After the fix the collections are per-parser.
        assertMemoryLeak(() -> {
            final int threadCount = 4;
            final int iterations = 100;
            for (int t = 0; t < threadCount; t++) {
                execute("create table base_" + t + " (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
            }

            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final AtomicInteger errorCounter = new AtomicInteger();
            final Thread[] threads = new Thread[threadCount];
            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                threads[t] = new Thread(() -> {
                    try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                        barrier.await();
                        final String tableName = "base_" + threadId;
                        final String viewName = "mv_" + threadId;
                        for (int i = 0; i < iterations; i++) {
                            execute(
                                    "create materialized view " + viewName + " as " +
                                            "select sym, last(price) price, ts from " + tableName + " sample by 1h",
                                    executionContext
                            );
                            execute("drop materialized view " + viewName, executionContext);
                        }
                    } catch (Throwable e) {
                        e.printStackTrace(System.out);
                        errorCounter.incrementAndGet();
                    } finally {
                        Path.clearThreadLocals();
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    }
                });
                threads[t].start();
            }

            for (Thread thread : threads) {
                thread.join();
            }

            Assert.assertEquals(0, errorCounter.get());
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacity() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, k, k2, min(v) as v from " + TABLE1 + " sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nk\t2048\nk2\t512\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityAlias() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, k as kkk, min(v) as v from " + TABLE1 + " sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nkkk\t2048\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityExpr() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, cast(k || '_' as symbol) as k, min(v) as v from " + TABLE1 + " sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            // assert default symbol capacity (128)
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nk\t128\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);
            final String sql = "select ts, k, avg(v) as avg, first(k2) as fk2 from ( select t1.ts, t1.k, t1.v, t2.k2 from " + TABLE2 + " as t2 asof join " + TABLE1 + " as t1) timestamp(ts) sample by 30s";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nk\t2048\nfk2\t128\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityNestedAlias() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "with t as ( select ts, k as kk, v as vv from " + TABLE1 + ") select ts, kk as kkk, avg(vv) as vvv from t sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nkkk\t2048\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityNotFromBase() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, cast('aaa' as symbol) as kkk, min(v) as v from " + TABLE1 + " sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            // assert default symbol capacity (128)
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nkkk\t128\n");
        });
    }

    @Test
    public void testCreateMatViewCopySymbolCapacityProtectedAlias() throws Exception {
        // Coverage for the mat-view operator-token-alias path, previously untested: a base SYMBOL column
        // aliased to an operator token ("in") creates cleanly and copies the base capacity (2048),
        // exercising CreateMatViewOperationImpl's toColumnName column-model keying. The alias surfaces
        // here as the clean "in" (a dotted alias would fail earlier as an invalid physical column, and
        // PIVOT is not allowed in a mat view), so that keying is identity/defensive rather than
        // load-bearing - reverting it leaves this test green. It pins the reachability boundary the
        // change guards, not a fail-without-fix regression.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String sql = "select ts, k as \"in\", min(v) as v from " + TABLE1 + " sample by 1h";
            execute("create materialized view test with base " + TABLE1 + " as (" + sql + ") partition by day");
            assertQuery("select \"column\", symbolCapacity from (show columns from test) where type = 'SYMBOL'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("column\tsymbolCapacity\nin\t2048\n");
        });
    }

    @Test
    public void testCreateMatViewCursorFunctionClosedOnPostBindRejection() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final ObjList<CloseCountingRecordCursorFactory> factories = new ObjList<>();
            final String functionName = "ent_admin_cursor";
            TableFunctionTestUtils.register(
                    engine,
                    functionName,
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                final String sql = "create materialized view test as (select t1.ts, count() as count from " + TABLE1 +
                        " t1 cross join " + functionName + "() sample by 30s) partition by day";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(
                                sql.indexOf(functionName + "()"),
                                "administrative function cannot be used in materialized view: " + functionName
                        );
                // Binding instantiates a FROM/JOIN cursor function while CREATE MATERIALIZED VIEW defers the
                // checks of the functions the view may not store, so FunctionResolver's check - which rejects
                // before newInstance() - cannot fire here. A constructed factory therefore pins the rejection on
                // SqlCompilerImpl.compileCreateSelect, which decides the deferred functions after binding
                // returned and before generation takes ownership of the factory, so the compile path itself has
                // to close it - exactly once, since a second close would be a use-after-free.
                assertEquals(1, factories.size());
                assertEquals(1, factories.getQuick(0).getCloseCount());
                assertNull(getMatViewDefinition("test"));

                // The next compile borrows the same pooled compiler and clears its planning state. A
                // reference left behind in that state must not close the factory a second time.
                execute("create table t2 (ts timestamp, v long) timestamp(ts) partition by day wal");
                assertEquals(1, factories.getQuick(0).getCloseCount());
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    @Test
    public void testCreateMatViewCursorFunctionClosedOnSuccess() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final ObjList<CloseCountingRecordCursorFactory> factories = new ObjList<>();
            final String functionName = "plain_cursor";
            TableFunctionTestUtils.register(engine, functionName, SqlExecutionRequirements.NONE, factories);
            try {
                execute("create materialized view test as (select t1.ts, count() as count from " + TABLE1 +
                        " t1 cross join " + functionName + "() sample by 30s) partition by day");
                assertNotNull(getMatViewDefinition("test"));

                // Code generation took ownership of every instantiated cursor factory, so the compiled
                // factory tree - and nothing else - closes each of them, exactly once.
                assertTrue(factories.size() > 0);
                for (int i = 0, n = factories.size(); i < n; i++) {
                    assertEquals(1, factories.getQuick(i).getCloseCount());
                }

                // Clearing the pooled compiler's planning state on the next compile must not close the
                // factories the compiled tree already owned and released.
                execute("create table t2 (ts timestamp, v long) timestamp(ts) partition by day wal");
                for (int i = 0, n = factories.size(); i < n; i++) {
                    assertEquals(1, factories.getQuick(i).getCloseCount());
                }
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    @Test
    public void testCreateMatViewCursorFunctionFromViewClosedOnPostBindRejection() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final ObjList<CloseCountingRecordCursorFactory> factories = new ObjList<>();
            final String functionName = "disclosing_cursor";
            TableFunctionTestUtils.register(engine, functionName, SqlExecutionRequirements.DISCLOSES_OBJECTS, factories);
            try {
                execute("create view v as (select * from " + functionName + "())");
                drainWalAndViewQueues();
                final int viewFactoryCount = factories.size();

                // A materialized view may use a function that discloses objects only where a SYSTEM ADMIN writes
                // it, never through a regular view. Binding instantiates the function in the view's FROM clause,
                // so the check that runs after binding rejects it, and has to close it exactly once.
                final String sql = "create materialized view test as (select t1.ts, count() as count from " + TABLE1 +
                        " t1 cross join v sample by 30s) partition by day";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(
                                sql.indexOf("v sample"),
                                "catalogue function from view v cannot be used in materialized view: " + functionName
                        );
                assertEquals(viewFactoryCount + 1, factories.size());
                for (int i = 0, n = factories.size(); i < n; i++) {
                    assertEquals(1, factories.getQuick(i).getCloseCount());
                }
                assertNull(getMatViewDefinition("test"));
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    @Test
    public void testCreateMatViewDisabled() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ENABLED, "false");
            createTable(TABLE1);
            // the error points at the "materialized" keyword, not at char 0
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(7, "materialized views are disabled");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewExpressionKey() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k || '10' as k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ") PARTITION BY WEEK TTL 3 WEEKS;");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(3 * 7 * 24, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewExpressionKeyCaseInsensitivity() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            // notice upper-case column names
            final String query = "select TS, K || '10' as k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ") PARTITION BY WEEK TTL 3 WEEKS;");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(3 * 7 * 24, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewFailPeriodIntervalCombinedWithNestedOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select * from (select ts, avg(v) avg from " + TABLE1 + " sample by 30m align to calendar with offset '00:10')";
            final String sql = "create materialized view test refresh period(sample by interval) as (" + query + ") partition by day";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("30m"), "PERIOD (SAMPLE BY INTERVAL) can't be used with WITH OFFSET");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewFailPeriodIntervalCombinedWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, avg(v) as avg from " + TABLE1 + " sample by 30m align to calendar with offset '00:10'";
            // the error points at the SAMPLE BY interval in the statement, not in the query text alone
            final String sql = "create materialized view test refresh period(sample by interval) as (" + query + ") partition by day";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("30m"), "PERIOD (SAMPLE BY INTERVAL) can't be used with WITH OFFSET");
        });
    }

    @Test
    public void testCreateMatViewFailPeriodIntervalTooLong() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            for (String interval : new String[]{"25h", "1000000h", "35791395m", "24856d"}) {
                final String sql = "create materialized view test refresh period(sample by interval) as (select ts, avg(v) avg from " + TABLE1
                        + " sample by " + interval + ") partition by day";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(sql.indexOf(interval + ")"), "maximum supported length interval is 24 hours: " + interval);
                assertNull(getMatViewDefinition("test"));
            }
        });
    }

    @Test
    public void testCreateMatViewFailsOnUnionWithNonBaseTable() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            assertQuery("create materialized view test with base " + TABLE1 + " as (" +
                    "  with b as (" +
                    "    select ts, v from " + TABLE2 +
                    "    union all" +
                    "    select ts, v from " + TABLE1 +
                    "  )" +
                    "  select a.ts, avg(a.v) as avg" +
                    "  from " + TABLE1 + " a " +
                    "  left outer join b on a.ts = b.ts" +
                    "  sample by 1d" +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(106, "union on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewFunctionKey() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, concat(k, '10') as k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(0, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByNoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select avg(v) as avg from " + TABLE1 + ") partition by day")
                    .noLeakCheck()
                    .fails(34, "TIMESTAMP column is not present in select list");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewGroupByPlainTimestampNoSamplingInterval() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // ts is the designated timestamp and is present in the select list, but there is
            // neither a SAMPLE BY nor a GROUP BY timestamp_floor(...), so no sampling interval
            // can be inferred. The error must not claim the timestamp column is missing.
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 +
                    ") timestamp(ts) partition by day")
                    .noLeakCheck()
                    .fails(34, "materialized view query requires a sampling interval, use SAMPLE BY or GROUP BY timestamp_floor() [name=ts]");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestamp1() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select timestamp_floor('1m', ts) as ts1, avg(v) as avg from " + TABLE1 + " order by ts1";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts1\tavg\n", "test", "ts1");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'm', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'm', null, null);
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestamp2() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select timestamp_floor('1m', ts, 0::timestamp) as ts2, avg(v) as avg from " + TABLE1;
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts2\tavg\n", "test", "ts2");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'm', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'm', null, null);
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestamp3() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts as ts2, avg from (select timestamp_floor('1m', ts) as ts, avg(v) avg from " + TABLE1 + ")";
            assertQuery("create materialized view test as (" + query + ") partition by day")
                    .noLeakCheck()
                    .fails(34, "TIMESTAMP column does not exist or not present in select list [name=ts]");
            assertNull(getMatViewDefinition("testView"));
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorDefinition() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2, true, "timestamp_ns");
            final String[] queries = {
                    "select timestamp_floor_utc('1d', ts, null, '02:00', 'Europe/Berlin') bucket, avg(v) avg from " + TABLE1 + " group by 1",
                    "select timestamp_floor('1h', ts, null, '00:30', null) bucket, avg(v) avg from " + TABLE1,
                    "select timestamp_floor('1d', ts, null, null, 'UTC') bucket, avg(v) avg from " + TABLE1,
                    "select timestamp_floor('1d', ts::timestamp) bucket, avg(v) avg from " + TABLE1,
                    "select timestamp_floor('1d', ts::date) bucket, avg(v) avg from " + TABLE1 + " group by 1",
                    "select timestamp_floor('1d', ts::timestamp_ns) bucket, avg(v) avg from " + TABLE2
            };
            final String[] timeZones = {"Europe/Berlin", null, "UTC", null, null, null};
            final String[] offsets = {"02:00", "00:30", null, null, null, null};
            for (int i = 0; i < queries.length; i++) {
                final String baseTableName = i < queries.length - 1 ? TABLE1 : TABLE2;
                final char unit = i == 1 ? 'h' : 'd';
                execute("create materialized view test" + i + " as (" + queries[i] + ") partition by day");
                assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], baseTableName, 1, unit, timeZones[i], offsets[i]);
                assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], baseTableName, 1, unit, timeZones[i], offsets[i]);
            }
        });
    }

    @Test
    public void testCreateMatViewGroupingSetsRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String message = "ROLLUP, CUBE and GROUPING SETS are not supported for materialized views";
            final String[] queries = {
                    "select ts, k, sum(v) s from " + TABLE1 + " sample by 1d rollup(k)",
                    "select ts, k, sum(v) s from " + TABLE1 + " sample by 1d grouping sets ((k), ())",
                    "select ts, sum(v) s from " + TABLE1 + " sample by 1d grouping sets (())",
                    "select timestamp_floor('1d', ts) ts, k, sum(v) s from " + TABLE1 + " group by timestamp_floor('1d', ts), rollup(k)",
                    "select ts, k, s from (select ts, k, sum(v) s from " + TABLE1 + " sample by 1d cube(k))",
                    "with t as (select ts, k, sum(v) s from " + TABLE1 + " sample by 1d rollup(k)) select ts, k, s from t",
            };
            final String[] errorTokens = {"k)", "(k)", "1d", "group by", "k))", "k))"};
            for (int i = 0; i < queries.length; i++) {
                final String sql = "create materialized view test as (" + queries[i] + ") partition by day";
                int position = sql.indexOf(errorTokens[i]);
                if (errorTokens[i].startsWith("(")) {
                    position++;
                }
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(position, message);
                assertNull(getMatViewDefinition("test"));
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorFromOrigin() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', ts, '2024-01-01T06:00:00Z') bucket, avg(v) avg from " + TABLE1,
                    "'2024-01-01T06:00:00Z'",
                    "timestamp_floor() in a materialized view does not support a from origin, use the offset argument"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', ts, 1000::timestamp, null, 'Europe/Berlin') bucket, avg(v) avg from " + TABLE1 + " group by 1",
                    "::timestamp",
                    "timestamp_floor_utc() in a materialized view does not support a from origin, use the offset argument"
            );
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorFromEpochOrigin() throws Exception {
        // weeks from the epoch start on Thursday, and a zone behind UTC floors the first instants after it to the epoch
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2, true, "timestamp_ns");
            final String[][] refused = {
                    {TABLE1, "timestamp_floor('1w', ts, '1970-01-01')", "'1970"},
                    {TABLE2, "timestamp_floor('1w', ts, '1970-01-01')", "'1970"},
                    {TABLE1, "timestamp_floor('1d', ts, 0::date)", "::"},
                    {TABLE1, "timestamp_floor('2w', ts, '1970-01-01T00:00:00.000000Z'::timestamp)", "::"},
                    {TABLE1, "timestamp_floor('1w', ts, 0::timestamp_ns, null, null)", "::"},
                    {TABLE2, "timestamp_floor('3w', ts, 0::timestamp, '00:00', null)", "::"},
                    {TABLE1, "timestamp_floor('1w', ts, '1970-01-01', '-00:00', 'UTC')", "'1970"},
                    {TABLE1, "timestamp_floor_utc('1w', ts, '1970-01-01', null, null)", "'1970"},
                    {TABLE1, "timestamp_floor_utc('1w', ts, '1970-01-01', '+00:00', 'Europe/Berlin')", "'1970"},
                    {TABLE1, "timestamp_floor_utc('1w', ts, '1970-01-01', null, '+02:00')", "'1970"},
                    {TABLE1, "timestamp_floor_utc('1d', ts, '1970-01-01', null, 'America/New_York')", "'1970"},
                    {TABLE2, "timestamp_floor_utc('15m', ts, '1970-01-01', '00:00', '-05:00')", "'1970"},
                    {TABLE1, "timestamp_floor_utc('1y', ts, '1970-01-01', null, '-00:01')", "'1970"},
                    {TABLE1, "timestamp_floor_utc('3M', ts, '1970-01-01', null, 'America/Los_Angeles')", "'1970"}
            };
            for (String[] shape : refused) {
                final String floor = shape[1];
                assertTimestampFloorRejected(
                        shape[0],
                        "select " + floor + " ts, sum(v) s from " + shape[0] + " group by 1",
                        shape[2],
                        floor.substring(0, floor.indexOf('('))
                                + "() in a materialized view does not support a from origin, use the offset argument"
                );
            }
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1w', ts, '1970-01-01', 'abc', null) ts, sum(v) s from "
                            + TABLE1 + " group by 1",
                    "'abc'",
                    "invalid offset: abc"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', ts, '1970-01-01', null, 'Mars/Phobos') ts, sum(v) s from "
                            + TABLE1 + " group by 1",
                    "'Mars",
                    "invalid timezone: Mars/Phobos"
            );
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorFromEpochOriginDefinition() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2, true, "timestamp_ns");
            // the base table, the floor, and the interval, unit, time zone and offset of the view's grid
            final String[][] accepted = {
                    {TABLE1, "timestamp_floor('100U', ts, '1970-01-01')", "100", "U", null, null},
                    {TABLE1, "timestamp_floor('500T', ts, '1970-01-01T00:00:00Z'::timestamp)", "500", "T", null, null},
                    {TABLE1, "timestamp_floor('30s', ts, 0::timestamp_ns)", "30", "s", null, null},
                    {TABLE1, "timestamp_floor('15m', ts, '1970-01-01', null, null)", "15", "m", null, null},
                    {TABLE1, "timestamp_floor('2h', ts, '1970-01-01', '00:00', 'UTC')", "2", "h", "UTC", "00:00"},
                    {TABLE1, "timestamp_floor('3d', ts, '1970-01-01')", "3", "d", null, null},
                    {TABLE2, "timestamp_floor('7d', ts, '1970')", "7", "d", null, null},
                    {TABLE1, "timestamp_floor('3M', ts, '1970-01-01')", "3", "M", null, null},
                    {TABLE2, "timestamp_floor('2y', ts, 0::timestamp)", "2", "y", null, null},
                    {TABLE1, "timestamp_floor('1w', ts, '1970-01-01', '01:00', null)", "1", "w", null, "01:00"},
                    {TABLE1, "timestamp_floor('2w', ts, null)", "2", "w", null, null},
                    {TABLE2, "timestamp_floor('1w', ts, null::timestamp)", "1", "w", null, null},
                    {TABLE1, "timestamp_floor_utc('1h', ts, '1970-01-01', null, null)", "1", "h", null, null},
                    {TABLE1, "timestamp_floor_utc('1h', ts, '1970-01-01', null, '+00:00')", "1", "h", "+00:00", null},
                    {TABLE1, "timestamp_floor_utc('1d', ts, '1970-01-01', null, 'Europe/Berlin')", "1", "d",
                            "Europe/Berlin", null},
                    {TABLE1, "timestamp_floor_utc('1M', ts, '1970-01-01', '01:00', 'America/New_York')", "1", "M",
                            "America/New_York", "01:00"},
                    {TABLE2, "timestamp_floor_utc('1w', ts, '1970-01-01', '-01:00', '-05:00')", "1", "w", "-05:00",
                            "-01:00"}
            };
            for (int i = 0; i < accepted.length; i++) {
                final String[] shape = accepted[i];
                final String query = "select " + shape[1] + " ts, sum(v) s from " + shape[0] + " group by 1";
                final int interval = Integer.parseInt(shape[2]);
                final char unit = shape[3].charAt(0);
                final String name = "test" + i;
                final int type = MatViewDefinition.REFRESH_TYPE_IMMEDIATE;
                execute("create materialized view " + name + " as (" + query + ") partition by day");
                assertMatViewDefinition(type, name, query, shape[0], interval, unit, shape[4], shape[5]);
                assertMatViewDefinitionFile(type, name, query, shape[0], interval, unit, shape[4], shape[5]);
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorLocalTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', ts, null, null, 'Europe/Berlin') bucket, avg(v) avg from " + TABLE1 + " group by 1",
                    "'Europe/Berlin'",
                    "timestamp_floor() with a time zone floors to local time, use timestamp_floor_utc() in a materialized view"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1h', ts, null, '00:30', '+01:00') bucket, avg(v) avg from " + TABLE1,
                    "'+01:00'",
                    "timestamp_floor() with a time zone floors to local time, use timestamp_floor_utc() in a materialized view"
            );
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorNotDesignatedTimestamp() throws Exception {
        // A timestamp_floor() that floors anything but the base table's designated timestamp, read as itself or, at a
        // grid no finer than a millisecond, as a DATE, or through nested bucketings, does not bucket the base
        // timestamp: CREATE refuses it as it refuses such a SAMPLE BY, at the view's timestamp column. So does a floor
        // whose argument is another floor call rather than a column.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            execute("create table t (ts timestamp, ts2 timestamp, v long) timestamp(ts) partition by day wal");
            execute("create table tn (ts timestamp_ns, v long) timestamp(ts) partition by day wal");
            final String[][] refused = {
                    {"t", "select timestamp_floor('1d', ts2) bucket, avg(v) avg from t"},
                    {"t", "select timestamp_floor_utc('1d', ts2, null, null, 'Europe/Berlin') bucket, avg(v) avg from t group by 1"},
                    {"t", "select timestamp_floor('500U', ts::date) bucket, avg(v) avg from t"},
                    {"t", "select timestamp_floor('1d', ts::timestamp_ns) bucket, avg(v) avg from t"},
                    {"tn", "select timestamp_floor('1d', ts::timestamp) bucket, avg(v) avg from tn"},
                    {"tn", "select timestamp_floor('1d', ts::date) bucket, avg(v) avg from tn"},
                    {"t", "select timestamp_floor('1d', to_timezone(ts, 'Europe/Berlin')) bucket, avg(v) avg from t"},
                    {"t", "select timestamp_floor('1d', ts) bucket, avg(v) avg from (select ts2 ts, v from t)"},
                    {"t", "select timestamp_floor('1h', p.ts) bucket, avg(t.v) avg from t join " + TABLE1 + " p on t.v = p.v"},
                    {"t", "select timestamp_floor('1d', timestamp_floor('1h', ts)) bucket, avg(v) avg from t"}
            };
            for (String[] shape : refused) {
                assertTimestampFloorRejected(shape[0], shape[1], "timestamp_floor", AGGREGATING_TIMESTAMP_ERROR);
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorOverNestedSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String hourly = "(select ts, sum(v) s from " + TABLE1 + " sample by 1h)";
            final String daily = "(select ts, sum(v) s from " + TABLE1 + " sample by 1d)";
            final String dailyByKey = "(select ts, k, sum(v) s from " + TABLE1 + " sample by 1d)";
            final String[] queries = {
                    "select timestamp_floor('1d', ts) ts, sum(s) s from " + hourly + " order by ts",
                    "select timestamp_floor('1d', ts) ts, sum(s) s from " + hourly,
                    "select timestamp_floor('1d', ts) ts, s from " + hourly + " order by ts",
                    "select timestamp_floor('1d', ts) ts, sum(s) s from (select ts, sum(v) s from (select * from " + TABLE1 + " where v > 0) sample by 1h) order by ts",
                    "select timestamp_floor('1M', ts) ts, sum(s) s from " + daily + " order by ts",
                    "select timestamp_floor('1w', ts) ts, sum(s) s from " + daily + " order by ts",
                    "select timestamp_floor('1y', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 3M) order by ts",
                    "select timestamp_floor_utc('1h', ts, null, '00:30', null) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 30m) order by ts",
                    "select timestamp_floor_utc('1d', ts, null, null, 'Europe/Berlin') ts, sum(s) s from (select ts, sum(v) s from " + TABLE1
                            + " sample by 1h align to calendar time zone 'Europe/Berlin') order by ts",
                    "select ts, sum(s) s from " + hourly,
                    "select timestamp_floor('1h', ts) ts, k, sum(s) s from " + dailyByKey + " order by ts",
                    "select timestamp_floor('1h', ts) ts, k, sum(s) s from " + dailyByKey + " group by 1, k",
                    "select timestamp_floor('1h', ts) ts, s from " + daily + " order by ts",
                    "select timestamp_floor('1h', ts) ts, sum(s) s from (select ts, sum(v) s from (select * from " + TABLE1 + " where v > 0) sample by 1d) order by ts",
                    "select timestamp_floor('1d', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1h align to calendar time zone 'Europe/Berlin') order by ts",
                    "select timestamp_floor('1h', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1d align to calendar time zone 'Europe/Berlin') order by ts",
                    "select timestamp_floor('1d', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 30m align to calendar time zone 'Asia/Kolkata') order by ts"
            };
            final char[] units = {'d', 'd', 'd', 'd', 'M', 'w', 'y', 'h', 'd', 'h', 'd', 'd', 'd', 'd', 'd', 'd', 'd'};
            final String[] timeZones = {null, null, null, null, null, null, null, null, "Europe/Berlin", null, null, null, null, null, null, "Europe/Berlin", null};
            final String[] offsets = {null, null, null, null, null, null, null, "00:30", null, null, null, null, null, null, null, null, null};
            for (int i = 0; i < queries.length; i++) {
                execute("create materialized view test" + i + " as (" + queries[i] + ") partition by day");
                assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], TABLE1, 1, units[i], timeZones[i], offsets[i]);
                assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], TABLE1, 1, units[i], timeZones[i], offsets[i]);
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorNamesTimestamp() throws Exception {
        // The view designates the first timestamp_floor() of the select list that computes its groups, and takes its
        // grid from it. HAVING changes neither.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String[][] shapes = {
                    {"select timestamp_floor('1d', ts) ts, k, max(v) m from " + TABLE1 + " group by timestamp_floor('1d', ts), k%s", "ts", "d"},
                    {"select timestamp_floor('1h', ts) h, timestamp_floor('1d', ts) d, max(v) m from " + TABLE1
                            + " group by timestamp_floor('1d', ts), timestamp_floor('1h', ts)%s", "h", "h"},
                    {"select timestamp_floor('1d', ts) d, timestamp_floor('1h', ts) h, max(v) m from " + TABLE1
                            + " group by timestamp_floor('1h', ts), timestamp_floor('1d', ts)%s", "d", "d"},
                    {"select timestamp_floor('1d', ts) d, timestamp_floor('1h', ts) h, max(v) m from " + TABLE1 + " group by 2, 1%s order by d", "d", "d"},
                    {"select h, d, m from (select timestamp_floor('1d', ts) d, timestamp_floor('1h', ts) h, max(v) m from " + TABLE1 + " group by 1, 2%s)", "d", "d"},
                    // the clause reads a bucket that the select list computes over the keys
                    {"select timestamp_floor('1d', ts) d, max(v) m from " + TABLE1 + " group by ts%s", "d", "d"},
                    {"select max(v) + 1 n, max(v) m, k, timestamp_floor('1d', ts) d from " + TABLE1 + " group by k, timestamp_floor('1d', ts)%s", "d", "d"},
            };
            for (int i = 0; i < shapes.length; i++) {
                final String[] havings = {"", " having max(v) < 5", " having " + (i == 5 ? "d > 0 and " : "") + "m < 5"};
                for (int j = 0; j < havings.length; j++) {
                    final String name = "test" + i + '_' + j;
                    final String query = String.format(shapes[i][0], havings[j]);
                    execute("create materialized view " + name + " as (" + query + ") partition by day");
                    assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, name, query, TABLE1, 1, shapes[i][2].charAt(0), null, null);
                    try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists(name))) {
                        assertEquals(query, shapes[i][1], metadata.getColumnName(metadata.getTimestampIndex()));
                    }
                }
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorOfDeclaredTimestamp() throws Exception {
        // A TIMESTAMP clause names the view's timestamp, whose bucketing is the grid, whichever bucketing comes first.
        assertMemoryLeak(() -> {
            execute("create table t (x int, ts2 timestamp, ts timestamp) timestamp(ts) partition by day wal");
            final String hourOfOtherColumn = "select timestamp_floor('1h', ts2) a, timestamp_floor('1d', ts) ts, sum(x) s from t group by 1, 2";
            execute("create materialized view hv as (" + hourOfOtherColumn + ") timestamp(ts) partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "hv", hourOfOtherColumn, "t", 1, 'd', null, null);
            final String monthOverDays = "select ts, timestamp_floor('1M', ts) m, sum(x) s from t sample by 1d";
            execute("create materialized view mv as (" + monthOverDays + ") timestamp(m) partition by month");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "mv", monthOverDays, "t", 1, 'M', null, null);

            final String unbucketed = "select timestamp_floor('1h', ts2) a, ts, sum(x) s from t group by 1, 2";
            final String sql = "create materialized view uv as (" + unbucketed + ") timestamp(ts) partition by day";
            assertExceptionNoLeakCheck(sql, sql.indexOf("timestamp(ts)") + "timestamp(".length(), AGGREGATING_TIMESTAMP_ERROR);
            // the timestamp takes its days from below an explicit GROUP BY, out of the grid's reach
            final String daysBelowGroupBy = "select timestamp_floor('1h', ts2) a, ts, sum(s) s from "
                    + "(select timestamp_floor('1d', ts) ts, ts2, sum(x) s from t group by 1, 2) group by a, ts";
            final String daysSql = "create materialized view dv as (" + daysBelowGroupBy + ") timestamp(ts) partition by day";
            assertExceptionNoLeakCheck(daysSql, daysSql.indexOf("timestamp(ts)") + "timestamp(".length(), AGGREGATING_TIMESTAMP_ERROR);
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorOverNestedTimestampFloor() throws Exception {
        // A timestamp_floor() of a column that a nested timestamp_floor() spells, as a grouping key or a projection,
        // buckets the base timestamp as a timestamp_floor() over a nested SAMPLE BY does: the grid fits the nested
        // buckets, or takes them when each of them holds whole grid buckets.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String hourly = "(select timestamp_floor('1h', ts) t, sum(v) s from " + TABLE1 + " group by 1)";
            final String[] queries = {
                    "select timestamp_floor('1d', t) ts, sum(s) s from " + hourly + " order by ts",
                    "select timestamp_floor('1h', t) ts, sum(s) s from (select timestamp_floor('1d', ts) t, sum(v) s from " + TABLE1 + " group by 1) order by ts",
                    "select timestamp_floor('1h', x) ts, avg(v) avg from (select timestamp_floor('1d', ts) x, v from " + TABLE1 + ") order by ts",
                    "select timestamp_floor_utc('1d', t, null, null, 'Europe/Berlin') ts, sum(s) s from " + hourly + " order by ts",
                    "select timestamp_floor_utc('2h', t, null, '00:30', null) ts, sum(s) s from (select timestamp_floor_utc('1h', ts, null, '00:30', null) t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "select timestamp_floor('15m', t) ts, sum(s) s from (select timestamp_floor_utc('1d', ts, null, '+01:00', null) t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "select ts, sum(s) s from (select timestamp_floor('1h', ts) ts, sum(v) s from "
                            + TABLE1 + " group by 1 order by 1) sample by 1d",
                    "select timestamp_floor('1d', t) ts, sum(s) s from (select timestamp_floor('1h', ts, '1970-01-01') t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts"
            };
            final int[] intervals = {1, 1, 1, 1, 2, 1, 1, 1};
            final char[] units = {'d', 'd', 'd', 'd', 'h', 'd', 'd', 'd'};
            final String[] timeZones = {null, null, null, "Europe/Berlin", null, null, null, null};
            final String[] offsets = {null, null, null, null, "00:30", "+01:00", null, null};
            for (int i = 0; i < queries.length; i++) {
                execute("create materialized view test" + i + " as (" + queries[i] + ") partition by day");
                assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], TABLE1, intervals[i], units[i], timeZones[i], offsets[i]);
                assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], TABLE1, intervals[i], units[i], timeZones[i], offsets[i]);
            }
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorOverNestedTimestampFloorRejected() throws Exception {
        // A nested timestamp_floor() carries its grid under the rules of the grid's own: aligned buckets, no from
        // origin, and no local time zone.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', t) ts, sum(s) s from (select timestamp_floor_utc('1h', ts, null, '00:30', null) t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "'1h'",
                    "the materialized view's sampling interval and a nested timestamp_floor_utc() interval must have aligned buckets, one evenly dividing the other"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', t, null, null, 'Asia/Kolkata') ts, sum(s) s from (select timestamp_floor('1h', ts) t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "'1h'",
                    "the materialized view's sampling interval and a nested timestamp_floor() interval must have aligned buckets, one evenly dividing the other"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', t) ts, sum(s) s from (select timestamp_floor('1h', ts, '2024-01-01T00:20:00.000000Z', null, null) t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "'2024-01-01T00:20:00.000000Z'",
                    "timestamp_floor() in a materialized view does not support a from origin, use the offset argument"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('2w', t) ts, sum(s) s from (select timestamp_floor('1w', ts, '1970-01-01') t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "'1970-01-01'",
                    "timestamp_floor() in a materialized view does not support a from origin, use the offset argument"
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', t) ts, sum(s) s from (select timestamp_floor('1h', ts, null, null, 'Europe/Berlin') t, sum(v) s from "
                            + TABLE1 + " group by 1) order by ts",
                    "'Europe/Berlin'",
                    "timestamp_floor() with a time zone floors to local time, use timestamp_floor_utc() in a materialized view"
            );
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorOverNestedSampleByRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String message = "the materialized view's sampling interval and a nested SAMPLE BY interval must have aligned buckets, one evenly dividing the other";
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 5h) order by ts",
                    "5h)",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('2h', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1h align to calendar with offset '00:30') order by ts",
                    "1h align",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1y', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 5M) order by ts",
                    "5M)",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1M', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1w) order by ts",
                    "1w)",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1d', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1h align to calendar time zone 'Asia/Kolkata') order by ts",
                    "1h align",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor('1h', ts) ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1d align to calendar time zone 'Asia/Kolkata') order by ts",
                    "1d align",
                    message
            );
            for (String zone : new String[]{"Europe/Berlin", "Europe/Helsinki"}) {
                assertTimestampFloorRejected(
                        TABLE1,
                        "select ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 2h align to calendar time zone '" + zone + "') "
                                + "sample by 1d align to calendar time zone '" + zone + "'",
                        "2h align",
                        message
                );
            }
            // Berlin skips 02:30 on the spring-forward day, so that day starts at the shift instant, 01:00Z, inside an hour from :30.
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', ts, null, '02:30', 'Europe/Berlin') ts, sum(s) s from (select ts, sum(v) s from " + TABLE1
                            + " sample by 1h align to calendar with offset '00:30') order by ts",
                    "1h align",
                    message
            );
        });
    }

    @Test
    public void testCreateMatViewGroupByTimestampFloorRuntimeConstantArguments() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String message = "timestamp_floor_utc() in a materialized view requires a constant offset and time zone";
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', ts, null, null, current_user()) bucket, avg(v) avg from " + TABLE1 + " group by 1",
                    "current_user",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select timestamp_floor_utc('1d', ts, null, current_user(), 'Europe/Berlin') bucket, avg(v) avg from " + TABLE1,
                    "current_user",
                    message
            );
        });
    }

    @Test
    public void testCreateMatViewInvalidColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select ts, avg(no_col_like_this) as avg from " + TABLE1 + " sample by 30s) partition by DAY")
                    .noLeakCheck()
                    .fails(49, "Invalid column: no_col_like_this");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewInvalidPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by 3d")
                    .noLeakCheck()
                    .fails(99, "'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected");
            assertNull(getMatViewDefinition("test"));

            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by NONE")
                    .noLeakCheck()
                    .fails(99, "materialized view has to be partitioned");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewInvalidTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 30s";
            assertQuery("create materialized view testView as (" + query + ") timestamp(k) partition by week")
                    .noLeakCheck()
                    .fails(103, "TIMESTAMP column expected [actual=SYMBOL]");
            assertNull(getMatViewDefinition("testView"));
        });
    }

    @Test
    public void testCreateMatViewInvalidTtl() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day ttl 12 hours")
                    .noLeakCheck()
                    .fails(107, "TTL value must be an integer multiple of the partition size (its time interval)");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewJoinDroppedOrRenamedToBaseAfterBind() throws Exception {
        // When a joined table is dropped or renamed over the base table between bind and plan validation,
        // SamplingGrid.readTimestampFloorAlignment() calls isBaseTableScan(), which detects the stale token
        // before validateStride() rejects the 1500n stride on the microsecond base table and before
        // PlanTables.refresh() runs, retrying so the second bind reports the missing table.
        assertMemoryLeak(() -> {
            final String createViewSql = "CREATE MATERIALIZED VIEW mv_join_stale WITH BASE " + TABLE1
                    + " AS (SELECT timestamp_floor('1500n', d.ts) AS ts, avg(t.v) AS avg_v FROM " + TABLE1
                    + " t JOIN dim d ON (k) GROUP BY ts) PARTITION BY DAY";
            for (int mode = 0; mode < 2; mode++) {
                final boolean isRenameToBase = mode == 1;
                createTable(TABLE1);
                execute("CREATE TABLE dim (ts TIMESTAMP, k SYMBOL, name STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final AtomicInteger bindCount = new AtomicInteger();
                try (
                        SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                            @Override
                            public void setMatViewCompile(boolean isMatViewCompile) {
                                super.setMatViewCompile(isMatViewCompile);
                                if (!isMatViewCompile && bindCount.getAndIncrement() == 0) {
                                    try {
                                        if (isRenameToBase) {
                                            execute("DROP TABLE " + TABLE1);
                                            execute("RENAME TABLE dim TO " + TABLE1);
                                        } else {
                                            execute("DROP TABLE dim");
                                        }
                                    } catch (Exception e) {
                                        throw new AssertionError(e);
                                    }
                                }
                            }
                        };
                        SqlCompiler compiler = engine.getSqlCompiler();
                        Operation op = compiler.compile(createViewSql, context).getOperation()
                ) {
                    context.with(sqlExecutionContext.getSecurityContext());
                    try (OperationFuture future = op.execute(context, null)) {
                        future.await();
                        Assert.fail("expected SqlException");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist [table=dim]");
                    }
                }
                Assert.assertEquals(2, bindCount.get());
                assertNull(getMatViewDefinition("mv_join_stale"));
                execute("DROP TABLE " + TABLE1);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCreateMatViewJoinSharedTableId() throws Exception {
        // Two live tables can share the same tableId (e.g. after table ID reset or legacy backup/restore).
        // Selecting a plain column from the joined table must treat it as a distinct live table rather than
        // misclassifying the scan as a stale reference to the base table and exhausting retries.
        assertMemoryLeak(() -> {
            // Case 1: WAL base table + non-WAL dimension table sharing the same tableId.
            execute("CREATE TABLE trades (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int tradesId = engine.verifyTableName("trades").getTableId();
            engine.getTableIdGenerator().reset();
            engine.getTableIdGenerator().ensureAtLeast(tradesId - 1);
            execute("CREATE TABLE dim (k SYMBOL, name STRING)");
            Assert.assertEquals(tradesId, engine.verifyTableName("dim").getTableId());

            execute("INSERT INTO dim VALUES ('a', 'alpha'), ('b', 'beta')");
            execute("INSERT INTO trades VALUES ('2024-01-01T00:10:00.000000Z', 'a', 10.0), ('2024-01-01T00:20:00.000000Z', 'a', 20.0), ('2024-01-01T01:05:00.000000Z', 'b', 30.0)");
            drainWalQueue();

            execute("CREATE MATERIALIZED VIEW mv_join_nonwal WITH BASE trades AS (SELECT t.ts, d.name, avg(t.v) AS avg_v FROM trades t JOIN dim d ON (k) SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertQuery0(
                    """
                            ts\tname\tavg_v
                            2024-01-01T00:00:00.000000Z\talpha\t15.0
                            2024-01-01T01:00:00.000000Z\tbeta\t30.0
                            """,
                    "mv_join_nonwal",
                    "ts"
            );

            // Case 2: WAL base table + WAL dimension table sharing the same tableId.
            execute("CREATE TABLE trades2 (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int trades2Id = engine.verifyTableName("trades2").getTableId();
            engine.getTableIdGenerator().reset();
            engine.getTableIdGenerator().ensureAtLeast(trades2Id - 1);
            execute("CREATE TABLE dim2 (ts TIMESTAMP, k SYMBOL, name STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            Assert.assertEquals(trades2Id, engine.verifyTableName("dim2").getTableId());

            execute("INSERT INTO dim2 VALUES ('2024-01-01T00:00:00.000000Z', 'a', 'alpha2'), ('2024-01-01T00:00:00.000000Z', 'b', 'beta2')");
            execute("INSERT INTO trades2 VALUES ('2024-01-01T00:10:00.000000Z', 'a', 40.0), ('2024-01-01T01:05:00.000000Z', 'b', 60.0)");
            drainWalQueue();

            execute("CREATE MATERIALIZED VIEW mv_join_wal WITH BASE trades2 AS (SELECT t.ts, d.name, avg(t.v) AS avg_v FROM trades2 t JOIN dim2 d ON (k) SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertQuery0(
                    """
                            ts\tname\tavg_v
                            2024-01-01T00:00:00.000000Z\talpha2\t40.0
                            2024-01-01T01:00:00.000000Z\tbeta2\t60.0
                            """,
                    "mv_join_wal",
                    "ts"
            );
        });
    }

    @Test
    public void testCreateMatViewKeyedSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, avg(v) as avg, last(v) as last from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by day ttl 1 week");

            assertQuery0("ts\tk\tavg\tlast\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertFalse(metadata.isDedupKey(3));
                assertEquals(7 * 24, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewManual() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("CREATE MATERIALIZED VIEW test REFRESH MANUAL AS " + query);

            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_MANUAL, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_MANUAL, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
            }
        });
    }

    @Test
    public void testCreateMatViewLimitNotSupported() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            // Non-aggregating (passthrough) view: incremental refresh would apply the limit to
            // each refreshed timestamp slice, accumulating more rows than the defining query.
            assertQuery("create materialized view test as (select * from " + TABLE1 + " limit 2) partition by day")
                    .noLeakCheck()
                    .fails(61, "LIMIT on base table is not supported for materialized views: " + TABLE1);
            assertNull(getMatViewDefinition("test"));

            // lo,hi (range) form
            assertQuery("create materialized view test as (select * from " + TABLE1 + " limit 2, 5) partition by day")
                    .noLeakCheck()
                    .fails(61, "LIMIT on base table is not supported for materialized views: " + TABLE1);
            assertNull(getMatViewDefinition("test"));

            // aggregating SAMPLE BY view
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s limit 5) partition by day")
                    .noLeakCheck()
                    .fails(91, "LIMIT on base table is not supported for materialized views: " + TABLE1);
            assertNull(getMatViewDefinition("test"));

            // limit nested in a subquery over the base table
            assertQuery("create materialized view test as (select * from (select * from " + TABLE1 + " limit 2)) partition by day")
                    .noLeakCheck()
                    .fails(76, "LIMIT on base table is not supported for materialized views: " + TABLE1);
            assertNull(getMatViewDefinition("test"));

            // limit on a self-UNION over the base table
            assertQuery("create materialized view test as (select ts, v from " + TABLE1 + " union select ts, v from " + TABLE1 + " limit 2) partition by day")
                    .noLeakCheck()
                    .fails(96, "LIMIT on base table is not supported for materialized views: " + TABLE1);
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewLimitOnOtherTableAllowed() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);
            // LIMIT is rejected only on the base table's query subtree; a limited subquery over
            // another table is re-evaluated in full on every refresh, so it stays allowed.
            execute("create materialized view test with base " + TABLE1 + " as (select t1.ts, avg(t1.v) as avg from " + TABLE1 + " as t1 " +
                    "join (select v from " + TABLE2 + " limit 3) as t2 on v sample by 30s) partition by day");
            assertNotNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewMultipleTables() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);
            createTable(TABLE3);

            assertQuery("create materialized view test as (select t1.ts, avg(t1.v) as avg from " + TABLE1 + " as t1 " +
                    "join " + TABLE2 + " as t2 on v sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(34, "query references multiple tables (views are expanded to their underlying physical tables), use 'WITH BASE' to explicitly select the base table");
            assertNull(getMatViewDefinition("test"));

            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE3 + " sample by 30s " +
                    "union select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(34, "query references multiple tables (views are expanded to their underlying physical tables), use 'WITH BASE' to explicitly select the base table");
            assertNull(getMatViewDefinition("test"));

            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE3 + " sample by 30s " +
                    "union select t1.ts, avg(t1.v) as avg from " + TABLE1 + " as t1 join " + TABLE2 +
                    " as t2 on v sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(34, "query references multiple tables (views are expanded to their underlying physical tables), use 'WITH BASE' to explicitly select the base table");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoAggrFunction() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select ts from " + TABLE1 + " sample by 10s) partition by day")
                    .noLeakCheck()
                    .fails(66, "at least one aggregation function must be present in 'select' or 'having' clause");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stocks_d1_ohlcv (ts TIMESTAMP, ticker SYMBOL, close DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String create = """
                    CREATE MATERIALIZED VIEW test_view AS (
                        WITH t1 AS (
                            SELECT ts, ticker, greatest(close, close + 1) AS close
                            FROM stocks_d1_ohlcv
                        )
                        SELECT ticker, avg(close) AS avg
                        FROM t1
                        SAMPLE BY 1d
                        ORDER BY ticker
                    ) PARTITION BY MONTH
                    """;
            assertQuery(create)
                    .noLeakCheck()
                    .fails(create.indexOf('(') + 1, "materialized view query is required to have designated timestamp");
            assertNull(getMatViewDefinition("test_view"));
        });
    }

    @Test
    public void testCreateMatViewNoPartitionBy() throws Exception {
        testCreateMatViewNoPartitionBy(true);
    }

    @Test
    public void testCreateMatViewNoPartitionByInvalidTtl() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) ttl 12 hours")
                    .noLeakCheck()
                    .fails(90, "TTL value must be an integer multiple of the partition size (its time interval)");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoPartitionByInvalidMonthsTtl() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // sample by 2h derives a YEAR partition; 7 months is not a whole number of years,
            // so the months-based (negative) TTL must be rejected at build time.
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 2h) ttl 7 months")
                    .noLeakCheck()
                    .fails(89, "TTL value must be an integer multiple of the partition size (its time interval)");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoPartitionByNoParentheses() throws Exception {
        testCreateMatViewNoPartitionBy(false);
    }

    @Test
    public void testCreateMatViewNoSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // A non-aggregating projection (no SAMPLE BY / timestamp_floor) is now a valid
            // "passthrough" materialized view: it copies matching base rows 1:1.
            execute("create materialized view test as (select * from " + TABLE1 + " where v % 2 = 0) partition by day");
            assertNotNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoTables() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("create materialized view test as (select 1 from long_sequence(1)) partition by day")
                    .noLeakCheck()
                    .fails(34, "missing base table, materialized views have to be based on a table");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNoTimestampInSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("create materialized view test as (select k, max(v) as v_max from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(34, "TIMESTAMP column does not exist or not present in select list [name=ts]");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicFunction() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            // nested in SELECT
            assertQuery("create materialized view test as select coalesce(ts, now()) ts, avg(v) as avg from " + TABLE1 + " sample by 30s")
                    .noLeakCheck()
                    .fails(53, "non-deterministic function cannot be used in materialized view: now");
            assertNull(getMatViewDefinition("test"));

            // WHERE clause
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " where ts in today() sample by 30s) partition by month")
                    .noLeakCheck()
                    .fails(83, "non-deterministic function cannot be used in materialized view: today");
            assertNull(getMatViewDefinition("test"));

            assertQuery("create materialized view test as select ts, avg(v) as avg from " + TABLE1 + " where k is not null and now() = '2020-01-01' sample by 30s")
                    .noLeakCheck()
                    .fails(94, "non-deterministic function cannot be used in materialized view: now");
            assertNull(getMatViewDefinition("test"));

            // IN (cursor)
            assertQuery("create materialized view test as select ts, avg(v) as avg from " + TABLE1 + " where ts in (select now()) sample by 30s")
                    .noLeakCheck()
                    .fails(90, "non-deterministic function cannot be used in materialized view: now");
            assertNull(getMatViewDefinition("test"));

            // JOIN
            assertQuery("create materialized view test with base " + TABLE1 + " as select t1.ts, max(t2.dt) as max from " + TABLE1 + " t1 " +
                    "left outer join (select k, sysdate() dt from " + TABLE2 + ") t2 on (k) sample by 30s")
                    .noLeakCheck()
                    .fails(124, "non-deterministic function cannot be used in materialized view: sysdate");
            assertNull(getMatViewDefinition("test"));

            // UNION
            assertQuery("create materialized view test with base " + TABLE1 + " as select t1.ts, max(t2.ts) as max from " + TABLE1 + " t1 " +
                    "left outer join (select 'a' k, '2020-01-01' ts union all select 'b' k, systimestamp() ts) t2 on (k) sample by 30s")
                    .noLeakCheck()
                    .fails(168, "non-deterministic function cannot be used in materialized view: systimestamp");
            assertNull(getMatViewDefinition("test"));

            // ORDER BY
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s order by rnd_int(), ts)")
                    .noLeakCheck()
                    .fails(94, "non-deterministic function cannot be used in materialized view: rnd_int");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewNonDeterministicFunctionInSelect() throws Exception {
        final String[][] functions = new String[][]{
                {"sysdate()", "sysdate"},
                {"systimestamp()", "systimestamp"},
                {"today()", "today"},
                {"yesterday()", "yesterday"},
                {"tomorrow()", "tomorrow"},
                {"rnd_bin()", "rnd_bin"},
                {"rnd_bin(4,4,4)", "rnd_bin"},
                {"rnd_byte()", "rnd_byte"},
                {"rnd_byte(1,4)", "rnd_byte"},
                {"rnd_boolean()", "rnd_boolean"},
                {"rnd_char()", "rnd_char"},
                {"rnd_date()", "rnd_date"},
                {"rnd_date(1,4,5)", "rnd_date"},
                {"rnd_double()", "rnd_double"},
                {"rnd_double(5)", "rnd_double"},
                {"rnd_double_array(2)", "rnd_double_array"},
                {"rnd_float()", "rnd_float"},
                {"rnd_float(5)", "rnd_float"},
                {"rnd_int()", "rnd_int"},
                {"rnd_int(1,4,5)", "rnd_int"},
                {"rnd_short()", "rnd_short"},
                {"rnd_short(1,5)", "rnd_short"},
                {"rnd_long()", "rnd_long"},
                {"rnd_long(1,4,5)", "rnd_long"},
                {"rnd_long256()", "rnd_long256"},
                {"rnd_long256(3)", "rnd_long256"},
                {"rnd_ipv4()", "rnd_ipv4"},
                {"rnd_ipv4('2.2.2.2/16', 2)", "rnd_ipv4"},
                {"rnd_str(1,4,5)", "rnd_str"},
                {"rnd_str(1,4,5,6)", "rnd_str"},
                {"rnd_str('abc','def','hij')", "rnd_str"},
                {"rnd_varchar(1,4,5)", "rnd_varchar"},
                {"rnd_varchar('abc','def','hij')", "rnd_varchar"},
                {"rnd_symbol(1,4,5,6)", "rnd_symbol"},
                {"rnd_symbol('abc','def','hij')", "rnd_symbol"},
                {"rnd_timestamp(to_timestamp('2024-03-01', 'yyyy-mm-dd'), to_timestamp('2024-04-01', 'yyyy-mm-dd'), 0)", "rnd_timestamp"},
                {"rnd_uuid4()", "rnd_uuid4"},
                {"rnd_uuid4(5)", "rnd_uuid4"},
                {"rnd_geohash(5)", "rnd_geohash"}
        };

        assertMemoryLeak(() -> {
            for (String[] func : functions) {
                testCreateMatViewNonDeterministicFunctionInSelect(func[0], func[1]);
            }
        });
    }

    @Test
    public void testCreateMatViewNonOptimizedSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, avg(v) as avg from (select ts, k, v+10 as v from " + TABLE1 + ") sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            assertQuery("select id,table_name,designatedTimestamp,partitionBy,maxUncommittedRows,o3MaxLag,walEnabled,directoryName,dedup,ttlValue,ttlUnit,table_type from tables()")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            id\ttable_name\tdesignatedTimestamp\tpartitionBy\tmaxUncommittedRows\to3MaxLag\twalEnabled\tdirectoryName\tdedup\tttlValue\tttlUnit\ttable_type
                            1\ttable1\tts\tDAY\t1000\t300000000\ttrue\ttable1~1\tfalse\t0\tHOUR\tT
                            2\ttest\tts\tWEEK\t1000\t-1\ttrue\ttest~2\tfalse\t0\tHOUR\tM
                            """);
        });
    }

    @Test
    public void testCreateMatViewNonOptimizedSampleByMultipleNanoTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1, true, "timestamp_ns");

            final String query = "select ts, 1L::timestamp_ns as ts2, avg(v) as avg from (select ts, k, v+10 as v from " + TABLE1 + ") sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(0, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewNonOptimizedSampleByMultipleTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, 1L::timestamp as ts2, avg(v) as avg from (select ts, k, v+10 as v from " + TABLE1 + ") sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(0, metadata.getTtlHoursOrMonths());
            }

            assertQuery("select id,table_name,designatedTimestamp,partitionBy,maxUncommittedRows,o3MaxLag,walEnabled,directoryName,dedup,ttlValue,ttlUnit,table_type from tables()")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            id\ttable_name\tdesignatedTimestamp\tpartitionBy\tmaxUncommittedRows\to3MaxLag\twalEnabled\tdirectoryName\tdedup\tttlValue\tttlUnit\ttable_type
                            1\ttable1\tts\tDAY\t1000\t300000000\ttrue\ttable1~1\tfalse\t0\tHOUR\tT
                            2\ttest\tts\tWEEK\t1000\t-1\ttrue\ttest~2\tfalse\t0\tHOUR\tM
                            """);
        });
    }

    @Test
    public void testCreateMatViewNonWalBaseTable() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1, false, "timestamp");
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(64, "base table has to be WAL enabled");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewPassthroughOverViewTargetChangedAfterBind() throws Exception {
        // When a passthrough CREATE MATERIALIZED VIEW reads through a regular view whose bound target table is
        // dropped, renamed to the base name, or mid-rename (aliased to the base name under the same directory)
        // between bind and plan validation, isPassthroughQuery() -> isBaseTableScan() detects the stale token
        // before rejecting the query as non-passthrough and retries.
        assertMemoryLeak(() -> {
            final String createViewSql = "CREATE MATERIALIZED VIEW mv_pass_view WITH BASE " + TABLE1
                    + " AS (SELECT ts, k, v FROM v) PARTITION BY DAY";
            for (int mode = 0; mode < 3; mode++) {
                final int currentMode = mode;
                createTable(TABLE1);
                execute("CREATE TABLE dim (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken dimToken = engine.verifyTableName("dim");
                execute("CREATE VIEW v AS (SELECT ts, k, v FROM " + TABLE1 + ")");

                final AtomicInteger bindCount = new AtomicInteger();
                final TableToken[] aliasToken = new TableToken[1];
                try (
                        SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                            @Override
                            public void setMatViewCompile(boolean isMatViewCompile) {
                                super.setMatViewCompile(isMatViewCompile);
                                if (isMatViewCompile && currentMode == 2 && bindCount.get() == 1 && aliasToken[0] != null) {
                                    engine.getTableNameRegistry().removeAlias(aliasToken[0]);
                                    aliasToken[0] = null;
                                    try {
                                        execute("RENAME TABLE dim TO " + TABLE1);
                                    } catch (Exception e) {
                                        throw new AssertionError(e);
                                    }
                                }
                                if (!isMatViewCompile && bindCount.getAndIncrement() == 0) {
                                    try {
                                        if (currentMode == 0) {
                                            execute("DROP TABLE dim");
                                        } else if (currentMode == 1) {
                                            execute("DROP TABLE " + TABLE1);
                                            execute("RENAME TABLE dim TO " + TABLE1);
                                        } else {
                                            execute("DROP TABLE " + TABLE1);
                                            aliasToken[0] = engine.getTableNameRegistry().addTableAlias(TABLE1, dimToken);
                                            Assert.assertNotNull(aliasToken[0]);
                                        }
                                    } catch (Exception e) {
                                        throw new AssertionError(e);
                                    }
                                }
                            }
                        };
                        SqlCompiler compiler = engine.getSqlCompiler()
                ) {
                    context.with(sqlExecutionContext.getSecurityContext());
                    try (Operation op = compiler.compile(createViewSql, context).getOperation()) {
                        execute("ALTER VIEW v AS (SELECT ts, k, v FROM dim)");
                        try (OperationFuture future = op.execute(context, null)) {
                            future.await();
                            Assert.fail("expected SqlException for mode " + currentMode);
                        } catch (SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist [table=dim]");
                        }
                    }
                } finally {
                    if (aliasToken[0] != null) {
                        engine.getTableNameRegistry().removeAlias(aliasToken[0]);
                        aliasToken[0] = null;
                    }
                }
                Assert.assertEquals("mode=" + currentMode, 2, bindCount.get());
                assertNull(getMatViewDefinition("mv_pass_view"));
                execute("DROP VIEW IF EXISTS v");
                execute("DROP TABLE IF EXISTS " + TABLE1);
                execute("DROP TABLE IF EXISTS dim");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCreateMatViewPassthroughPreservesTimestamp() throws Exception {
        assertPassthroughTimestampAccepted("SELECT * FROM base", "ts", false, "TIMESTAMP");
        assertPassthroughTimestampAccepted("SELECT b.ts, v * 2 AS v FROM base b WHERE v > 0", "ts", true, "TIMESTAMP");
        assertPassthroughTimestampAccepted("SELECT ts AS event_ts, v FROM base", "event_ts", false, "TIMESTAMP");
        assertPassthroughTimestampAccepted("SELECT ts AS \"in\", v FROM base", "\"in\"", true, "TIMESTAMP");
        assertPassthroughTimestampAccepted(
                "SELECT x AS event_ts, v FROM (SELECT ts AS x, v FROM base)", "event_ts", true, "TIMESTAMP"
        );
        assertPassthroughTimestampAccepted(
                "SELECT other AS ts, ts AS event_ts, v FROM base", "event_ts", true, "TIMESTAMP"
        );
        assertPassthroughTimestampAccepted(
                "SELECT ts, dateadd('d', 1, ts) AS shifted, v FROM base", "ts", false, "TIMESTAMP"
        );
    }

    @Test
    public void testCreateMatViewPassthroughPreservesTimestampNanos() throws Exception {
        assertPassthroughTimestampAccepted("SELECT ts AS event_ts, v FROM base", "event_ts", true, "TIMESTAMP_NS");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsConstantTimestamp() throws Exception {
        assertPassthroughTimestampRejected("SELECT '2026-01-01'::TIMESTAMP AS ts, v FROM base", "TIMESTAMP");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsImplicitTransformedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String sql = "CREATE MATERIALIZED VIEW shifted AS ("
                    + "SELECT ts, v FROM (SELECT dateadd('d', 1, ts) AS ts, v FROM base) TIMESTAMP(ts)) PARTITION BY DAY";
            assertQuery(sql).noLeakCheck().fails(
                    sql.indexOf("SELECT ts") + "SELECT ".length(),
                    "passthrough materialized view timestamp must reference the base table designated timestamp without transformation"
            );
            assertNull(engine.getTableTokenIfExists("shifted"));
        });
    }

    @Test
    public void testCreateMatViewPassthroughRejectsNonDesignatedTimestamp() throws Exception {
        assertPassthroughTimestampRejected("SELECT other AS ts, v FROM base", "TIMESTAMP");
        assertPassthroughTimestampRejected("SELECT other AS ts, v FROM base", "TIMESTAMP_NS");
        assertPassthroughTimestampRejected("SELECT ts AS other, other AS ts, v FROM base", "TIMESTAMP");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsNullTimestamp() throws Exception {
        assertPassthroughTimestampRejected("SELECT null::TIMESTAMP AS ts, v FROM base", "TIMESTAMP");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsTimestampCast() throws Exception {
        assertPassthroughTimestampRejected("SELECT ts::TIMESTAMP_NS AS ts, v FROM base", "TIMESTAMP");
        assertPassthroughTimestampRejected("SELECT ts::TIMESTAMP AS ts, v FROM base", "TIMESTAMP_NS");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsTransformedTimestamp() throws Exception {
        assertPassthroughTimestampRejected("SELECT dateadd('d', 1, ts) AS ts, v FROM base", "TIMESTAMP");
        assertPassthroughTimestampRejected("SELECT dateadd('d', -1, ts) AS ts, v FROM base", "TIMESTAMP");
        assertPassthroughTimestampRejected("SELECT dateadd('d', 1, ts) AS ts, v FROM base", "TIMESTAMP_NS");
    }

    @Test
    public void testCreateMatViewPassthroughRejectsTransformedTimestampNested() throws Exception {
        assertPassthroughTimestampRejected(
                "SELECT x AS ts, v FROM (SELECT dateadd('d', 1, ts) AS x, v FROM base)", "TIMESTAMP"
        );
        assertPassthroughTimestampRejected(
                "WITH shifted AS (SELECT dateadd('d', 1, ts) AS ts, v FROM base) SELECT * FROM shifted", "TIMESTAMP"
        );
    }

    @Test
    public void testCreateMatViewRejectsTimestampNotBucketingBaseTimestamp() throws Exception {
        // Refresh recomputes the base table's intervals of its designated timestamp, so CREATE refuses a view whose
        // SAMPLE BY or timestamp_floor() buckets another column or a shifted timestamp (questdb/questdb#6052): such a
        // view would miss rows while it reports valid. The error points at the query's timestamp column, at the
        // wildcard that carries it, or at TIMESTAMP(...) after the query when the statement names the timestamp there,
        // and no view is left behind. The same SQL over the designated timestamp creates the view.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y (x1 INT, s SYMBOL, ts1 TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts1) PARTITION BY DAY WAL");
            final String[][] refused = {
                    // the example of questdb/questdb#6052
                    {"create materialized view y_view as (select ts2, sum(x1) as sum_x1 from y timestamp(ts2) sample by 2s)", "ts2,"},
                    {"CREATE MATERIALIZED VIEW y_view AS (SELECT ts2 AS ts1, s, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') PARTITION BY DAY", "ts2 AS ts1"},
                    {"CREATE MATERIALIZED VIEW y_view AS (SELECT timestamp_floor('1h', ts2) AS ts, s, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) ORDER BY ts) PARTITION BY DAY", "timestamp_floor"},
                    {"CREATE MATERIALIZED VIEW y_view AS (SELECT ts, s, sum(x1) AS sum_x1 FROM (SELECT dateadd('m', 5, ts1) AS ts, s, x1 FROM y) TIMESTAMP(ts) SAMPLE BY 1h) PARTITION BY DAY", "ts, s, sum"},
                    {"CREATE MATERIALIZED VIEW y_view AS (SELECT * FROM (SELECT ts2, s, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) SAMPLE BY 1h)) PARTITION BY DAY", "*"},
                    {"CREATE MATERIALIZED VIEW y_view AS (SELECT ts2 AS ts, s, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) SAMPLE BY 1h) TIMESTAMP(ts) PARTITION BY DAY", "ts) PARTITION"}
            };
            for (String[] shape : refused) {
                final String sql = shape[0];
                Assert.assertEquals("the token must be unique", sql.indexOf(shape[1]), sql.lastIndexOf(shape[1]));
                assertQuery(sql).noLeakCheck().fails(
                        sql.indexOf(shape[1]),
                        "aggregating materialized view timestamp must bucket the base table designated timestamp without transformation"
                );
                assertNull(engine.getTableTokenIfExists("y_view"));
                assertNull(getMatViewDefinition("y_view"));
            }

            execute("CREATE MATERIALIZED VIEW y_view AS (SELECT ts1, sum(x1) AS sum_x1 FROM y SAMPLE BY 2s) PARTITION BY DAY");
            execute("""
                    INSERT INTO y VALUES
                    (1, 'a', '2024-01-01T00:00:00.500000Z', '2024-01-01T00:00:03.000000Z'),
                    (2, 'a', '2024-01-01T00:00:01.500000Z', '2024-01-01T00:00:01.000000Z'),
                    (4, 'b', '2024-01-01T00:00:02.100000Z', '2024-01-01T00:00:00.000000Z')
                    """);
            drainQueues();
            // bucketed by ts1; buckets of ts2 would hold 6 at 00:00 and 1 at 00:02
            assertQuery("y_view").timestamp("ts1").expectSize().noLeakCheck().returns("""
                    ts1\tsum_x1
                    2024-01-01T00:00:00.000000Z\t3
                    2024-01-01T00:00:02.000000Z\t4
                    """);
        });
    }

    @Test
    public void testCreateMatViewRejectsSampleByTimestampNotSelected() throws Exception {
        // SAMPLE BY buckets the column TIMESTAMP(...) names after the table, which the select list has to carry, not the
        // table's designated timestamp: selecting ts1 does not stand in for ts2. The error names ts2 and points at the
        // SELECT that leaves it out.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y (x1 INT, s SYMBOL, ts1 TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts1) PARTITION BY DAY WAL");
            final String[] refused = {
                    "CREATE MATERIALIZED VIEW y_view AS (SELECT ts1, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) SAMPLE BY 1h) PARTITION BY DAY",
                    "CREATE MATERIALIZED VIEW y_view AS (SELECT s, sum(x1) AS sum_x1 FROM y TIMESTAMP(ts2) SAMPLE BY 1h) PARTITION BY DAY"
            };
            for (String sql : refused) {
                assertQuery(sql).noLeakCheck().fails(
                        sql.indexOf("SELECT"),
                        "TIMESTAMP column does not exist or not present in select list [name=ts2]"
                );
                assertNull(engine.getTableTokenIfExists("y_view"));
            }
        });
    }

    @Test
    public void testCreateMatViewRewrittenSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, avg(v) as avg from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewRewrittenSampleByMultipleTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE3);

            final String query = "select ts, 1L::timestamp as ts2, avg(v) as avg from " + TABLE3 + " sample by 30s";
            execute("create materialized view test_view as (" + query + ") partition by day");

            assertQuery0("ts\tts2\tavg\n", "test_view", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test_view", query, TABLE3, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test_view", query, TABLE3, 30, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewSampleByAlignToFirstObservation() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, avg(v) as avg from " + TABLE1 + " sample by 1d align to first observation";
            assertQuery("create materialized view test as (" + query + ") partition by day")
                    .noLeakCheck()
                    .fails(84, "ALIGN TO FIRST OBSERVATION on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewSampleByBindVariableTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            bindVariableService.clear();
            bindVariableService.setStr(0, "Europe/Berlin");
            final String query = "select ts, avg(v) avg from (select ts, v from " + TABLE1 + " where v > 0) sample by 1h align to calendar time zone $1";
            assertQuery("create materialized view test as (" + query + ")")
                    .noLeakCheck()
                    .fails(141, "SAMPLE BY in a materialized view requires a constant offset and time zone");
            assertNull(getMatViewDefinition("test"));
        });
    }

    @Test
    public void testCreateMatViewSampleByConstantTimeZoneAndOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String folded = "select ts, avg(v) avg from " + TABLE1 + " where ts in '2024' sample by 1d align to calendar " +
                    "time zone concat('Europe/', 'Berlin') with offset concat('00:', '45')";
            execute("create materialized view test1 as (" + folded + ") partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test1", folded, TABLE1, 1, 'd', "Europe/Berlin", "00:45");
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test1", folded, TABLE1, 1, 'd', "Europe/Berlin", "00:45");

            final String nulls = "select ts, avg(v) avg from (select ts, v from " + TABLE1 + " where v > 0) sample by 1d align to calendar " +
                    "time zone null with offset null";
            execute("create materialized view test2 as (" + nulls + ") partition by day");
            final MatViewDefinition definition = getMatViewDefinition("test2");
            assertNotNull(definition);
            assertNull(definition.getTimeZone());
            assertEquals("00:00", definition.getTimeZoneOffset());
        });
    }

    @Test
    public void testCreateMatViewSampleByCteOrderedByKey() throws Exception {
        // The view takes its timestamp from the SAMPLE BY bucket it selects, over a CTE as over the table, in any
        // output order.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stocks_d1_ohlcv (ts TIMESTAMP, ticker SYMBOL, close DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO stocks_d1_ohlcv VALUES
                        ('2024-01-01T10:00:00.000000Z', 'A', 1.0),
                        ('2024-01-01T11:00:00.000000Z', 'B', 5.0),
                        ('2024-01-01T12:00:00.000000Z', 'A', 3.0),
                        ('2024-01-02T09:00:00.000000Z', 'A', 7.0)
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW test_view AS (
                        WITH t1 AS (
                            SELECT ts, ticker, greatest(close, close + 1) AS close
                            FROM stocks_d1_ohlcv
                        )
                        SELECT ts, ticker, avg(close) AS avg
                        FROM t1
                        SAMPLE BY 1d
                        ORDER BY ticker, ts
                    ) PARTITION BY MONTH
                    """);
            drainQueues();
            assertQuery("SELECT * FROM test_view ORDER BY ts, ticker")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tticker\tavg
                            2024-01-01T00:00:00.000000Z\tA\t3.0
                            2024-01-01T00:00:00.000000Z\tB\t6.0
                            2024-01-02T00:00:00.000000Z\tA\t8.0
                            """);
            // B's close of 9.0 reads 10.0, which moves its 2024-01-01 average to 8.0, and C opens 2024-01-03
            execute("""
                    INSERT INTO stocks_d1_ohlcv VALUES
                        ('2024-01-01T13:00:00.000000Z', 'B', 9.0),
                        ('2024-01-03T08:00:00.000000Z', 'C', 2.0)
                    """);
            drainQueues();
            assertQuery("SELECT * FROM test_view ORDER BY ts, ticker")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tticker\tavg
                            2024-01-01T00:00:00.000000Z\tA\t3.0
                            2024-01-01T00:00:00.000000Z\tB\t8.0
                            2024-01-02T00:00:00.000000Z\tA\t8.0
                            2024-01-03T00:00:00.000000Z\tC\t3.0
                            """);
        });
    }

    @Test
    public void testCreateMatViewSampleByFill() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            assertQuery("create materialized view test as (" +
                    "  select ts, avg(v) as avg from " + TABLE1 + " where ts in '2024' sample by 1d fill(null)" +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(110, "FILL on base table is not supported for materialized views: " + TABLE1);
            assertQuery("create materialized view test as (" +
                    "  with b as (" +
                    "    select ts, avg(v) as avg from " + TABLE1 + " sample by 1d fill(null)" +
                    "  )" +
                    "  select a.ts, avg(a.v) as avg" +
                    "  from " + TABLE1 + " a " +
                    "  left outer join b on a.ts = b.ts" +
                    "  sample by 1d" +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(106, "FILL on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewSampleByFromTo() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE2);
            final String from = "select ts, avg(v) as avg from " + TABLE2 + " where ts in '2024' sample by 1d from '2024-03-01'";
            final String to = "select ts, avg(v) as avg from " + TABLE2 + " where ts in '2024' sample by 1d to '2024-06-30'";
            assertQuery("create materialized view test as (" + from + ") partition by day")
                    .noLeakCheck()
                    .fails(108, "FROM-TO on base table is not supported for materialized views: " + TABLE2);
            assertQuery("create materialized view test as (" + to + ") partition by day")
                    .noLeakCheck()
                    .fails(106, "FROM-TO on base table is not supported for materialized views: " + TABLE2);

            assertQuery("create materialized view test as (" +
                    "  with b as (" +
                    "    select ts, avg(v) as avg from " + TABLE2 + " sample by 1d from '2024-03-01' to '2024-06-30'" +
                    "  )" +
                    "  select a.ts, avg(a.v) as avg" +
                    "  from " + TABLE2 + " a " +
                    "  left outer join b on a.ts = b.ts" +
                    "  sample by 1d" +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(106, "FROM-TO on base table is not supported for materialized views: " + TABLE2);
        });
    }

    @Test
    public void testCreateMatViewSampleByNestedFill() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE2);
            final String fill = "with t as ( select ts, avg(v) as avg from " + TABLE2 + " sample by 1d fill(null)) select ts, avg(v) as avg from t sample by 1d";
            assertQuery("create materialized view test as (" + fill + ") partition by day")
                    .noLeakCheck()
                    .fails(101, "FILL on base table is not supported for materialized views: " + TABLE2);
        });
    }

    @Test
    public void testCreateMatViewSampleByNestedFromTo() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE2);
            final String from = "with t as (select ts, avg(v) as avg from " + TABLE2 + " sample by 1d from '2024-03-01') select ts, avg(v) as avg from t sample by 1d";
            final String to = "with t as (select ts, avg(v) as avg from " + TABLE2 + " sample by 1d to '2024-06-30') select ts, avg(v) as avg from t sample by 1d";
            assertQuery("create materialized view test as (" + from + ") partition by day")
                    .noLeakCheck()
                    .fails(100, "FROM-TO on base table is not supported for materialized views: " + TABLE2);
            assertQuery("create materialized view test as (" + to + ") partition by day")
                    .noLeakCheck()
                    .fails(98, "FROM-TO on base table is not supported for materialized views: " + TABLE2);
        });
    }

    @Test
    public void testCreateMatViewSampleByNestedNonConstantAlignment() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String message = "SAMPLE BY in a materialized view requires a constant offset and time zone";
            bindVariableService.clear();
            bindVariableService.setStr(0, "Europe/Berlin");
            assertTimestampFloorRejected(
                    TABLE1,
                    "select ts, sum(s) s from (select ts, sum(v) s from (select * from " + TABLE1 + " where v > 0) "
                            + "sample by 1h align to calendar time zone $1) sample by 1d",
                    "$1",
                    message
            );
            assertTimestampFloorRejected(
                    TABLE1,
                    "select ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1h align to calendar time zone 'Asia/Kolkata') "
                            + "sample by 1d align to calendar time zone $1",
                    "$1",
                    message
            );
            bindVariableService.clear();
            bindVariableService.setStr(0, "00:30");
            assertTimestampFloorRejected(
                    TABLE1,
                    "select ts, sum(s) s from (select ts, sum(v) s from (select * from " + TABLE1 + " where v > 0) "
                            + "sample by 1h align to calendar with offset $1) sample by 1d",
                    "$1",
                    "non-deterministic function cannot be used in materialized view: coalesce"
            );
        });
    }

    @Test
    public void testCreateMatViewSampleByNestedSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String[] queries = {
                    "select ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1h) sample by 1d",
                    "select ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 1d) sample by 1h",
                    "select ts, sum(s) s from (select ts, sum(v) s from (select * from " + TABLE1 + " where v > 0) sample by 1d) sample by 1h"
            };
            for (int i = 0; i < queries.length; i++) {
                execute("create materialized view test" + i + " as (" + queries[i] + ") partition by day");
                assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test" + i, queries[i], TABLE1, 1, 'd', null, null);
            }
            assertTimestampFloorRejected(
                    TABLE1,
                    "select ts, sum(s) s from (select ts, sum(v) s from " + TABLE1 + " sample by 5h) sample by 1d",
                    "5h)",
                    "the materialized view's sampling interval and a nested SAMPLE BY interval must have aligned buckets, one evenly dividing the other"
            );
        });
    }

    @Test
    public void testCreateMatViewSampleByNestedTimeZoneWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String bucket = "select * from (select ts, avg(v) avg from " + TABLE1 + " where ts in '2024' " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin' with offset '00:15')";
            execute("create materialized view test1 as (" + bucket + ") partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test1", bucket, TABLE1, 1, 'h', "Europe/Berlin", "00:15");
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test1", bucket, TABLE1, 1, 'h', "Europe/Berlin", "00:15");

            final String cursor = "select * from (select ts, avg(v) avg from (select ts, v from " + TABLE1 + " where v > 0) " +
                    "sample by 1h align to calendar time zone 'Europe/Berlin' with offset '00:30')";
            execute("create materialized view test2 as (" + cursor + ") partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test2", cursor, TABLE1, 1, 'h', "Europe/Berlin", "00:30");
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test2", cursor, TABLE1, 1, 'h', "Europe/Berlin", "00:30");

            final String period = "select * from (select ts, avg(v) avg from " + TABLE1 + " sample by 1h align to calendar time zone 'Europe/Berlin')";
            execute("create materialized view test3 refresh period(sample by interval) as (" + period + ") partition by day");
            final MatViewDefinition definition = getMatViewDefinition("test3");
            assertNotNull(definition);
            assertEquals("Europe/Berlin", definition.getTimeZone());
            assertEquals("Europe/Berlin", definition.getTimerTimeZone());
            assertEquals(1, definition.getPeriodLength());
            assertEquals('h', definition.getPeriodLengthUnit());
        });
    }

    @Test
    public void testCreateMatViewSampleByOrderedOutput() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String desc = "SELECT ts, k, avg(v) avg_v FROM " + TABLE1 + " SAMPLE BY 30s ORDER BY ts DESC";
            final String aliasDesc = "SELECT ts AS bucket, k, avg(v) avg_v FROM " + TABLE1 + " SAMPLE BY 30s ORDER BY bucket DESC";
            final String byKey = "SELECT ts, k, avg(v) avg_v FROM " + TABLE1 + " SAMPLE BY 30s ORDER BY k";
            final String outerDesc = "SELECT * FROM (SELECT ts, k, avg(v) avg_v FROM " + TABLE1 + " SAMPLE BY 30s) ORDER BY ts DESC";
            execute("CREATE MATERIALIZED VIEW desc_day AS (" + desc + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW desc_default AS (" + desc + ")");
            execute("CREATE MATERIALIZED VIEW alias_desc AS (" + aliasDesc + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW by_key AS (" + byKey + ")");
            execute("CREATE MATERIALIZED VIEW outer_desc AS (" + outerDesc + ") PARTITION BY DAY");

            assertQuery0("ts\tk\tavg_v\n", "desc_day", "ts");
            assertQuery0("ts\tk\tavg_v\n", "desc_default", "ts");
            assertQuery0("bucket\tk\tavg_v\n", "alias_desc", "bucket");
            assertQuery0("ts\tk\tavg_v\n", "by_key", "ts");
            assertQuery0("ts\tk\tavg_v\n", "outer_desc", "ts");
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("desc_default"))) {
                assertEquals(PartitionBy.DAY, metadata.getPartitionBy());
            }
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "desc_day", desc, TABLE1, 30, 's', null, null);
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "desc_default", desc, TABLE1, 30, 's', null, null);
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "alias_desc", aliasDesc, TABLE1, 30, 's', null, null);
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "by_key", byKey, TABLE1, 30, 's', null, null);
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "outer_desc", outerDesc, TABLE1, 30, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewSampleBySubQueryOrderByTimestampDesc() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // The view takes its timestamp from the SAMPLE BY bucket it selects, over a sub-query as over the table.
            final String query = "SELECT ts, k, avg(v) avg_v FROM (SELECT * FROM " + TABLE1 + " WHERE v > 0) SAMPLE BY 30s ORDER BY ts DESC";
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW test_default AS (" + query + ")");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test_default", query, TABLE1, 30, 's', null, null);
            drainQueues();
            final String expected = """
                    ts\tk\tavg_v
                    1970-01-01T00:00:00.000000Z\tk1\t1.0
                    1970-01-01T00:00:00.000000Z\tk2\t2.0
                    1970-01-01T00:00:30.000000Z\tk3\t3.0
                    1970-01-01T00:00:30.000000Z\tk4\t4.0
                    1970-01-01T00:00:30.000000Z\tk5\t5.0
                    1970-01-01T00:01:00.000000Z\tk6\t6.0
                    1970-01-01T00:01:00.000000Z\tk7\t7.0
                    1970-01-01T00:01:00.000000Z\tk8\t8.0
                    """;
            for (String view : new String[]{"test", "test_default"}) {
                assertQuery("SELECT * FROM " + view + " ORDER BY ts, k")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(expected);
            }
            // k1's 10 moves its first bucket's average to 5.5, k3's 0 fails the filter, and k9 opens the 90s bucket
            execute("""
                    INSERT INTO %s VALUES
                        ('1970-01-01T00:00:20.000000Z', 'k1', 'k2_1', 10),
                        ('1970-01-01T00:00:40.000000Z', 'k3', 'k2_3', 0),
                        ('1970-01-01T00:01:30.000000Z', 'k9', 'k2_9', 9)
                    """.formatted(TABLE1));
            drainQueues();
            final String refreshed = """
                    ts\tk\tavg_v
                    1970-01-01T00:00:00.000000Z\tk1\t5.5
                    1970-01-01T00:00:00.000000Z\tk2\t2.0
                    1970-01-01T00:00:30.000000Z\tk3\t3.0
                    1970-01-01T00:00:30.000000Z\tk4\t4.0
                    1970-01-01T00:00:30.000000Z\tk5\t5.0
                    1970-01-01T00:01:00.000000Z\tk6\t6.0
                    1970-01-01T00:01:00.000000Z\tk7\t7.0
                    1970-01-01T00:01:00.000000Z\tk8\t8.0
                    1970-01-01T00:01:30.000000Z\tk9\t9.0
                    """;
            for (String view : new String[]{"test", "test_default"}) {
                assertQuery("SELECT * FROM " + view + " ORDER BY ts, k")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(refreshed);
            }
        });
    }

    @Test
    public void testCreateMatViewSampleByTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String tz = "Europe/Berlin";
            final String query = "select ts, avg(v) as avg from " + TABLE1 + " where ts in '2024' sample by 1d align to calendar time zone '" + tz + "'";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, null);
        });
    }

    @Test
    public void testCreateMatViewSampleByTimeZoneFixedFormat() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String tz = "GMT+02:00";
            final String query = "select ts, avg(v) as avg from " + TABLE1 + " where ts in '2024' sample by 1d align to calendar time zone '" + tz + "'";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, null);
        });
    }

    @Test
    public void testCreateMatViewSampleByTimeZoneWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String tz = "Europe/Berlin";
            final String offset = "00:45";
            final String query = "select ts, avg(v) as avg from " + TABLE1 + " where ts in '2024' sample by 1d align to calendar time zone '" + tz + "' with offset '" + offset + "'";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, offset);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', tz, offset);
        });
    }

    @Test
    public void testCreateMatViewSampleByUnderscoreStride() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, avg(v) avg from " + TABLE1 + " sample by 1_000s";
            execute("create materialized view test as (" + query + ") partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1000, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewSampleByWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String offset = "00:45";
            final String query = "select ts, avg(v) as avg from " + TABLE1 + " where ts in '2024' sample by 1d align to calendar with offset '" + offset + "'";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', null, offset);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', null, offset);
        });
    }

    @Test
    public void testCreateMatViewSetRefreshLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ") PARTITION BY WEEK TTL 3 WEEKS;");
            execute("ALTER MATERIALIZED VIEW test SET REFRESH LIMIT 1m;");
            drainWalQueue();
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null, -1, 0, (char) 0, Numbers.LONG_NULL, null, 0, (char) 0, 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null, -1, 0, (char) 0, Numbers.LONG_NULL, null, 0, (char) 0, 0, (char) 0);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(3 * 7 * 24, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewSubsample() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // The query carries the sampling interval a materialized view requires, so the SUBSAMPLE
            // clause is the only thing the validator can refuse. Value-inspecting methods name the
            // completed projection's alias: the base column is not visible above the aggregation.
            final ObjList<String> methods = new ObjList<>(
                    "uniform(2)",
                    "cadence(2)",
                    "cadence(2, 7)",
                    "lttb(av, 2)",
                    "lttb(av, 2, '2h')",
                    "m4(av, 2)",
                    "minmax(av, 2)",
                    "sdt(av, 0.5)"
            );
            for (int methodIndex = 0; methodIndex < methods.size(); methodIndex++) {
                final String method = methods.getQuick(methodIndex);
                assertQuery("create materialized view test as (select ts, avg(v) av from " + TABLE1 + " sample by 1h subsample " + method + ") partition by day")
                        .noLeakCheck()
                        .fails(80, "SUBSAMPLE on base table is not supported for materialized views: " + TABLE1);
            }
            // SUBSAMPLE one level above the base-table aggregation: sub-query, CTE, and inside the sub-query
            assertQuery("create materialized view test as (select ts, av from (select ts, avg(v) av from " + TABLE1 + " sample by 1h) subsample uniform(2)) partition by day")
                    .noLeakCheck()
                    .fails(101, "SUBSAMPLE on base table is not supported for materialized views: " + TABLE1);
            assertQuery("create materialized view test as (with d as (select ts, avg(v) av from " + TABLE1 + " sample by 1h) select ts, av from d subsample uniform(2)) partition by day")
                    .noLeakCheck()
                    .fails(113, "SUBSAMPLE on base table is not supported for materialized views: " + TABLE1);
            assertQuery("create materialized view test as (select ts, av from (select ts, avg(v) av from " + TABLE1 + " sample by 1h subsample uniform(2))) partition by day")
                    .noLeakCheck()
                    .fails(100, "SUBSAMPLE on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewTimestampOfJoinedBaseTable() throws Exception {
        // A view may read its base table on either side of a join, also as the last of three tables, and the timestamp
        // rule follows the view's timestamp to the base table under its alias. A timestamp of another table of the join
        // is refused.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE plants (ts TIMESTAMP, sym SYMBOL, weight DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE regions (sym SYMBOL, region SYMBOL)");
            execute("INSERT INTO plants VALUES ('2023-01-01T00:00:00.000000Z', 'a', 1.0)");
            execute("INSERT INTO regions VALUES ('a', 'eu')");
            final String head = "CREATE MATERIALIZED VIEW mv2 WITH BASE trades AS (";
            final String otherTimestamp = "SELECT timestamp_floor('1h', p.ts) AS ts, sum(t.price) AS price FROM plants p RIGHT JOIN trades t ON (sym) ORDER BY ts";
            assertQuery(head + otherTimestamp + ") PARTITION BY DAY").noLeakCheck().fails(
                    head.length() + otherTimestamp.indexOf("timestamp_floor"),
                    "aggregating materialized view timestamp must bucket the base table designated timestamp without transformation"
            );
            assertNull(engine.getTableTokenIfExists("mv2"));

            execute("CREATE MATERIALIZED VIEW mv WITH BASE trades AS (SELECT timestamp_floor('1h', t.ts) AS ts, sum(t.price) AS price FROM plants p RIGHT JOIN trades t ON (sym) ORDER BY ts) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW mv3 WITH BASE trades AS (SELECT timestamp_floor('1h', t.ts) AS ts, sum(t.price) AS price "
                    + "FROM plants p JOIN regions r ON (sym) RIGHT JOIN trades t ON (sym) ORDER BY ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES ('2024-01-01T00:10:00.000000Z', 'a', 1.0), ('2024-01-01T00:20:00.000000Z', 'b', 2.0), ('2024-01-01T01:10:00.000000Z', 'a', 4.0)");
            drainQueues();
            // RIGHT JOIN keeps every trade
            final String expected = """
                    ts\tprice
                    2024-01-01T00:00:00.000000Z\t3.0
                    2024-01-01T01:00:00.000000Z\t4.0
                    """;
            assertQuery("mv").timestamp("ts").expectSize().noLeakCheck().returns(expected);
            assertQuery("mv3").timestamp("ts").expectSize().noLeakCheck().returns(expected);

            // the base under a quoted alias, as a subquery, and under its own name
            final String[] accepted = {
                    "SELECT timestamp_floor('1h', \"my t\".ts) AS ts, sum(\"my t\".price) AS price FROM plants p RIGHT JOIN trades \"my t\" ON (sym) ORDER BY ts",
                    "SELECT timestamp_floor('1h', t.ts) AS ts, sum(t.price) AS price FROM (SELECT * FROM plants) p RIGHT JOIN (SELECT * FROM trades WHERE price > 0) t ON (sym) ORDER BY ts",
                    "SELECT trades.ts, trades.sym, sum(plants.weight) AS weight FROM trades JOIN plants ON (sym) SAMPLE BY 1h"
            };
            for (String query : accepted) {
                execute(head + query + ") PARTITION BY DAY");
                execute("DROP MATERIALIZED VIEW mv2");
            }
        });
    }

    @Test
    public void testCreateMatViewTsAlias() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, ts as ts1, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewTsCast() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, last(ts) as last_ts, cast(ts as long) as tm, concat(k, '10') as k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by week");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewTtlNoPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 1h";
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ") TTL 1 MONTH;");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'h', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'h', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));
                assertEquals(-1, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewWindowFunctionInSampleBySubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // SAMPLE BY over a subquery that computes a window function on the base table.
            // Incremental refresh runs the subquery over the refreshed time range only, so the
            // window would see a subset of the rows. The error points at the window function
            // inside the subquery, so each case names the window function's text and the expected
            // position is where that text starts.
            final String[][] cases = {
                    // Window function nested in an expression.
                    {
                            """
                            CREATE MATERIALIZED VIEW test AS (
                                SELECT ts, sum(rn) AS rn_sum
                                FROM (SELECT ts, row_number() OVER (ORDER BY ts) + 1 AS rn FROM table1)
                                SAMPLE BY 1h
                            ) PARTITION BY DAY
                            """,
                            "row_number() OVER"
                    },
                    // Bare window function.
                    {
                            """
                            CREATE MATERIALIZED VIEW test AS (
                                SELECT ts, sum(rn) AS rn_sum
                                FROM (SELECT ts, row_number() OVER (ORDER BY ts) AS rn FROM table1)
                                SAMPLE BY 1h
                            ) PARTITION BY DAY
                            """,
                            "row_number() OVER"
                    },
                    // Window function with PARTITION BY.
                    {
                            """
                            CREATE MATERIALIZED VIEW test AS (
                                SELECT ts, k, max(v_max) AS v_max
                                FROM (SELECT ts, k, max(v) OVER (PARTITION BY k ORDER BY ts) AS v_max FROM table1)
                                SAMPLE BY 1h
                            ) PARTITION BY DAY
                            """,
                            "max(v) OVER"
                    }
            };
            for (String[] c : cases) {
                final String sql = c[0];
                final int windowFunctionPosition = sql.indexOf(c[1]);
                Assert.assertTrue(c[1], windowFunctionPosition > 0 && windowFunctionPosition == sql.lastIndexOf(c[1]));
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(windowFunctionPosition, "window function on base table is not supported for materialized views: " + TABLE1);
                assertNull(getMatViewDefinition("test"));
            }
        });
    }

    @Test
    public void testCreateMatViewWindowFunctionNestedInExpression() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            // Window function whose AST root is an arithmetic operator ('+'), so the top-level
            // QueryColumn is a plain column, not a WindowExpression. The error points at the
            // nested window function, not the operator.
            assertQuery("create materialized view test as (" +
                    "select ts, row_number() over (order by ts) + 1 as rn from " + TABLE1 +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(45, "window function on base table is not supported for materialized views: " + TABLE1);
            // Window function nested under a cast.
            assertQuery("create materialized view test as (" +
                    "select ts, (row_number() over (order by ts))::long as rn from " + TABLE1 +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(46, "window function on base table is not supported for materialized views: " + TABLE1);
            // Window function as a single-argument function operand (stored in rhs).
            assertQuery("create materialized view test as (" +
                    "select ts, abs(row_number() over (order by ts)) as rn from " + TABLE1 +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(49, "window function on base table is not supported for materialized views: " + TABLE1);
            // Window function inside a CASE expression (stored in the args list).
            assertQuery("create materialized view test as (" +
                    "select ts, case when v > 0 then row_number() over (order by ts) else 0 end as rn from " + TABLE1 +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(66, "window function on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, max(v) over (order by ts) as v_max from " + TABLE1 + " sample by 30s";
            assertQuery("create materialized view test as (" + query + ") partition by week")
                    .noLeakCheck()
                    .fails(45, "window function on base table is not supported for materialized views: " + TABLE1);
            assertQuery("create materialized view test as (" +
                    "  with b as (" +
                    "    select ts, avg(v) over (order by ts) as v_max from " + TABLE1 + " sample by 30s" +
                    "  )" +
                    "  select a.ts, avg(a.v) as avg" +
                    "  from " + TABLE1 + " a " +
                    "  left outer join b on a.ts = b.ts" +
                    "  sample by 1d" +
                    ") partition by day")
                    .noLeakCheck()
                    .fails(62, "window function on base table is not supported for materialized views: " + TABLE1);
        });
    }

    @Test
    public void testCreateMatViewWithBase() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            final String query = "select t1.ts, avg(t1.v) as avg from " + TABLE1 + " as t1 join " + TABLE2 + " as t2 on v sample by 60s";
            execute("create materialized view test with base " + TABLE1 + " as (" + query + ") partition by day");

            assertQuery0("ts\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 60, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 60, 's', null, null);
        });
    }

    @Test
    public void testCreateMatViewWithExistingTableName() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            assertQuery("create materialized view " + TABLE2 + " as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(25, "table or view with the requested name already exists");

            assertQuery("create materialized view if not exists " + TABLE2 + " as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(39, "table or view with the requested name already exists");

            final String query = "select ts, avg(v) as avg from " + TABLE2 + " sample by 4h";
            execute("create materialized view test as (" + query + ") partition by day");

            // without IF NOT EXISTS
            // assertMatViewDefinition() fails with "definition is null" when this assertException is called!
            assertQuery("create materialized view test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day")
                    .noLeakCheck()
                    .fails(25, "view already exists");

            // with IF NOT EXISTS
            execute("create materialized view if not exists test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE2, 4, 'h', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE2, 4, 'h', null, null);

            assertQuery("create table test(ts timestamp, col varchar) timestamp(ts) partition by day wal")
                    .noLeakCheck()
                    .fails(13, "materialized view with the requested name already exists");
        });
    }

    @Test
    public void testCreateMatViewWithExistingTableNameTakenAfterItsCheck() throws Exception {
        // IF NOT EXISTS found the name free, and another session took it before the view was made: a materialized
        // view satisfies IF NOT EXISTS, while a table fails the CREATE, and either stays as it is
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String create = "create materialized view if not exists test as (select ts, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by day";
            try (SqlExecutionContext staleContext = newContextMissing("test")) {
                execute("create table test (ts timestamp, x int) timestamp(ts) partition by day wal");
                final TableToken tableToken = engine.verifyTableName("test");
                try {
                    execute(create, staleContext);
                    Assert.fail("expected to fail: " + create);
                } catch (SqlException e) {
                    Assert.assertEquals(39, e.getPosition());
                    TestUtils.assertEquals("table or view with the requested name already exists", e.getFlyweightMessage());
                }
                Assert.assertEquals(tableToken, engine.verifyTableName("test"));
                Assert.assertNull(engine.getDependentViewGraph().getViewDefinition(tableToken));
                execute("drop table test");

                final String query = "select ts, avg(v) as avg from " + TABLE1 + " sample by 4h";
                execute("create materialized view test as (" + query + ") partition by day");
                execute(create, staleContext);
                assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 4, 'h', null, null);
                assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 4, 'h', null, null);
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + "), index (k) partition by day");

            assertQuery0("ts\tk\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
                assertFalse(metadata.isDedupKey(2));

                assertFalse(metadata.isColumnIndexed(0));
                assertTrue(metadata.isColumnIndexed(1));
                assertFalse(metadata.isColumnIndexed(2));

                assertEquals(0, metadata.getTtlHoursOrMonths());
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndexInheritedAliasCollisionDoesNotLoseIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE src (
                        k SYMBOL CAPACITY 2048 INDEX TYPE POSTING INCLUDE (payload),
                        s LONG,
                        payload VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT s AS k, k AS k2, payload AS p, ts FROM src)");
            execute("""
                    INSERT INTO src VALUES
                        ('A', 10, 'first', '2026-01-01T00:00:00.000000Z'),
                        (null, 20, 'null-key', '2026-01-02T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();

            // Exercise an out-of-order incremental refresh, then verify the same index after a full rebuild.
            execute("INSERT INTO src VALUES ('B', 30, 'backfill', '2026-01-01T12:00:00.000000Z')");
            drainWalAndMatViewQueues();

            for (int pass = 0; pass < 2; pass++) {
                try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                    final int k2 = metadata.getColumnIndex("k2");
                    assertTrue(metadata.isColumnIndexed(k2));
                    assertEquals(IndexType.POSTING, metadata.getIndexType(k2));
                    final IntList coveringColumnIndices = metadata.getColumnMetadata(k2).getCoveringColumnIndices();
                    assertNotNull(coveringColumnIndices);
                    assertEquals(2, coveringColumnIndices.size());
                    assertEquals(metadata.getColumnIndex("p"), coveringColumnIndices.getQuick(0));
                    assertEquals(metadata.getColumnIndex("ts"), coveringColumnIndices.getQuick(1));
                }
                assertQuery("SELECT k2, p, ts FROM mv WHERE k2 = 'B'")
                        .withPlanContaining("CoveringIndex on: k2")
                        .timestamp("ts")
                        .expectSize()
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("""
                                k2\tp\tts
                                B\tbackfill\t2026-01-01T12:00:00.000000Z
                                """);
                // A null key can have no posting over a partition with a column top, so the factory
                // carries the plain index scan as a backup and picks between the two per open.
                assertQuery("SELECT k2, p, ts FROM mv WHERE k2 = null")
                        .withPlanContaining("CoveringIndex backup: true on: k2")
                        .timestamp("ts")
                        .expectSize()
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("""
                                k2\tp\tts
                                \tnull-key\t2026-01-02T00:00:00.000000Z
                                """);
                assertQuery("SELECT k, k2, p, ts FROM mv ORDER BY ts")
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns("""
                                k\tk2\tp\tts
                                10\tA\tfirst\t2026-01-01T00:00:00.000000Z
                                30\tB\tbackfill\t2026-01-01T12:00:00.000000Z
                                20\t\tnull-key\t2026-01-02T00:00:00.000000Z
                                """);
                if (pass == 0) {
                    execute("REFRESH MATERIALIZED VIEW mv FULL");
                    drainWalAndMatViewQueues();
                }
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndexInheritedAliasSwapCollision() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE src (
                        k SYMBOL CAPACITY 2048 INDEX CAPACITY 512,
                        s LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT k AS s, s AS k, ts FROM src)");
            execute("""
                    INSERT INTO src VALUES
                        ('A', 10, '2026-01-01T00:00:00.000000Z'),
                        (null, 20, '2026-01-02T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();

            // Exercise incremental index maintenance, then verify the same index after a full rebuild.
            execute("INSERT INTO src VALUES ('B', 30, '2026-01-03T00:00:00.000000Z')");
            drainWalAndMatViewQueues();

            for (int pass = 0; pass < 2; pass++) {
                try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                    final int s = metadata.getColumnIndex("s");
                    assertTrue(metadata.isColumnIndexed(s));
                    assertEquals(IndexType.BITMAP, metadata.getIndexType(s));
                    assertEquals(512, metadata.getIndexValueBlockCapacity(s));
                    assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("k")));
                }
                assertQuery("SELECT s, k, ts FROM mv WHERE s = 'B'")
                        .withPlanContaining("Index forward scan on: s")
                        .timestamp("ts")
                        .noLeakCheck()
                        .returns("""
                                s\tk\tts
                                B\t30\t2026-01-03T00:00:00.000000Z
                                """);
                assertQuery("SELECT s, k, ts FROM mv WHERE s = null")
                        .withPlanContaining("Index forward scan on: s")
                        .timestamp("ts")
                        .noLeakCheck()
                        .returns("""
                                s\tk\tts
                                \t20\t2026-01-02T00:00:00.000000Z
                                """);
                assertQuery("SELECT s, k, ts FROM mv ORDER BY ts")
                        .timestamp("ts")
                        .expectSize()
                        .noLeakCheck()
                        .returns("""
                                s\tk\tts
                                A\t10\t2026-01-01T00:00:00.000000Z
                                \t20\t2026-01-02T00:00:00.000000Z
                                B\t30\t2026-01-03T00:00:00.000000Z
                                """);
                if (pass == 0) {
                    execute("REFRESH MATERIALIZED VIEW mv FULL");
                    drainWalAndMatViewQueues();
                }
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndexInheritedNestedAndQualifiedAliases() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE src (k SYMBOL INDEX CAPACITY 512, s LONG, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW nested_swap AS (
                        SELECT s AS sym, k AS num, ts
                        FROM (SELECT k AS s, s AS k, ts FROM src)
                    )
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW qualified AS (
                        SELECT b.k AS "in", b.s, b.ts FROM src b
                    )
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW top_shadow AS (
                        SELECT s::SYMBOL AS k, ts FROM src
                    )
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW nested_shadow AS (
                        SELECT k, ts FROM (SELECT s::SYMBOL AS k, ts FROM src)
                    )
                    """);
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("nested_swap"))) {
                assertTrue(metadata.isColumnIndexed(metadata.getColumnIndex("sym")));
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("num")));
            }
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("qualified"))) {
                assertTrue(metadata.isColumnIndexed(metadata.getColumnIndex("in")));
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("s")));
            }
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("top_shadow"))) {
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("k")));
            }
            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("nested_shadow"))) {
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("k")));
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndexInheritedOncePerBaseColumn() throws Exception {
        // A passthrough view inherits an indexed base SYMBOL column's index. When the view projects that
        // base column more than once, the index goes to the first projection and the copies stay plain.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE src (k SYMBOL INDEX CAPACITY 512, v DOUBLE, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT k, k AS k2, v, ts FROM src)");
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                final int k = metadata.getColumnIndex("k");
                assertTrue(metadata.isColumnIndexed(k));
                assertEquals(512, metadata.getIndexValueBlockCapacity(k));
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("k2")));
            }
        });
    }

    @Test
    public void testCreateMatViewWithIndexInheritedPreservesFirstDuplicateExplicitIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE src (k SYMBOL INDEX CAPACITY 512, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    CREATE MATERIALIZED VIEW mv AS (SELECT k AS k1, k AS k2, ts FROM src),
                    INDEX (k1 CAPACITY 2048)
                    """);
            drainWalAndMatViewQueues();

            try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName("mv"))) {
                final int k1 = metadata.getColumnIndex("k1");
                assertTrue(metadata.isColumnIndexed(k1));
                assertEquals(2048, metadata.getIndexValueBlockCapacity(k1));
                assertFalse(metadata.isColumnIndexed(metadata.getColumnIndex("k2")));
            }
        });
    }

    @Test
    public void testCreateMatViewWithInvalidVolume() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            try {
                execute(
                        "CREATE MATERIALIZED VIEW testView AS (SELECT ts, avg(v) AS avg FROM " + TABLE1 +
                                " SAMPLE BY 30s) PARTITION BY DAY IN VOLUME aaa"
                );
                fail("CREATE statement should have failed");
            } catch (SqlException e) {
                if (Os.isWindows()) {
                    TestUtils.assertContains("'in volume' is not supported on Windows", e.getFlyweightMessage());
                    Assert.assertEquals(103, e.getPosition());
                } else {
                    TestUtils.assertContains("volume alias is not allowed [alias=aaa]", e.getFlyweightMessage());
                    Assert.assertEquals(117, e.getPosition());
                }
            }
        });
    }

    @Test
    public void testCreateMatViewUnevenNanosecondStride() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2, true, "timestamp_ns");
            final String message = "SAMPLE BY does not support this stride on a microsecond timestamp, use a whole number of microseconds";
            for (String stride : new String[]{"3n", "999n", "1500n", "2001n"}) {
                final String sampleBy = "create materialized view test as (select ts, avg(v) avg_v from " + TABLE1 + " sample by " + stride + ") partition by day";
                assertQuery(sampleBy).noLeakCheck().fails(sampleBy.indexOf(stride), message);
                final String floor = "create materialized view test as (select timestamp_floor('" + stride + "', ts) ts, avg(v) avg_v from " + TABLE1 + ") partition by day";
                assertQuery(floor).noLeakCheck().fails(floor.indexOf("'" + stride), message);
            }
            assertNull(getMatViewDefinition("test"));
            final String[][] accepted = {{TABLE1, "500n"}, {TABLE1, "2000n"}, {TABLE2, "1500n"}};
            for (String[] view : accepted) {
                final String query = "select ts, count() c, sum(v) s from " + view[0] + " sample by " + view[1];
                execute("create materialized view test as (" + query + ") partition by day");
                drainQueues();
                assertSqlCursors(query, "test");
                execute("drop materialized view test");
            }
        });
    }

    @Test
    public void testCreateMatViewWithNonBaseTableKeys() throws Exception {
        testCreateMatViewWithNonBaseTableKeys("timestamp");
    }

    @Test
    public void testCreateMatViewWithNonBaseTableKeysWithNanos() throws Exception {
        testCreateMatViewWithNonBaseTableKeys("timestamp_ns");
    }

    @Test
    public void testCreateMatViewWithNonDedupBaseKeys() throws Exception {
        testCreateMatViewWithNonDedupBaseKeys("timestamp");
    }

    @Test
    public void testCreateMatViewWithNonDedupBaseKeysWithNanos() throws Exception {
        testCreateMatViewWithNonDedupBaseKeys("timestamp_ns");
    }

    @Test
    public void testCreateMatViewWithOperator() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery0("ts\tdoubleV\tavg\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 30, 's', null, null);
        });
    }

    @Test
    public void testCreatePeriodMatView1() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            currentMicros = parseFloorPartialTimestamp("2002-01-01T23:01:00.000000Z");
            final long expectedStart = parseFloorPartialTimestamp("2002-01-02T00:00:00.000000Z");
            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute(
                    "CREATE MATERIALIZED VIEW test REFRESH EVERY 6h PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin' DELAY 3h) AS (" +
                            query +
                            ") PARTITION BY MONTH;"
            );
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 6, 'h', expectedStart, "Europe/Berlin", 1, 'd', 3, 'h');
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 6, 'h', expectedStart, "Europe/Berlin", 1, 'd', 3, 'h');

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
            }
        });
    }

    @Test
    public void testCreatePeriodMatView2() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            currentMicros = parseFloorPartialTimestamp("2002-01-01T12:00:00.000000Z");
            final long expectedStart = parseFloorPartialTimestamp("2002-01-01T12:00:00.000000Z");
            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 60s";
            execute(
                    "CREATE MATERIALIZED VIEW test REFRESH MANUAL PERIOD (LENGTH 12h) AS (" +
                            query +
                            ") PARTITION BY MONTH;"
            );
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_MANUAL, "test", query, TABLE1, 60, 's', null, null, 0, 0, (char) 0, expectedStart, null, 12, 'h', 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_MANUAL, "test", query, TABLE1, 60, 's', null, null, 0, 0, (char) 0, expectedStart, null, 12, 'h', 0, (char) 0);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
            }
        });
    }

    @Test
    public void testCreatePeriodMatView3() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            currentMicros = parseFloorPartialTimestamp("2002-01-01T12:00:00.000000Z");
            // +2h due to the time zone
            final long expectedStart = parseFloorPartialTimestamp("2002-01-01T14:00:00.000000Z");
            final String query = "select ts, max(v) as v_max from " + TABLE1 + " sample by 10s align to calendar time zone 'Europe/Sofia'";
            execute(
                    "CREATE MATERIALIZED VIEW test REFRESH PERIOD (SAMPLE BY INTERVAL) AS (" +
                            query +
                            ") PARTITION BY MONTH;"
            );
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 10, 's', "Europe/Sofia", null, 0, 0, (char) 0, expectedStart, "Europe/Sofia", 10, 's', 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 10, 's', "Europe/Sofia", null, 0, 0, (char) 0, expectedStart, "Europe/Sofia", 10, 's', 0, (char) 0);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
            }
        });
    }

    @Test
    public void testCreatePeriodMatViewModelToSink() throws Exception {
        final String query = "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "create materialized view test1 refresh immediate period (length 12h time zone 'Europe/Sofia' delay 1h) as " + query,
                        "create materialized view test1 with base " + TABLE1 + " refresh immediate period (length 12h time zone 'Europe/Sofia' delay 1h) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "create materialized view test2 refresh manual period (length 10h time zone 'Europe/Sofia' delay 2h) as " + query,
                        "create materialized view test2 with base " + TABLE1 + " refresh manual period (length 10h time zone 'Europe/Sofia' delay 2h) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "create materialized view test3 refresh every 2d period (length 8h time zone 'Europe/Sofia' delay 3h) as " + query,
                        "create materialized view test3 with base " + TABLE1 + " refresh every 2d period (length 8h time zone 'Europe/Sofia' delay 3h) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "CREATE MATERIALIZED VIEW 'test4' REFRESH MANUAL PERIOD (LENGTH 60m) AS (" + query + ")",
                        "create materialized view test4 with base " + TABLE1 + " refresh manual period (length 60m) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "CREATE MATERIALIZED VIEW 'test4' REFRESH MANUAL DEFERRED PERIOD (LENGTH 60m) AS (" + query + ")",
                        "create materialized view test4 with base " + TABLE1 + " refresh manual deferred period (length 60m) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "CREATE MATERIALIZED VIEW 'test5' REFRESH PERIOD (SAMPLE BY INTERVAL) as (" + query + ")",
                        "create materialized view test5 with base " + TABLE1 + " refresh immediate period (sample by interval) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00'))"
                ),
                new DdlSerializationTest(
                        "CREATE MATERIALIZED VIEW 'test5' REFRESH PERIOD (SAMPLE BY INTERVAL) as (" + query + " ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin')",
                        "create materialized view test5 with base " + TABLE1 + " refresh immediate period (sample by interval) " +
                                "as (select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar time zone 'Europe/Berlin' with offset '00:00'))"
                ),
        };
        testModelToSink(tests);
    }

    @Test
    public void testCreateRefreshConcurrent() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table base_price (" +
                            "  sym varchar, price double, ts timestamp" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final int iterations = 10;
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final AtomicInteger errorCounter = new AtomicInteger();
            final AtomicInteger createCounter = new AtomicInteger();

            final Thread creator = new Thread(() -> {
                try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                    barrier.await();
                    for (int i = 0; i < iterations; i++) {
                        // Use test alloc() function to make sure that we always free the factory.
                        execute(
                                "create materialized view if not exists price_1h as (" +
                                        "  select sym, alloc(42) as alloc, last(price) as price, ts from base_price sample by 1h" +
                                        ") partition by DAY",
                                executionContext
                        );
                        execute("insert into base_price values('gbpusd', 1.320, now())", executionContext);
                        drainWalQueue();
                        execute("drop materialized view if exists price_1h", executionContext);
                        drainWalQueue();
                        createCounter.incrementAndGet();
                    }
                } catch (Exception e) {
                    e.printStackTrace(System.out);
                    errorCounter.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });
            creator.start();

            final Thread refresher = new Thread(() -> {
                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob()) {
                    try {
                        barrier.await();
                        while (createCounter.get() < iterations && errorCounter.get() == 0) {
                            if (!refreshJob.run()) {
                                Os.sleep(1);
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace(System.out);
                        errorCounter.incrementAndGet();
                    } finally {
                        Path.clearThreadLocals();
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    }
                }
            });
            refresher.start();

            creator.join();
            refresher.join();

            Assert.assertEquals(0, errorCounter.get());
        });
    }

    @Test
    public void testCreateTimerMatView1() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String start = "2002-01-01T00:00:00.000000Z";
            final long startEpoch = parseFloorPartialTimestamp(start);
            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            execute(
                    "CREATE MATERIALIZED VIEW test REFRESH EVERY 5m START '" + start + "' TIME ZONE 'Europe/Berlin' AS (" +
                            query +
                            ") PARTITION BY YEAR;"
            );
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 5, 'm', startEpoch, "Europe/Berlin", 0, (char) 0, 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 5, 'm', startEpoch, "Europe/Berlin", 0, (char) 0, 0, (char) 0);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
            }
        });
    }

    @Test
    public void testCreateTimerMatView2() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String start = "2002-01-01T00:00:00.000000Z";
            final long startEpoch = parseFloorPartialTimestamp(start);
            final String query = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 30s";
            currentMicros = startEpoch;
            execute(
                    "CREATE MATERIALIZED VIEW test REFRESH EVERY 5m AS (" +
                            query +
                            ") PARTITION BY YEAR;"
            );
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 5, 'm', startEpoch, null, 0, (char) 0, 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 5, 'm', startEpoch, null, 0, (char) 0, 0, (char) 0);

            try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists("test"))) {
                assertEquals(0, metadata.getTimestampIndex());
                assertFalse(metadata.isDedupKey(0));
                assertFalse(metadata.isDedupKey(1));
            }

            final String start2 = "2001-02-03T00:00:00.000000Z";
            final long startEpoch2 = parseFloorPartialTimestamp(start2);
            currentMicros = startEpoch2;
            execute("ALTER MATERIALIZED VIEW test SET REFRESH EVERY 15d;");
            drainWalQueue();

            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 15, 'd', startEpoch2, null, 0, (char) 0, 0, (char) 0);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_TIMER, "test", query, TABLE1, 30, 's', null, null, 0, 15, 'd', startEpoch2, null, 0, (char) 0, 0, (char) 0);
        });
    }

    @Test
    public void testCreateTimerMatViewModelToSink() throws Exception {
        final String query = "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "create materialized view test refresh every 42m start '2021-01-01T01:01:00.000000Z' time zone 'Europe/Berlin' as " + query,
                        "create materialized view test with base " + TABLE1 + " refresh " +
                                "every 42m start '2021-01-01T01:01:00.000000Z' time zone 'Europe/Berlin' as (" +
                                "select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00')" +
                                ")"
                ),
                new DdlSerializationTest(
                        "create materialized view test refresh every 42m deferred start '2021-01-01T01:01:00.000000Z' time zone 'Europe/Berlin' as " + query,
                        "create materialized view test with base " + TABLE1 + " refresh " +
                                "every 42m deferred start '2021-01-01T01:01:00.000000Z' time zone 'Europe/Berlin' as (" +
                                "select-choose ts, k, avg(v) avg from (table1 sample by 30s align to calendar with offset '00:00')" +
                                ")"
                ),
        };
        testModelToSink(tests);
    }

    @Test
    public void testEmptyBaseTableSqlInDefinitionBlock() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    AppendableBlock block = writer.append();
                    block.putInt(matViewDefinition.getRefreshType());
                    block.putStr(null);
                    block.putLong(matViewDefinition.getSamplingInterval());
                    block.putChar(matViewDefinition.getSamplingIntervalUnit());
                    block.putStr(matViewDefinition.getTimeZone());
                    block.putStr(matViewDefinition.getTimeZoneOffset());
                    block.putStr(matViewDefinition.getMatViewSql());
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                // Reader should fail to load unknown definition file.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    path.of(configuration.getDbRoot());
                    final int rootLen = path.size();
                    MatViewDefinition actualDefinition = new MatViewDefinition();
                    MatViewDefinition.readFrom(
                            engine,
                            actualDefinition,
                            reader,
                            path,
                            rootLen,
                            matViewToken
                    );
                    Assert.fail("exception expected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "base table name for materialized view is empty");
                }

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    AppendableBlock block = writer.append();
                    block.putInt(matViewDefinition.getRefreshType());
                    block.putStr(matViewDefinition.getBaseTableName());
                    block.putLong(matViewDefinition.getSamplingInterval());
                    block.putChar(matViewDefinition.getSamplingIntervalUnit());
                    block.putStr(matViewDefinition.getTimeZone());
                    block.putStr(matViewDefinition.getTimeZoneOffset());
                    block.putStr(null);
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                // Reader should fail to load unknown definition file.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    path.of(configuration.getDbRoot());
                    final int rootLen = path.size();
                    MatViewDefinition actualDefinition = new MatViewDefinition();
                    MatViewDefinition.readFrom(
                            engine,
                            actualDefinition,
                            reader,
                            path,
                            rootLen,
                            matViewToken
                    );
                    Assert.fail("exception expected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "materialized view SQL is empty");
                }
            }
        });
    }

    @Test
    public void testIgnoreUnknownDefinitionBlock() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    // Add unknown block.
                    AppendableBlock block = writer.append();
                    block.putStr("foobar");
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE + 42);
                    // Then write mat view definition.
                    block = writer.append();
                    MatViewDefinition.append(matViewDefinition, block);
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                // Reader should ignore unknown block.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    path.of(configuration.getDbRoot());
                    final int rootLen = path.size();
                    MatViewDefinition actualDefinition = new MatViewDefinition();
                    MatViewDefinition.readFrom(
                            engine,
                            actualDefinition,
                            reader,
                            path,
                            rootLen,
                            matViewToken
                    );

                    assertEquals(matViewDefinition.getMatViewSql(), actualDefinition.getMatViewSql());
                    assertEquals(matViewDefinition.getBaseTableName(), actualDefinition.getBaseTableName());
                    assertEquals(matViewDefinition.getSamplingInterval(), actualDefinition.getSamplingInterval());
                    assertEquals(matViewDefinition.getSamplingIntervalUnit(), actualDefinition.getSamplingIntervalUnit());
                    assertEquals(matViewDefinition.getTimeZone(), actualDefinition.getTimeZone());
                    assertEquals(matViewDefinition.getTimeZoneOffset(), actualDefinition.getTimeZoneOffset());
                }
            }
        });
    }

    @Test
    public void testIgnoreUnknownStateBlock() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);
                final MatViewState matViewState = engine.getMatViewStateStore().getViewState(matViewToken);
                assertNotNull(matViewState);

                final String invalidationReason = "test invalidation reason";

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    // Add unknown block.
                    AppendableBlock block = writer.append();
                    block.putStr("foobar");
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE - 1);
                    // Then write mat view state.
                    block = writer.append();
                    MatViewState.appendState(
                            matViewState.getLastRefreshBaseTxn(),
                            matViewState.isInvalid(),
                            invalidationReason,
                            block
                    );
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE);
                    block = writer.append();
                    MatViewState.appendTs(matViewState.getLastRefreshFinishTimestampUs(), block);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_TS_MSG_TYPE);
                    writer.commit();
                }

                // Reader should ignore unknown block.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    MatViewStateReader actualState = new MatViewStateReader().of(reader, matViewToken);

                    assertEquals(matViewState.isInvalid(), actualState.isInvalid());
                    assertEquals(matViewState.getLastRefreshBaseTxn(), actualState.getLastRefreshBaseTxn());
                    assertEquals(matViewState.getLastRefreshFinishTimestampUs(), actualState.getLastRefreshTimestampUs());
                    TestUtils.assertEquals(invalidationReason, actualState.getInvalidationReason());
                }
            }
        });
    }

    @Test
    public void testMatViewDefinitionInvalidTz() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by day");
            final TableToken matViewToken = engine.getTableTokenIfExists("test");
            MatViewDefinition def = new MatViewDefinition();
            try {
                def.init(
                        MatViewDefinition.REFRESH_TYPE_IMMEDIATE,
                        false,
                        ColumnType.TIMESTAMP_MICRO,
                        matViewToken,
                        query,
                        TABLE1,
                        30,
                        'K',
                        "Europe/Berlin",
                        "00:00",
                        0,
                        0,
                        (char) 0,
                        Numbers.LONG_NULL,
                        null,
                        0,
                        (char) 0,
                        0,
                        (char) 0,
                        false
                );
                Assert.fail("exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid sampling interval and/or unit: 30, K");
            }

            try {
                def.init(
                        MatViewDefinition.REFRESH_TYPE_IMMEDIATE,
                        false,
                        ColumnType.TIMESTAMP_MICRO,
                        matViewToken,
                        query,
                        TABLE1,
                        30,
                        's',
                        "Oceania",
                        "00:00",
                        0,
                        0,
                        (char) 0,
                        Numbers.LONG_NULL,
                        "Europe/Berlin",
                        0,
                        (char) 0,
                        0,
                        (char) 0,
                        false
                );
                Assert.fail("exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid timezone: Oceania");
            }

            try {
                def.init(
                        MatViewDefinition.REFRESH_TYPE_IMMEDIATE,
                        false,
                        ColumnType.TIMESTAMP_MICRO,
                        matViewToken,
                        query,
                        TABLE1,
                        30,
                        's',
                        "Europe/Berlin",
                        "T00:00",
                        0,
                        0,
                        (char) 0,
                        Numbers.LONG_NULL,
                        null,
                        0,
                        (char) 0,
                        0,
                        (char) 0,
                        false
                );
                Assert.fail("exception expected");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "invalid offset: T00:00");
            }
        });
    }

    @Test
    public void testMatViewStateFileBackwardsCompatibility() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");
                drainQueues();

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);
                final MatViewState matViewState = engine.getMatViewStateStore().getViewState(matViewToken);
                assertNotNull(matViewState);

                final String invalidationReason = "test invalidation reason";

                // add V1 block, no last refresh timestamp / period hi
                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    final AppendableBlock block = writer.append();
                    block.putBool(matViewState.isInvalid());
                    block.putLong(matViewState.getLastRefreshBaseTxn());
                    block.putStr(invalidationReason);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                // expect V1 state format, no last refresh timestamp / period hi
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    MatViewStateReader actualState = new MatViewStateReader().of(reader, matViewToken);

                    assertEquals(matViewState.isInvalid(), actualState.isInvalid());
                    assertEquals(matViewState.getLastRefreshBaseTxn(), actualState.getLastRefreshBaseTxn());
                    assertEquals(Numbers.LONG_NULL, actualState.getLastRefreshTimestampUs());
                    TestUtils.assertEquals(invalidationReason, actualState.getInvalidationReason());
                    assertEquals(Numbers.LONG_NULL, actualState.getLastPeriodHi());

                    // add V1-V3 blocks
                    try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                        writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                        MatViewState.append(actualState, writer);
                    }
                }

                // expect V3 state format
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    MatViewStateReader actualState = new MatViewStateReader().of(reader, matViewToken);

                    assertEquals(matViewState.isInvalid(), actualState.isInvalid());
                    assertEquals(matViewState.getLastRefreshBaseTxn(), actualState.getLastRefreshBaseTxn());
                    assertEquals(Numbers.LONG_NULL, actualState.getLastRefreshTimestampUs());
                    TestUtils.assertEquals(invalidationReason, actualState.getInvalidationReason());
                    assertEquals(Numbers.LONG_NULL, actualState.getLastPeriodHi());
                }

                // add V1 block, then V2 block
                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    AppendableBlock block = writer.append();
                    block.putBool(matViewState.isInvalid());
                    block.putLong(matViewState.getLastRefreshBaseTxn());
                    block.putStr(invalidationReason);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE);

                    block = writer.append();
                    MatViewState.appendTs(matViewState.getLastRefreshFinishTimestampUs(), block);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_TS_MSG_TYPE);

                    block = writer.append();
                    MatViewState.appendPeriodHi(matViewState.getLastPeriodHi(), block);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_PERIOD_MSG_TYPE);
                    writer.commit();
                }

                // expect V3 state format
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    MatViewStateReader actualState = new MatViewStateReader().of(reader, matViewToken);

                    assertEquals(matViewState.isInvalid(), actualState.isInvalid());
                    assertEquals(matViewState.getLastRefreshBaseTxn(), actualState.getLastRefreshBaseTxn());
                    assertEquals(matViewState.getLastRefreshFinishTimestampUs(), actualState.getLastRefreshTimestampUs());
                    TestUtils.assertEquals(invalidationReason, actualState.getInvalidationReason());
                    assertEquals(matViewState.getLastPeriodHi(), actualState.getLastPeriodHi());
                }
            }
        });
    }

    @Test
    public void testReadDefinitionThrowsOnUnknownRefreshType() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    MatViewDefinition unknownDefinition = new MatViewDefinition();
                    unknownDefinition.init(
                            MatViewDefinition.REFRESH_TYPE_IMMEDIATE + 42,
                            false,
                            ColumnType.TIMESTAMP_MICRO,
                            matViewToken,
                            matViewDefinition.getMatViewSql(),
                            TABLE1,
                            matViewDefinition.getSamplingInterval(),
                            matViewDefinition.getSamplingIntervalUnit(),
                            matViewDefinition.getTimeZone(),
                            matViewDefinition.getTimeZoneOffset(),
                            matViewDefinition.getRefreshLimitHoursOrMonths(),
                            matViewDefinition.getTimerInterval(),
                            matViewDefinition.getTimerUnit(),
                            matViewDefinition.getTimerStartUs(),
                            matViewDefinition.getTimerTimeZone(),
                            matViewDefinition.getPeriodDelay(),
                            matViewDefinition.getPeriodDelayUnit(),
                            matViewDefinition.getPeriodLength(),
                            matViewDefinition.getPeriodLengthUnit(),
                            false
                    );
                    AppendableBlock block = writer.append();
                    MatViewDefinition.append(unknownDefinition, block);
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                // Reader should throw due to unknown refresh type.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    path.of(configuration.getDbRoot());
                    final int rootLen = path.size();
                    try {
                        MatViewDefinition.readFrom(
                                engine,
                                new MatViewDefinition(),
                                reader,
                                path,
                                rootLen,
                                matViewToken
                        );
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "unsupported refresh type");
                    }
                }
            }
        });
    }

    @Test
    public void testShowCreateImmediateMatView() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 as (" + query + ") partition by day TTL 3 WEEKS",
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test1' WITH BASE 'table1' REFRESH IMMEDIATE AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY TTL 3 WEEKS;
                                """
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view test2 refresh immediate deferred as (" + query + ") partition by day TTL 3 WEEKS",
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test2' WITH BASE 'table1' REFRESH IMMEDIATE DEFERRED AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY TTL 3 WEEKS;
                                """
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp");
    }

    @Test
    public void testShowCreateManualMatView() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 refresh manual as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test1' WITH BASE 'table1' REFRESH MANUAL AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view test2 refresh manual deferred as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test2' WITH BASE 'table1' REFRESH MANUAL DEFERRED AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp");
    }

    @Test
    public void testShowCreateMatViewFail() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
            execute("create materialized view test as (" + query + ") partition by day");

            assertQuery("show create materialized test")
                    .noLeakCheck()
                    .fails(25, "'view' expected");
        });
    }

    @Test
    public void testShowCreateMatViewFail2() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertQuery("show create materialized view " + TABLE1)
                    .noLeakCheck()
                    .fails(30, "materialized view name expected, got table name");
        });
    }

    @Test
    public void testShowCreateMatViewFail3() throws Exception {
        assertQuery("show create materialized view 'test';")
                .fails(30, "materialized view does not exist [view=test]");
    }

    @Test
    public void testShowCreateMatViewFailView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            execute("create view " + VIEW1 + " as (select ts, avg(v) as v from " + TABLE1 + " sample by 1m)");
            drainWalAndViewQueues();
            assertExceptionNoLeakCheck(
                    "show create materialized view " + VIEW1,
                    30,
                    "materialized view name expected, got view name"
            );
        });
    }

    @Test
    public void testShowCreatePeriodMatView() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 refresh immediate period (length 12h time zone 'Europe/Sofia' delay 1h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test1' WITH BASE '" + TABLE1 + "' REFRESH IMMEDIATE PERIOD (LENGTH 12h TIME ZONE 'Europe/Sofia' DELAY 1h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view test2 refresh manual period (length 10h time zone 'Europe/Sofia' delay 2h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test2' WITH BASE '" + TABLE1 + "' REFRESH MANUAL PERIOD (LENGTH 10h TIME ZONE 'Europe/Sofia' DELAY 2h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test3",
                        "create materialized view test3 refresh every 2d period(length 8h time zone 'Europe/Sofia' delay 3h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test3' WITH BASE '" + TABLE1 + "' REFRESH EVERY 2d PERIOD (LENGTH 8h TIME ZONE 'Europe/Sofia' DELAY 3h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test4",
                        "CREATE MATERIALIZED VIEW 'test4' REFRESH MANUAL PERIOD (LENGTH 60m) AS (" + query + ")",
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test4' WITH BASE '" + TABLE1 + "' REFRESH MANUAL PERIOD (LENGTH 60m) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test5",
                        "CREATE MATERIALIZED VIEW 'test5' REFRESH MANUAL DEFERRED PERIOD (LENGTH 60m) AS (" + query + ")",
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test5' WITH BASE '" + TABLE1 + "' REFRESH MANUAL DEFERRED PERIOD (LENGTH 60m) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp");
    }

    @Test
    public void testShowCreatePeriodMatViewWithNanoTs() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 refresh immediate period (length 12h time zone 'Europe/Sofia' delay 1h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test1' WITH BASE '" + TABLE1 + "' REFRESH IMMEDIATE PERIOD (LENGTH 12h TIME ZONE 'Europe/Sofia' DELAY 1h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view test2 refresh manual period (length 10h time zone 'Europe/Sofia' delay 2h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test2' WITH BASE '" + TABLE1 + "' REFRESH MANUAL PERIOD (LENGTH 10h TIME ZONE 'Europe/Sofia' DELAY 2h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test3",
                        "create materialized view test3 refresh every 2d period(length 8h time zone 'Europe/Sofia' delay 3h) as " + query,
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test3' WITH BASE '" + TABLE1 + "' REFRESH EVERY 2d PERIOD (LENGTH 8h TIME ZONE 'Europe/Sofia' DELAY 3h) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test4",
                        "CREATE MATERIALIZED VIEW 'test4' REFRESH MANUAL PERIOD (LENGTH 60m) AS (" + query + ")",
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test4' WITH BASE '" + TABLE1 + "' REFRESH MANUAL PERIOD (LENGTH 60m) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
                new DdlSerializationTest(
                        "test5",
                        "CREATE MATERIALIZED VIEW 'test5' REFRESH MANUAL DEFERRED PERIOD (LENGTH 60m) AS (" + query + ")",
                        "ddl\n" +
                                "CREATE MATERIALIZED VIEW 'test5' WITH BASE '" + TABLE1 + "' REFRESH MANUAL DEFERRED PERIOD (LENGTH 60m) AS (\n" +
                                "select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s\n" +
                                ") PARTITION BY DAY;\n"
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp_ns");
    }

    @Test
    public void testShowCreateTimerMatView() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 refresh every 7d start '2020-01-01T02:23:59.900000Z' time zone 'Europe/Paris' as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test1' WITH BASE 'table1' REFRESH EVERY 7d START '2020-01-01T02:23:59.900000Z' TIME ZONE 'Europe/Paris' AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view 'test2' refresh every 7d deferred start '2020-01-01T02:23:59.900000Z' time zone 'Europe/Paris' as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test2' WITH BASE 'table1' REFRESH EVERY 7d DEFERRED START '2020-01-01T02:23:59.900000Z' TIME ZONE 'Europe/Paris' AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp");
    }

    @Test
    public void testShowCreateTimerMatViewWithNanoTs() throws Exception {
        final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
        final DdlSerializationTest[] tests = new DdlSerializationTest[]{
                new DdlSerializationTest(
                        "test1",
                        "create materialized view test1 refresh every 7d start '2020-01-01T02:23:59.900000Z' time zone 'Europe/Paris' as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test1' WITH BASE 'table1' REFRESH EVERY 7d START '2020-01-01T02:23:59.900000Z' TIME ZONE 'Europe/Paris' AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
                new DdlSerializationTest(
                        "test2",
                        "create materialized view 'test2' refresh every 7d deferred start '2020-01-01T02:23:59.900000000Z' time zone 'Europe/Paris' as " + query,
                        """
                                ddl
                                CREATE MATERIALIZED VIEW 'test2' WITH BASE 'table1' REFRESH EVERY 7d DEFERRED START '2020-01-01T02:23:59.900000Z' TIME ZONE 'Europe/Paris' AS (
                                select ts, v+v doubleV, avg(v) as avg from table1 sample by 30s
                                ) PARTITION BY DAY;
                                """
                ),
        };
        testShowCreateMaterializedView(tests, "timestamp_ns");
    }

    @Test
    public void testUnknownDefinitionBlock() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                    // Add unknown block.
                    AppendableBlock block = writer.append();
                    block.putStr("foobar");
                    block.commit(MatViewDefinition.MAT_VIEW_DEFINITION_FORMAT_MSG_TYPE + 42);
                    writer.commit();
                }

                // Reader should fail to load unknown definition file.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    path.of(configuration.getDbRoot());
                    final int rootLen = path.size();
                    MatViewDefinition actualDefinition = new MatViewDefinition();
                    MatViewDefinition.readFrom(
                            engine,
                            actualDefinition,
                            reader,
                            path,
                            rootLen,
                            matViewToken
                    );
                    Assert.fail("exception expected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot read materialized view definition, block not found");
                }
            }
        });
    }

    @Test
    public void testUnknownStateBlock() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createTable(TABLE1);

                final String query = "select ts, v+v doubleV, avg(v) as avg from " + TABLE1 + " sample by 30s";
                execute("create materialized view test as (" + query + ") partition by day");

                final TableToken matViewToken = engine.getTableTokenIfExists("test");
                final MatViewDefinition matViewDefinition = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                assertNotNull(matViewDefinition);
                final MatViewState matViewState = engine.getMatViewStateStore().getViewState(matViewToken);
                assertNotNull(matViewState);

                try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                    writer.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    // Add unknown block.
                    AppendableBlock block = writer.append();
                    block.putStr("foobar");
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE - 1);
                    writer.commit();
                }

                // Reader should fail to load unknown state file.
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.of(configuration.getDbRoot()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                    new MatViewStateReader().of(reader, matViewToken);
                    Assert.fail("exception expected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot read materialized view state, block not found");
                }
            }
        });
    }

    private static void assertMatViewDefinition(
            int refreshType,
            String name,
            String query,
            String baseTableName,
            long samplingInterval,
            char samplingIntervalUnit,
            String timeZone,
            String timeZoneOffset,
            int refreshLimitHoursOrMonths,
            int timerInterval,
            char timerUnit,
            long timerStart,
            String timerTimeZone,
            int periodLength,
            char periodLengthUnit,
            int periodDelay,
            char periodDelayUnit
    ) {
        final MatViewDefinition matViewDefinition = getMatViewDefinition(name);
        assertNotNull(matViewDefinition);
        assertEquals(refreshType, matViewDefinition.getRefreshType());
        assertTrue(matViewDefinition.getMatViewToken().isMatView());
        assertTrue(matViewDefinition.getMatViewToken().isWal());
        assertEquals(query, matViewDefinition.getMatViewSql());
        assertEquals(baseTableName, matViewDefinition.getBaseTableName());
        assertEquals(samplingInterval, matViewDefinition.getSamplingInterval());
        assertEquals(samplingIntervalUnit, matViewDefinition.getSamplingIntervalUnit());
        assertEquals(timeZone, timeZone != null ? matViewDefinition.getTimeZone() : null);
        assertEquals(timeZoneOffset != null ? timeZoneOffset : "00:00", matViewDefinition.getTimeZoneOffset());
        assertEquals(refreshLimitHoursOrMonths, matViewDefinition.getRefreshLimitHoursOrMonths());
        assertEquals(timerInterval, matViewDefinition.getTimerInterval());
        assertEquals(timerUnit, matViewDefinition.getTimerUnit());
        assertEquals(timerStart, matViewDefinition.getTimerStartUs());
        assertEquals(timerTimeZone, timerTimeZone != null ? matViewDefinition.getTimerTimeZone() : null);
        assertEquals(periodLength, matViewDefinition.getPeriodLength());
        assertEquals(periodLengthUnit, matViewDefinition.getPeriodLengthUnit());
        assertEquals(periodDelay, matViewDefinition.getPeriodDelay());
        assertEquals(periodDelayUnit, matViewDefinition.getPeriodDelayUnit());
    }

    private static void assertMatViewDefinition(int refreshType, String name, String query, String baseTableName, int samplingInterval, char samplingIntervalUnit, String timeZone, String timeZoneOffset) {
        assertMatViewDefinition(refreshType, name, query, baseTableName, samplingInterval, samplingIntervalUnit, timeZone, timeZoneOffset, 0, 0, (char) 0, Numbers.LONG_NULL, null, 0, (char) 0, 0, (char) 0);
    }

    private static void assertMatViewDefinitionFile(int refreshType, String name, String query, String baseTableName, int samplingInterval, char samplingIntervalUnit, String timeZone, String timeZoneOffset) {
        assertMatViewDefinitionFile(refreshType, name, query, baseTableName, samplingInterval, samplingIntervalUnit, timeZone, timeZoneOffset, 0, 0, (char) 0, Numbers.LONG_NULL, null, 0, (char) 0, 0, (char) 0);
    }

    private static void assertMatViewDefinitionFile(
            int refreshType,
            String name,
            String query,
            String baseTableName,
            long samplingInterval,
            char samplingIntervalUnit,
            String timeZone,
            String timeZoneOffset,
            int refreshLimitHoursOrMonths,
            int timerInterval,
            char timerUnit,
            long timerStart,
            String timerTimeZone,
            int periodLength,
            char periodLengthUnit,
            int periodDelay,
            char periodDelayUnit
    ) {
        final TableToken matViewToken = engine.getTableTokenIfExists(name);
        try (
                BlockFileReader reader = new BlockFileReader(configuration);
                Path path = new Path()
        ) {
            path.of(configuration.getDbRoot());
            final int rootLen = path.size();
            MatViewDefinition matViewDefinition = new MatViewDefinition();
            MatViewDefinition.readFrom(
                    engine,
                    matViewDefinition,
                    reader,
                    path,
                    rootLen,
                    matViewToken
            );

            assertEquals(refreshType, matViewDefinition.getRefreshType());
            assertEquals(query, matViewDefinition.getMatViewSql());
            assertEquals(baseTableName, matViewDefinition.getBaseTableName());
            assertEquals(samplingInterval, matViewDefinition.getSamplingInterval());
            assertEquals(samplingIntervalUnit, matViewDefinition.getSamplingIntervalUnit());
            assertEquals(timeZone, Chars.toString(matViewDefinition.getTimeZone()));
            assertEquals(timeZoneOffset != null ? timeZoneOffset : "00:00", matViewDefinition.getTimeZoneOffset());
            assertEquals(refreshLimitHoursOrMonths, matViewDefinition.getRefreshLimitHoursOrMonths());
            assertEquals(timerInterval, matViewDefinition.getTimerInterval());
            assertEquals(timerUnit, matViewDefinition.getTimerUnit());
            assertEquals(timerStart, matViewDefinition.getTimerStartUs());
            assertEquals(timerTimeZone, Chars.toString(matViewDefinition.getTimerTimeZone()));
            assertEquals(periodLength, matViewDefinition.getPeriodLength());
            assertEquals(periodLengthUnit, matViewDefinition.getPeriodLengthUnit());
            assertEquals(periodDelay, matViewDefinition.getPeriodDelay());
            assertEquals(periodDelayUnit, matViewDefinition.getPeriodDelayUnit());
        }
    }

    private static MatViewDefinition getMatViewDefinition(String viewName) {
        final TableToken matViewToken = engine.getTableTokenIfExists(viewName);
        if (matViewToken == null) {
            return null;
        }
        return engine.getDependentViewGraph().getViewDefinition(matViewToken);
    }

    private void assertPassthroughTimestampAccepted(String query, String timestampName, boolean hasExplicitTimestamp, String timestampType) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts " + timestampType + ", other " + timestampType
                    + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2026-01-01', '2026-02-01', 10), ('2026-01-02', null, 20)");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW test AS (" + query + ")"
                    + (hasExplicitTimestamp ? " TIMESTAMP(" + timestampName + ")" : "") + " PARTITION BY DAY");
            final String select = "SELECT " + timestampName + " AS ts, v FROM ";
            for (int i = 0; i < 3; i++) {
                if (i == 1) {
                    execute("INSERT INTO base VALUES ('2026-01-01T12:00', null, 30)");
                } else if (i == 2) {
                    execute("REFRESH MATERIALIZED VIEW test FULL");
                }
                drainQueues();
                sink.clear();
                printSql(select + "(" + query + ") ORDER BY ts", sink);
                assertQuery(select + "test ORDER BY ts").timestamp("ts").expectSize().noLeakCheck().returns(sink.toString());
            }
            execute("DROP MATERIALIZED VIEW test");
            execute("DROP TABLE base");
        });
    }

    private void assertPassthroughTimestampRejected(String query, String timestampType) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts " + timestampType + ", other " + timestampType
                    + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2026-01-01', '2026-02-01', 10), ('2026-01-02', null, 20)");
            drainWalQueue();
            final String sql = "CREATE MATERIALIZED VIEW shifted AS (" + query + ") TIMESTAMP(ts) PARTITION BY DAY";
            assertQuery(sql).noLeakCheck().fails(
                    sql.lastIndexOf("TIMESTAMP(") + "TIMESTAMP(".length(),
                    "passthrough materialized view timestamp must reference the base table designated timestamp without transformation"
            );
            assertNull(engine.getTableTokenIfExists("shifted"));
            assertNull(getMatViewDefinition("shifted"));
            execute("DROP TABLE base");
        });
    }

    private void assertQuery0(String expected, String query, String expectedTimestamp) throws Exception {
        assertQuery(query)
                .timestamp(expectedTimestamp)
                .fullFatJoins()
                .expectSize()
                .noLeakCheck()
                .returns(expected);
    }

    private void assertTimestampFloorRejected(String baseTableName, String query, String offender, String message) throws Exception {
        final String prefix = "create materialized view test with base " + baseTableName + " as (";
        assertQuery(prefix + query + ") partition by day")
                .noLeakCheck()
                .fails(prefix.length() + query.indexOf(offender), message);
        assertNull(getMatViewDefinition("test"));
    }

    private void createTable(String tableName, boolean walEnabled, String timestampType) throws SqlException {
        execute(
                "create table if not exists " + tableName +
                        " (ts " + timestampType + ", k symbol capacity 2048, k2 symbol capacity 512, v long)" +
                        " timestamp(ts) partition by day" + (walEnabled ? "" : " bypass") + " wal"
        );
        for (int i = 0; i < 9; i++) {
            execute("insert into " + tableName + " values (" + (i * 10000000) + ", 'k" + i + "', " + "'k2_" + i + "', " + i + ")");
        }
    }

    private void createTable(String tableName) throws SqlException {
        createTable(tableName, true, "timestamp");
    }

    private void drainQueues() {
        drainWalAndMatViewQueues();
        // purge job may create MatViewRefreshList for existing tables by calling engine.getDependentMatViews();
        // this affects refresh logic in some scenarios, so make sure to run it
        drainPurgeJob();
    }

    private void testCreateMatViewBaseTableSelfUnion(String timestampType) throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1, true, timestampType);

            final String query = "with cte1 as (" +
                    "  select ts, k, sum(v) sum_v from " + TABLE1 + " where k = 'k0' sample by 1d" +
                    "), " +
                    "cte2 as (" +
                    "  select ts, k, sum(v) sum_v from " + TABLE1 + " where k = 'k1' sample by 1d" +
                    ") " +
                    "select ts, k, last(sum_v) as sum_v " +
                    "from (" +
                    "  select *" +
                    "  from (" +
                    "    select c1.ts, c1.k, c1.sum_v, c2.sum_v as sum_v1 " +
                    "    from cte1 c1 left join cte2 c2 on c1.ts = c2.ts" +
                    "    union" +
                    "    select c2.ts, c2.k, c2.sum_v, c1.sum_v as sum_v1 " +
                    "    from cte2 c2 left join cte1 c1 on c2.ts = c1.ts" +
                    "  )" +
                    "  order by ts asc" +
                    ") timestamp(ts) " +
                    "sample by 1d";
            execute("create materialized view test as (" + query + ") partition by month;");
            assertQuery0("ts\tk\tsum_v\n", "test", "ts");
            assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', null, null);
            assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, "test", query, TABLE1, 1, 'd', null, null);
        });
    }

    private void testCreateMatViewNoPartitionBy(boolean useParentheses) throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            testCreateMatViewNoPartitionBy(10, 's', PartitionBy.DAY, useParentheses);
            testCreateMatViewNoPartitionBy(1, 'm', PartitionBy.DAY, useParentheses);
            testCreateMatViewNoPartitionBy(2, 'm', PartitionBy.MONTH, useParentheses);
            testCreateMatViewNoPartitionBy(1, 'h', PartitionBy.MONTH, useParentheses);
            testCreateMatViewNoPartitionBy(2, 'h', PartitionBy.YEAR, useParentheses);
            testCreateMatViewNoPartitionBy(70, 'm', PartitionBy.YEAR, useParentheses);
            testCreateMatViewNoPartitionBy(12, 'M', PartitionBy.YEAR, useParentheses);
            testCreateMatViewNoPartitionBy(2, 'y', PartitionBy.YEAR, useParentheses);
        });
    }

    private void testCreateMatViewNoPartitionBy(int samplingInterval, char samplingIntervalUnit, int expectedPartitionBy, boolean useParentheses) throws SqlException {
        final String sampleBy = String.valueOf(samplingInterval) + samplingIntervalUnit;
        final String matViewName = TABLE1 + '_' + sampleBy;
        final String query = "select ts, avg(v) as avg from " + TABLE1 + " sample by " + sampleBy;
        if (useParentheses) {
            execute("create materialized view " + matViewName + " as (" + query + ")");
        } else {
            execute("create materialized view " + matViewName + " as " + query);
        }

        try (TableMetadata metadata = engine.getTableMetadata(engine.getTableTokenIfExists(matViewName))) {
            assertEquals(expectedPartitionBy, metadata.getPartitionBy());
        }
        assertMatViewDefinition(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, matViewName, query, TABLE1, samplingInterval, samplingIntervalUnit, null, null);
        assertMatViewDefinitionFile(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, matViewName, query, TABLE1, samplingInterval, samplingIntervalUnit, null, null);
    }

    private void testCreateMatViewNonDeterministicFunctionInSelect(String func, String columnName) throws Exception {
        createTable(TABLE1);

        assertQuery("create materialized view test as (select ts, " + func + " f, avg(v) as avg from " + TABLE1 + " sample by 30s) partition by month")
                .noLeakCheck()
                .fails(45, "non-deterministic function cannot be used in materialized view: " + columnName);
        assertNull(getMatViewDefinition("test"));

        assertQuery("create materialized view test as (select ts, f, a from (select ts, " + func + " f, avg(v) a from " + TABLE1 + " sample by 30s)) partition by month")
                .noLeakCheck()
                .fails(67, "non-deterministic function cannot be used in materialized view: " + columnName);
        assertNull(getMatViewDefinition("test"));
    }

    private void testCreateMatViewWithNonBaseTableKeys(String timestampType) throws Exception {
        final String[] queries = new String[]{
                "create materialized view test1 with base x as (select t1.ts, t2.k1, avg(t1.v) as avg from x as t1 join y as t2 on v sample by 1m) partition by day",
                "create materialized view test2 with base x as (select \"t1\".\"ts\", \"t2\".\"k1\", avg(\"t1\".\"v\") as avg from \"x\" as \"t1\" join \"y\" as \"t2\" on \"v\" sample by 1m) partition by day",
                // test table alias case-insensitivity
                "create materialized view test3 with base x as (select \"t1\".\"ts\", \"t2\".\"k1\", avg(\"t1\".\"v\") as avg from \"x\" as \"T1\" join \"y\" as \"T2\" on \"v\" sample by 1m) partition by day",
                "create materialized view test4 with base x as (select t1.ts, t2.k1, avg(t1.v) as avg from x as t1 join y as t2 on v sample by 1m) partition by day",
                // test table name case-insensitivity
                "create materialized view test5 with base x as (select t1.ts, t2.k1, avg(t1.v) as avg from x as T1 join y as T2 on v sample by 1m) partition by day",
        };

        testCreateMatViewWithNonDedupBaseKeys(queries, timestampType);
    }

    private void testCreateMatViewWithNonDedupBaseKeys(String timestampType) throws Exception {
        final String[] queries = new String[]{
                "create materialized view x_hourly1 as (select ts, k2, avg(v) as avg from x sample by 1h) partition by day;",
                "create materialized view x_hourly2 as (select xx.ts, xx.k2, avg(xx.v) as avg from x as xx sample by 1h) partition by day;",
                "create materialized view x_hourly3 as (select ts, k1, k2, avg(v) as avg from x sample by 1h) partition by day;",
                "create materialized view x_hourly4 as (select ts, concat(k1, k2) k, avg(v) as avg from x sample by 1h) partition by day;",
                "create materialized view x_hourly5 as (select ts, k, avg(v) as avg from (select concat(k1, k2) k, v, ts from x) sample by 1h) partition by day;",
                "create materialized view x_hourly6 as (select ts, k, avg(v) as avg from (select concat(k2, 'foobar') k, v, ts from x) sample by 1h) partition by day;",
                "create materialized view x_hourly7 as (select ts, k, avg(v) as avg from (select concat('foobar', k2) k, v, ts from x) sample by 1h) partition by day;",
                "create materialized view x_hourly8 as (select ts, k, avg(v) as avg from (select ts, k2 as k, v from x) sample by 1h) partition by day;",
                "create materialized view test with base x as (select t1.ts, t1.k2, avg(t1.v) as avg from x as t1 join y as t2 on v sample by 1m) partition by day"
        };

        testCreateMatViewWithNonDedupBaseKeys(queries, timestampType);
    }

    private void testCreateMatViewWithNonDedupBaseKeys(String[] queries, String timestampType) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x " +
                            " (ts " + timestampType + ", k1 symbol, k2 symbol, v long)" +
                            " timestamp(ts) partition by day wal dedup upsert keys(ts, k1);"
            );
            execute(
                    "create table y " +
                            " (ts " + timestampType + ", k1 symbol, k2 symbol, v long)" +
                            " timestamp(ts) partition by day wal;"
            );

            for (String query : queries) {
                execute(query);
            }
        });
    }

    private void testModelToSink(DdlSerializationTest[] tests) throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (DdlSerializationTest test : tests) {
                    sink.clear();
                    final ExecutionModel model = compiler.generateExecutionModel(test.ddl, sqlExecutionContext);
                    assertEquals(ExecutionModel.CREATE_MAT_VIEW, model.getModelType());
                    ((Sinkable) model).toSink(sink);
                    TestUtils.assertEquals(
                            "ddl: " + test.ddl,
                            test.expected,
                            sink
                    );
                }
            }
        });
    }

    private void testShowCreateMaterializedView(DdlSerializationTest[] tests, String timestamp) throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1, true, timestamp);
            for (DdlSerializationTest test : tests) {
                execute(test.ddl);
                assertQuery("show create materialized view " + test.viewName)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(test.expected);
            }
        });
    }

    private record DdlSerializationTest(@Nullable String viewName, String ddl, String expected) {
        public DdlSerializationTest(String ddl, String expected) {
            this(null, ddl, expected);
        }
    }
}
