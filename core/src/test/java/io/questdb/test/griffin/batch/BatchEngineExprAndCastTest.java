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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.SingleElementDoubleArray;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.SingleValueRecordCursor;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.bind.VarcharBindVariable;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionCursorFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;


public class BatchEngineExprAndCastTest extends AbstractBatchEngineTest {
    @Test
    public void testArrayReductionBindAndSwappedDotProduct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, array[2.0,3.0] a from long_sequence(3))");
            assertBatch("select dot_product(x,a) d1, dot_product(a,x) d2 from t", "d1\td2\n5.0\t5.0\n10.0\t10.0\n15.0\t15.0\n", null);
            final io.questdb.cairo.arr.DoubleArrayParser values = new io.questdb.cairo.arr.DoubleArrayParser();
            values.of("{4.0,1.0}");
            bindVariableService.setArray(0, values);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select array_sum($1) s, dim_length($1, x::int) n, "
                    + "dot_product($1,a) d, dot_product(x,$1) r from t limit 1")) {
                assertFactory("s\tn\td\tr\n5.0\t2\t11.0\t5.0\n", factory);
                values.of("{2.0,5.0}");
                bindVariableService.setArray(0, values);
                assertFactory("s\tn\td\tr\n7.0\t2\t19.0\t7.0\n", factory);
            }
        });
    }

    @Test
    public void testCallsOfTypeNullMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x % 2 = 0 b, x::STRING s FROM long_sequence(5))");
            final String from = " FROM (SELECT x, b, s, NULL n FROM t)";
            // the calls whose result has type NULL when all of their values do
            for (String call : new String[]{
                    "n", "NULL", "-n", "CASE WHEN b THEN NULL END", "CASE WHEN b THEN n ELSE NULL END", "CASE x WHEN 1 THEN NULL WHEN 2 THEN n END",
                    "switch(n, n, n)", "ceil(n, n)", "ceiling(n, n)", "floor(n, n)", "greatest(n, NULL)", "least(n, n)", "round_down(n)",
                    "round_half_even(n)", "round_up(n)"
            }) {
                try (RecordCursorFactory factory = select("SELECT " + call + " r" + from)) {
                    Assert.assertEquals(call, ColumnType.NULL, factory.getMetadata().getColumnType(0));
                }
                for (String sql : new String[]{
                        "SELECT " + call + " r, x" + from,
                        "SELECT r, x FROM (SELECT " + call + " r, x" + from + ") ORDER BY x DESC",
                        "SELECT r || s v FROM (SELECT " + call + " r, s" + from + ")",
                        "SELECT x" + from + " WHERE coalesce(" + call + ", x) > 2",
                        "SELECT x" + from + " WHERE " + call + " = x",
                        "SELECT " + call + " r, count() c" + from,
                        "SELECT b, first(" + call + ") f, count(" + call + ") c, max(" + call + ") m, sum(" + call + ") a" + from,
                        "SELECT first(" + call + ") FILTER (WHERE x > 2) f, count(" + call + ") FILTER (WHERE x > 2) c, sum(" + call + ") FILTER (WHERE b) a, "
                                + "arg_max(" + call + ", x) FILTER (WHERE x > 2) m, string_agg(" + call + ", ',') FILTER (WHERE b) t" + from,
                        "SELECT b, max(" + call + ") FILTER (WHERE x > 2) m" + from,
                        "SELECT l.x, r.x y FROM (SELECT x, " + call + " k" + from + ") l JOIN (SELECT x, NULL k FROM t) r ON l.k = r.k",
                        "SELECT " + call + " r" + from + " UNION SELECT s FROM t",
                        "SELECT DISTINCT " + call + " r" + from
                }) {
                    assertBatchMatchesLegacyUnordered(sql);
                }
            }
            // the FILTER runs also for an argument that is always NULL
            assertBatchFailsLikeLegacy("SELECT first(NULL) FILTER (WHERE dateadd('s', 0, ('bad_' || x)::STRING) > 0) FROM t", "bad_1");
            // no reader of a column of type NULL evaluates it
            assertBatchMatchesLegacy("SELECT CASE WHEN dateadd('s', 0, ('bad_' || x)::STRING) > 0 THEN NULL END r FROM t");
            assertBatchMatchesLegacy("SELECT first(CASE WHEN dateadd('s', 0, ('bad_' || x)::STRING) > 0 THEN NULL END) r FROM t");
        });
    }

    @Test
    public void testCatalogueFunctionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            for (String sql : new String[]{
                    "SELECT name, suspended, writerTxn, bufferedTxnSize, sequencerTxn, errorTag, errorMessage, memoryPressure FROM wal_tables()",
                    "SELECT name, writerTxn, sequencerTxn FROM wal_tables() WHERE name <> 'lv'",
                    "SELECT * FROM materialized_views()",
                    "SELECT view_name, base_table_name, view_status, refresh_type FROM materialized_views()",
                    "SELECT * FROM live_views()",
                    "SELECT * FROM views()",
                    "SELECT * FROM wal_transactions('base')",
                    "SELECT sequencerTxn, structureVersion FROM wal_transactions('base') WHERE sequencerTxn > 1",
                    "SELECT * FROM glob('data/*.parquet')",
                    "SELECT path, diskSize FROM glob('data/**') ORDER BY path",
                    "SELECT * FROM files('" + inputRoot + "')",
                    "SELECT * FROM pg_class()",
                    "SELECT relname, relkind FROM pg_catalog.pg_class() WHERE relnamespace = 2_200",
                    "SHOW CREATE TABLE base",
                    "SHOW CREATE TABLE plain",
                    "SHOW CREATE VIEW v",
                    "SHOW CREATE MATERIALIZED VIEW mv",
                    "SHOW CREATE LIVE VIEW lv",
                    "SHOW CREATE DATABASE",
                    "SHOW CREATE DATABASE INCLUDE (TABLES)",
                    "SELECT ddl FROM (SHOW CREATE TABLE base) WHERE ddl LIKE '%WAL%'",
                    "SELECT w.name, m.view_status FROM wal_tables() w JOIN materialized_views() m ON w.name = m.view_name",
                    "SELECT name FROM wal_tables() UNION ALL SELECT view_name FROM views() UNION ALL SELECT view_name FROM live_views()",
                    "SELECT count() FROM wal_transactions('base')"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // the files of the directory differ from the database's
            assertBatchFailsLikeLegacy("SELECT * FROM wal_transactions('plain')", "[31] table is not a WAL table: plain");
            assertBatchFailsLikeLegacy("SELECT * FROM wal_transactions('missing')", "table does not exist: missing");
            assertBatchFailsLikeLegacy("SHOW CREATE TABLE missing", "table does not exist [table=missing]");
            assertBatchFailsLikeLegacy("SHOW CREATE TABLE v", "table name expected, got view or materialized view name");
            assertBatchFailsLikeLegacy("SHOW CREATE VIEW mv", "view name expected, got materialized view name");
            assertBatchFailsLikeLegacy("SHOW CREATE MATERIALIZED VIEW base", "materialized view name expected, got table name");
        });
    }

    @Test
    public void testCatalogueFunctionsPlan() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            assertExplain("SELECT name FROM wal_tables() WHERE suspended", """
                    -------------------------------------------------
                    | Id | Operation         | Table      | Workers |
                    -------------------------------------------------
                    |  0 | Projection        |            |       1 |
                    |* 1 | └─Filter          |            |       1 |
                    |  2 |   └─Function Scan | wal_tables |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [name]
                      1 - filter: suspended
                    """);
            assertExplain("SELECT * FROM materialized_views()", """
                    -----------------------------------------------------
                    | Id | Operation     | Table              | Workers |
                    -----------------------------------------------------
                    |  0 | Function Scan | materialized_views |       1 |
                    -----------------------------------------------------
                    """);
            assertExplain("SELECT count() FROM live_views()", """
                    -----------------------------------------------
                    | Id | Operation       | Table      | Workers |
                    -----------------------------------------------
                    |  0 | Group By        |            |       1 |
                    |  1 | └─Function Scan | live_views |       1 |
                    -----------------------------------------------
                    
                      0 - values: [count()]
                    """);
            assertExplain("SELECT * FROM views()", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | views |       1 |
                    ----------------------------------------
                    """);
            assertExplain("SELECT * FROM wal_transactions('base')", """
                    ---------------------------------------------------
                    | Id | Operation     | Table            | Workers |
                    ---------------------------------------------------
                    |  0 | Function Scan | wal_transactions |       1 |
                    ---------------------------------------------------
                    
                      0 - of: base
                    """);
            assertExplain("SELECT * FROM glob('data/*.parquet')", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | glob  |       1 |
                    ----------------------------------------
                    
                      0 - pattern: 'data/*.parquet'
                    """);
            assertExplain("SELECT * FROM pg_catalog.pg_class()", """
                    -------------------------------------------
                    | Id | Operation     | Table    | Workers |
                    -------------------------------------------
                    |  0 | Function Scan | pg_class |       1 |
                    -------------------------------------------
                    """);
            assertExplain("SHOW CREATE TABLE base", """
                    ----------------------------------------------------
                    | Id | Operation     | Table             | Workers |
                    ----------------------------------------------------
                    |  0 | Function Scan | show_create_table |       1 |
                    ----------------------------------------------------
                    
                      0 - of: base
                    """);
            assertExplain("SHOW CREATE VIEW v", """
                    ---------------------------------------------------
                    | Id | Operation     | Table            | Workers |
                    ---------------------------------------------------
                    |  0 | Function Scan | show_create_view |       1 |
                    ---------------------------------------------------
                    
                      0 - of: v
                    """);
            assertExplain("SHOW CREATE MATERIALIZED VIEW mv", """
                    ----------------------------------------------------------------
                    | Id | Operation     | Table                         | Workers |
                    ----------------------------------------------------------------
                    |  0 | Function Scan | show_create_materialized_view |       1 |
                    ----------------------------------------------------------------
                    
                      0 - of: mv
                    """);
            assertExplain("SHOW CREATE LIVE VIEW lv", """
                    --------------------------------------------------------
                    | Id | Operation     | Table                 | Workers |
                    --------------------------------------------------------
                    |  0 | Function Scan | show_create_live_view |       1 |
                    --------------------------------------------------------
                    
                      0 - of: lv
                    """);
            assertExplain("SHOW CREATE DATABASE", """
                    -------------------------------------------------------
                    | Id | Operation     | Table                | Workers |
                    -------------------------------------------------------
                    |  0 | Function Scan | show_create_database |       1 |
                    -------------------------------------------------------
                    """);
            assertExplain("SELECT * FROM files('" + inputRoot + "')", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | files |       1 |
                    ----------------------------------------
                    
                    """ + "  0 - path: '" + inputRoot + "'\n");
        });
    }

    @Test
    public void testCatalogueFunctionsSeeCatalogueChangesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            final ObjList<RecordCursorFactory> batch = new ObjList<>();
            final ObjList<RecordCursorFactory> legacy = new ObjList<>();
            try {
                for (String sql : catalogueFunctionQueries()) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    batch.add(select(sql));
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    legacy.add(select(sql));
                }
                final String[] changes = {
                        "INSERT INTO base VALUES ('c', 4.0, '2024-01-03T00:00')",
                        "ALTER TABLE base ADD COLUMN extra INT",
                        "CREATE TABLE w2 (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        "CREATE VIEW v2 AS SELECT a FROM plain",
                        "CREATE OR REPLACE VIEW v AS SELECT sym FROM base",
                        "DROP LIVE VIEW lv",
                        "DROP MATERIALIZED VIEW mv",
                        "DROP VIEW v2",
                        "DROP TABLE base"
                };
                assertReusedFactoriesMatch(catalogueFunctionQueries(), batch, legacy);
                // an execution returns what it read to the pools when its cursor closes
                Assert.assertEquals(0, engine.getBusyReaderCount());
                try (Path path = new Path()) {
                    Assert.assertTrue(Files.touch(path.of(inputRoot).concat("data").concat("e.parquet").$()));
                    Assert.assertTrue(Files.setLastModified(path.$(), 1_700_000_000_000L));
                }
                assertReusedFactoriesMatch(catalogueFunctionQueries(), batch, legacy);
                for (String change : changes) {
                    execute(change);
                    drainWalAndMatViewQueues();
                    assertReusedFactoriesMatch(catalogueFunctionQueries(), batch, legacy);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                TestUtils.assertContains(outcome(batch.getQuick(4)), "table does not exist: base");
            } finally {
                Misc.freeObjList(batch);
                Misc.freeObjList(legacy);
            }
        });
    }

    @Test
    public void testCatalogueFunctionsVisibilityIsDecidedPerExecution() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            execute("CREATE TABLE secret (ts TIMESTAMP, a INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW secret_mv AS SELECT ts, sum(a) a FROM secret SAMPLE BY 1h");
            execute("CREATE VIEW secret_v AS SELECT a FROM secret");
            execute("CREATE LIVE VIEW secret_lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, a, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c FROM secret");
            execute("INSERT INTO secret VALUES ('2024-01-01', 1, 'x')");
            drainWalAndMatViewQueues();
            final String[] queries = {
                    "SELECT name FROM wal_tables()",
                    "SELECT view_name FROM materialized_views()",
                    "SELECT view_name FROM views()",
                    "SELECT view_name FROM live_views()",
                    "SELECT sequencerTxn FROM wal_transactions('secret')",
                    "SELECT relname FROM pg_class()",
                    "SELECT * FROM files('" + inputRoot + "')",
                    "SHOW CREATE TABLE secret",
                    "SHOW CREATE MATERIALIZED VIEW secret_mv",
                    "SHOW CREATE VIEW secret_v",
                    "SHOW CREATE LIVE VIEW secret_lv",
                    "SHOW CREATE DATABASE",
                    "SELECT table_name FROM information_schema.tables()",
                    "SELECT table_name, column_name FROM information_schema.columns()",
                    "SELECT attname FROM pg_attribute()",
                    "SELECT * FROM table_storage()",
                    "SELECT table_name FROM reader_pool()",
                    "SELECT table_name FROM writer_pool()"
            };
            // a factory compiled for one principal can be reused for another through the select caches
            try (SqlExecutionContext hiding = new SqlExecutionContextImpl(engine, 0).with(new AllowAllSecurityContext() {
                @Override
                public void authorizeSystemAdmin() {
                    throw CairoException.nonCritical().put("permission denied");
                }

                @Override
                public boolean isTableVisible(TableToken tableToken) {
                    return !Chars.startsWithIgnoreCase(tableToken.getTableName(), "secret");
                }

                @Override
                protected SecurityContext newPrincipalContext(CharSequence principal) {
                    return this;
                }
            })) {
                for (String sql : queries) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory legacy = select(sql)) {
                            final String hidden = outcome(legacy, hiding);
                            final String visible = outcome(legacy, sqlExecutionContext);
                            Assert.assertNotEquals(sql, visible, hidden);
                            Assert.assertEquals(sql, hidden, outcome(batch, hiding));
                            Assert.assertEquals(sql, visible, outcome(batch, sqlExecutionContext));
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testCatalogueMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX, v VARCHAR, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T01', 'a', 'x', 1.0), ('2024-01-01T02', 'b', 'y', 2.0),
                        ('2024-01-02T01', 'a', 'z', 3.0),
                        ('2024-01-03T01', 'c', NULL, 4.0), ('2024-01-03T02', NULL, 'w', NULL), ('2024-01-03T03', 'a', 'v', 6.0)
                    """);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t DETACH PARTITION LIST '2024-01-02'");
            execute("CREATE TABLE u (a INT, b STRING)");
            execute("CREATE TABLE w (ts TIMESTAMP_NS, x LONG) TIMESTAMP(ts) PARTITION BY HOUR TTL 2 DAYS WAL");
            execute("INSERT INTO w VALUES ('2024-01-01T00:00:00.000000001', 1), ('2024-01-01T05:00', 2)");
            drainWalQueue();

            assertBatch("SELECT name, numRows, isParquet FROM table_partitions('t') WHERE NOT detached", """
                    name\tnumRows\tisParquet
                    2024-01-01\t2\ttrue
                    2024-01-03\t3\tfalse
                    """, null);
            assertBatch("SELECT count() FROM table_partitions('t')", "count\n3\n", null);
            assertBatch("SELECT \"column\", type, indexed, designated FROM table_columns('t')", """
                    column\ttype\tindexed\tdesignated
                    ts\tTIMESTAMP\tfalse\ttrue
                    s\tSYMBOL\ttrue\tfalse
                    v\tVARCHAR\tfalse\tfalse
                    d\tDOUBLE\tfalse\tfalse
                    """, null);
            assertBatch("SELECT count() FROM table_columns('u')", "count\n2\n", null);
            assertBatch("SELECT table_name, partitionBy, walEnabled, ttlValue, ttlUnit, table_type FROM tables() ORDER BY table_name", """
                    table_name\tpartitionBy\twalEnabled\tttlValue\tttlUnit\ttable_type
                    t\tDAY\tfalse\t0\tHOUR\tT
                    u\tNONE\tfalse\t0\tHOUR\tT
                    w\tHOUR\ttrue\t2\tDAY\tT
                    """, null);
            assertBatch("SELECT count() FROM all_tables()", "count\n3\n", null);
            for (String sql : new String[]{
                    "SELECT * FROM table_partitions('t')",
                    "SELECT * FROM table_partitions('u')",
                    "SELECT * FROM table_partitions('w')",
                    "SHOW PARTITIONS FROM t",
                    "SELECT * FROM table_columns('t')",
                    "SELECT * FROM table_columns('w')",
                    "SHOW COLUMNS FROM u",
                    "SELECT * FROM tables()",
                    "SELECT table_name, table_type, table_row_count, table_min_timestamp, table_write_amp_p50 FROM tables() WHERE walEnabled",
                    "SELECT * FROM all_tables()",
                    "SHOW TABLES",
                    "SELECT name, numRows FROM table_partitions('t') WHERE numRows > 2",
                    "SELECT p.name, c.\"column\" FROM table_partitions('t') p CROSS JOIN table_columns('u') c",
                    "SELECT table_name FROM all_tables() UNION ALL SELECT \"column\" FROM table_columns('t')"
            }) {
                assertBatchMatchesLegacy(sql);
            }

            // more rows than a batch
            execute("CREATE TABLE many AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, x FROM long_sequence(2_100)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertBatch("SELECT count() FROM table_partitions('many')", "count\n2100\n", null);
            assertBatchMatchesLegacy("SELECT index, name, minTimestamp, numRows FROM table_partitions('many')", null);

            assertBatchFailsLikeLegacy("SELECT * FROM table_partitions('missing')", "[31] table does not exist [table=missing]");
            assertBatchFailsLikeLegacy("SELECT * FROM table_columns('missing')", "[28] table does not exist [table=missing]");
            assertBatchFailsLikeLegacy("SHOW COLUMNS FROM missing", "table does not exist [table=missing]");
            assertBatchFailsLikeLegacy("SHOW PARTITIONS FROM missing", "table does not exist [table=missing]");
        });
    }

    @Test
    public void testCataloguePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT name FROM table_partitions('t') WHERE numRows > 0", """
                    -------------------------------------------------------
                    | Id | Operation         | Table            | Workers |
                    -------------------------------------------------------
                    |  0 | Projection        |                  |       1 |
                    |* 1 | └─Filter          |                  |       1 |
                    |  2 |   └─Function Scan | table_partitions |       1 |
                    -------------------------------------------------------
                    
                      0 - columns: [name]
                      1 - filter: numRows > 0
                      2 - of: t
                    """);
            assertExplain("SHOW COLUMNS FROM t", """
                    ------------------------------------------------
                    | Id | Operation     | Table         | Workers |
                    ------------------------------------------------
                    |  0 | Function Scan | table_columns |       1 |
                    ------------------------------------------------
                    
                      0 - of: t
                    """);
            assertExplain("SELECT count() FROM tables()", """
                    -------------------------------------------
                    | Id | Operation       | Table  | Workers |
                    -------------------------------------------
                    |  0 | Group By        |        |       1 |
                    |  1 | └─Function Scan | tables |       1 |
                    -------------------------------------------
                    
                      0 - values: [count()]
                    """);
            assertExplain("SHOW TABLES", """
                    ---------------------------------------------
                    | Id | Operation     | Table      | Workers |
                    ---------------------------------------------
                    |  0 | Function Scan | all_tables |       1 |
                    ---------------------------------------------
                    """);
        });
    }

    @Test
    public void testCatalogueReleasesBatchAfterCursorCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean closeFactory : new boolean[]{false, true}) {
                final int[] cursorCloses = {0};
                final RuntimeException cursorFailure = new IllegalStateException("catalogue cursor close");
                final RuntimeException factoryFailure = new IllegalStateException("catalogue factory close");
                final var factory = new ShowServerVersionCursorFactory() {
                    @Override
                    public RecordCursor getCursor(SqlExecutionContext context) {
                        return new SingleValueRecordCursor(super.getCursor(context).getRecord()) {
                            @Override
                            public void close() {
                                if (++cursorCloses[0] == 1) {
                                    throw cursorFailure;
                                }
                            }
                        };
                    }

                    @Override
                    protected void _close() {
                        if (closeFactory) {
                            throw factoryFailure;
                        }
                    }
                };
                try (BatchSource source = factory.newBatchSource(IntList.createWithValues(0))) {
                    final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    BatchOpen.openInPlace(source, sqlExecutionContext);
                    Assert.assertEquals(1, Objects.requireNonNull(source.next()).getRowCount());
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) > idle);
                    if (closeFactory) {
                        Assert.assertSame(cursorFailure, Assert.assertThrows(RuntimeException.class, source::close));
                        Assert.assertArrayEquals(new Throwable[]{factoryFailure}, cursorFailure.getSuppressed());
                    } else {
                        Assert.assertSame(cursorFailure, Assert.assertThrows(RuntimeException.class, () -> CairoException.rethrowCleanupFailure(source.release(null))));
                        Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                        BatchOpen.openInPlace(source, sqlExecutionContext);
                        Assert.assertEquals(1, Objects.requireNonNull(source.next()).getRowCount());
                        CairoException.rethrowCleanupFailure(source.release(null));
                    }
                    Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                }
                Assert.assertEquals(closeFactory ? 1 : 2, cursorCloses[0]);
            }
        });
    }

    @Test
    public void testCatalogueReusedFactorySeesCatalogueChanges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1)");
            final String[] queries = {
                    "SELECT table_name FROM all_tables()",
                    "SHOW TABLES",
                    "SELECT table_name, partitionBy, ttlValue, ttlUnit, maxUncommittedRows FROM tables()",
                    "SELECT \"column\", type, indexed, symbolCapacity FROM table_columns('t')",
                    "SHOW COLUMNS FROM t",
                    "SELECT index, name, numRows, detached, attachable FROM table_partitions('t')",
                    "SHOW PARTITIONS FROM t"
            };
            final ObjList<RecordCursorFactory> batch = new ObjList<>();
            final ObjList<RecordCursorFactory> legacy = new ObjList<>();
            try {
                for (String sql : queries) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    batch.add(select(sql));
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    legacy.add(select(sql));
                }
                final String[] changes = {
                        "CREATE TABLE v (b INT)",
                        "ALTER TABLE t ADD COLUMN c SYMBOL CAPACITY 256 INDEX",
                        "INSERT INTO t VALUES ('2024-01-02', 2, 'x'), ('2024-01-03', 3, 'y')",
                        "ALTER TABLE t RENAME COLUMN a TO aa",
                        "ALTER TABLE t DROP COLUMN c",
                        "ALTER TABLE t SET TTL 3 DAYS",
                        "ALTER TABLE t SET PARAM maxUncommittedRows = 7",
                        "ALTER TABLE t DETACH PARTITION LIST '2024-01-01'",
                        "ALTER TABLE t DROP PARTITION LIST '2024-01-02'",
                        "TRUNCATE TABLE t",
                        "DROP TABLE v",
                        "DROP TABLE t"
                };
                assertReusedFactoriesMatch(queries, batch, legacy);
                for (String change : changes) {
                    execute(change);
                    assertReusedFactoriesMatch(queries, batch, legacy);
                }
                // the table the functions read is gone
                Assert.assertEquals(failureOf(legacy.getQuick(3)), failureOf(batch.getQuick(3)));
                TestUtils.assertContains(failureOf(batch.getQuick(3)), "table does not exist [table=t]");
                TestUtils.assertContains(failureOf(batch.getQuick(6)), "table does not exist [table=t]");
            } finally {
                Misc.freeObjList(batch);
                Misc.freeObjList(legacy);
            }
        });
    }

    @Test
    public void testCatalogueStatementsAndPostgresCataloguesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            for (String sql : new String[]{
                    "SELECT * FROM information_schema.tables()",
                    "SELECT * FROM information_schema.columns()",
                    "SELECT * FROM information_schema.questdb_columns()",
                    "SELECT * FROM information_schema.character_sets()",
                    "SELECT table_name, column_name FROM information_schema.columns() WHERE data_type = 'double precision'",
                    "SELECT * FROM pg_attribute()",
                    "SELECT * FROM pg_attrdef()",
                    "SELECT * FROM pg_namespace()",
                    "SELECT * FROM pg_catalog.pg_type()",
                    "SELECT * FROM pg_proc()",
                    "SELECT * FROM pg_database()",
                    "SELECT * FROM pg_extension()",
                    "SELECT * FROM pg_get_keywords()",
                    "SELECT * FROM pg_locks()",
                    "SELECT * FROM pg_catalog.pg_index()",
                    "SELECT * FROM pg_roles()",
                    "SELECT * FROM pg_description()",
                    "SELECT * FROM information_schema.table_constraints()",
                    "SELECT c.relname, a.attname FROM pg_class() c JOIN pg_attribute() a ON c.oid = a.attrelid ORDER BY 1, 2",
                    "SELECT * FROM keywords()",
                    "SELECT * FROM functions()",
                    "SELECT count() FROM functions() WHERE type = 'GROUP_BY'",
                    "SELECT * FROM table_storage()",
                    "SELECT table_name FROM writer_pool() ORDER BY table_name",
                    "SELECT tableName, rowCount, diskSize FROM table_storage() WHERE walEnabled",
                    "SELECT * FROM table_writer_metrics()",
                    "SELECT count() FROM memory_metrics()",
                    "SELECT * FROM export_activity()",
                    "SELECT * FROM checkpoint_status()",
                    "SELECT * FROM import_files()",
                    "SELECT * FROM export_files()",
                    "SHOW server_version",
                    "SHOW server_version_num",
                    "SHOW TIME ZONE",
                    "SHOW search_path",
                    "SHOW datestyle",
                    "SHOW max_identifier_length",
                    "SHOW standard_conforming_strings",
                    "SHOW TRANSACTION ISOLATION LEVEL",
                    "SHOW transaction_isolation",
                    "SHOW default_transaction_read_only"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // the executions must not overlap: each lists the running queries, and the cursors of the parameters share
            // one iterator of the server's configuration
            for (String sql : new String[]{
                    "SELECT query FROM query_activity()",
                    "SHOW PARAMETERS",
                    "SELECT property_path, value FROM (SHOW PARAMETERS) WHERE property_path = 'cairo.commit.lag'"
            }) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                assertBatch(sql, expected.toString(), null);
            }
            assertBatch("SELECT query FROM query_activity()", "query\nSELECT query FROM query_activity()\n", null);
        });
    }

    @Test
    public void testCatalogueStatementsAndPostgresCataloguesPlan() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            // the source copies only the columns of the query
            assertExplain("SELECT table_name FROM information_schema.tables()", """
                    ------------------------------------------------------------
                    | Id | Operation     | Table                     | Workers |
                    ------------------------------------------------------------
                    |  0 | Function Scan | information_schema.tables |       1 |
                    ------------------------------------------------------------
                    """);
            assertExplain("SELECT * FROM information_schema.questdb_columns()", """
                    ---------------------------------------------------------------------
                    | Id | Operation     | Table                              | Workers |
                    ---------------------------------------------------------------------
                    |  0 | Function Scan | information_schema.questdb_columns |       1 |
                    ---------------------------------------------------------------------
                    """);
            assertExplain("SELECT * FROM pg_catalog.pg_namespace()", """
                    -----------------------------------------------
                    | Id | Operation     | Table        | Workers |
                    -----------------------------------------------
                    |  0 | Function Scan | pg_namespace |       1 |
                    -----------------------------------------------
                    """);
            assertExplain("SELECT * FROM pg_catalog.pg_index()", """
                    -------------------------------------------
                    | Id | Operation     | Table    | Workers |
                    -------------------------------------------
                    |  0 | Function Scan | pg_index |       1 |
                    -------------------------------------------
                    """);
            assertExplain("SELECT count() FROM query_activity()", """
                    ---------------------------------------------------
                    | Id | Operation       | Table          | Workers |
                    ---------------------------------------------------
                    |  0 | Group By        |                |       1 |
                    |  1 | └─Function Scan | query_activity |       1 |
                    ---------------------------------------------------
                    
                      0 - values: [count()]
                    """);
            assertExplain("SELECT * FROM reader_pool()", """
                    ----------------------------------------------
                    | Id | Operation     | Table       | Workers |
                    ----------------------------------------------
                    |  0 | Function Scan | reader_pool |       1 |
                    ----------------------------------------------
                    """);
            assertExplain("SHOW PARAMETERS", """
                    --------------------------------------------------
                    | Id | Operation     | Table           | Workers |
                    --------------------------------------------------
                    |  0 | Function Scan | show_parameters |       1 |
                    --------------------------------------------------
                    """);
            assertExplain("SHOW TIME ZONE", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | show  |       1 |
                    ----------------------------------------
                    
                      0 - parameter: TimeZone
                    """);
            assertExplain("SHOW TRANSACTION ISOLATION LEVEL", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | show  |       1 |
                    ----------------------------------------
                    
                      0 - parameter: transaction_isolation
                    """);
        });
    }

    @Test
    public void testCatalogueVisibilityIsDecidedPerExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE secret (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE open (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT * FROM table_partitions('secret')",
                    "SHOW COLUMNS FROM secret",
                    "SELECT table_name FROM all_tables()",
                    "SELECT table_name FROM tables()"
            };
            // a factory compiled for one principal can be reused for another through the select caches
            try (SqlExecutionContext hiding = new SqlExecutionContextImpl(engine, 0).with(new AllowAllSecurityContext() {
                @Override
                public boolean isTableVisible(TableToken tableToken) {
                    return !Chars.startsWithIgnoreCase(tableToken.getTableName(), "secret");
                }

                @Override
                protected SecurityContext newPrincipalContext(CharSequence principal) {
                    return this;
                }
            })) {
                for (String sql : queries) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory legacy = select(sql)) {
                            final String hidden = outcome(legacy, hiding);
                            Assert.assertFalse(sql, hidden.contains("secret\n"));
                            Assert.assertEquals(sql, hidden, outcome(batch, hiding));
                            Assert.assertEquals(sql, outcome(legacy, sqlExecutionContext), outcome(batch, sqlExecutionContext));
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(queries[0])) {
                    TestUtils.assertEquals("table does not exist [table=secret]", outcome(batch, hiding));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testCellErrorNeverHoldsAFailedWalWait() throws Exception {
        // a wait that ends because its table is suspended or its engine closes fails the wait, not the value of the row:
        // the batch ends at the row that waits, and a consumer that keeps the row without reading its value fails
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("suspended")).setSuspended(ErrorTag.NONE, "test");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE j AS (SELECT x v FROM long_sequence(10))");
            final String suspended = "table is suspended [tableName=suspended]";
            // v = 4 waits for a transaction the suspended table never applies
            final String waits = "(SELECT v, CASE WHEN v = 4 THEN wait_wal_table('suspended', 5) END b FROM w)";
            assertRowsBeforeErrorOnBothEngines("SELECT v, b FROM " + waits, "1\tfalse\n2\tfalse\n3\tfalse\n", suspended);
            // a window, a sort over a union and a join keep every row: legacy reads each value it keeps
            for (String sql : new String[]{
                    "SELECT v, b, row_number() OVER () rn FROM " + waits + " ORDER BY v DESC LIMIT 1",
                    "SELECT v, b FROM (SELECT * FROM " + waits + " UNION ALL SELECT 0 v, true b FROM long_sequence(1)) ORDER BY v DESC LIMIT 1",
                    "SELECT q.v, q.b FROM " + waits + " q JOIN j ON (v) ORDER BY q.v DESC LIMIT 1"
            }) {
                assertBatchFailsLikeLegacy(sql, suspended);
            }
            // a Top K over a scan computes the projection of the rows it emits only, as legacy reads the top row's
            // value only, so neither waits for the row that waits
            final String top = "SELECT v, b FROM " + waits + " ORDER BY v DESC LIMIT 1";
            final StringSink legacy = new StringSink();
            printSql(top, legacy);
            TestUtils.assertEquals("v\tb\n10\tfalse\n", legacy);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink batch = new StringSink();
                printSql(top, batch);
                TestUtils.assertEquals(legacy, batch);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the cursor raises the failure in place of the row, not where the row's value is read
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v, b FROM " + waits); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (int v = 1; v <= 3; v++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(v, cursor.getRecord().getLong(0));
                }
                TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), suspended);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // by contrast a value of v = 4 that fails, a Cairo error or a cast, is an error of its cell, which the Top K
            // never reads; these run last, as the assertion clears the engine and with it the suspension
            for (String value : new String[]{"dim_length(ARRAY[1.0, 2.0], CASE WHEN v = 4 THEN 2 ELSE 1 END)", "CASE WHEN v = 4 THEN 'x' ELSE '1' END::INT"}) {
                assertBatchMatchesLegacy("SELECT v, b FROM (SELECT v, " + value + " b FROM w) ORDER BY v DESC LIMIT 1");
            }
        });
        assertMemoryLeak(() -> {
            // an engine that closes ends the wait of a pending row, which the cursor resumes: the engine of its own keeps
            // the shared one open, and a source without drivers leaves the wait to the cursor's caller
            try (CairoEngine db = new CairoEngine(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()));
                 SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                db.execute("INSERT INTO waiting VALUES (1)", context);
                context.setQueryEngine(QueryEngine.BATCH);
                final AtomicReference<TaskWait> pending = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(pending::set);
                try (RecordCursorFactory factory = db.select("SELECT x, CASE WHEN x = 4 THEN wait_wal_table('waiting') END b FROM long_sequence(10)", context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    for (int v = 1; v <= 3; v++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                    }
                    Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                    final AtomicInteger wakes = new AtomicInteger();
                    pending.get().arm(wakes::incrementAndGet);
                    db.signalClose();
                    Assert.assertEquals(1, wakes.get());
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(),
                            "wait_wal_table aborted, connection closing [tableName=waiting]");
                } finally {
                    TaskWait.enter(previous);
                }
            }
        });
    }

    @Test
    public void testCellErrorProjectionsKeepFailingCellsPerRow() throws Exception {
        // DECIMAL(76, 4) holds 72 integer digits: the sum of key a passes the largest value and fails when it is read
        final String big = "4" + "0".repeat(71) + ".0000m";
        final String overflow = "sum aggregation failed: an overflow occurred";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ds (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ds VALUES ('a', " + big + ", '1970-01-01T00'), ('a', " + big + ", '1970-01-01T01'), ('a', " + big + ", '1970-01-01T02'),"
                    + " ('b', 1.5m, '1970-01-01T03'), ('c', 2.5m, '1970-01-01T04'), ('d', -1.0m, '1970-01-01T05')");
            execute("CREATE TABLE j (k SYMBOL, w INT)");
            execute("INSERT INTO j VALUES ('a', 1), ('b', 2), ('d', 4)");
            final String groups = "(SELECT k, sum(v) s, count() n FROM ds GROUP BY k)";
            final String text = "(SELECT k, s::VARCHAR t, n FROM " + groups + ")";
            // the sort reads the keys of every row and the projected values of the row it emits
            assertBatch("SELECT k, sum(v)::VARCHAR s FROM ds GROUP BY k ORDER BY k DESC LIMIT 1", "k\ts\nd\t-1.0000\n", null);
            assertBatch("SELECT k, s * 2 t, s::DOUBLE + 1 u, s > 0 p FROM " + groups + " ORDER BY k DESC LIMIT 1",
                    "k\tt\tu\tp\nd\t-2.0000\t0.0\tfalse\n", null);
            for (String projection : new String[]{
                    // arithmetic and casts
                    "s::VARCHAR t", "s::STRING t", "s::DOUBLE t", "s::LONG t", "s * 2 t", "s + 1 t", "s - s t", "s::DOUBLE * 2 t", "-s t",
                    // comparisons and function calls
                    "s > 0 t", "s = 1.5m t", "s IS NULL t", "abs(s) t", "round(s, 1) t", "length(s::VARCHAR) t", "concat(s::VARCHAR, 'x') t",
                    "coalesce(s, 0) t",
                    // CASE: a condition that reads the cell fails the row's value, a branch it does not take reads nothing
                    "CASE WHEN s > 0 THEN 1 ELSE 0 END t", "CASE WHEN k = 'a' THEN NULL ELSE s END t", "CASE WHEN k = 'a' THEN 0 ELSE s::DOUBLE END t",
                    "CASE WHEN k <> 'a' THEN s::VARCHAR END t",
                    // a bind variable, and a column that reads an earlier column
                    "s * $1 t", "s::VARCHAR t, concat(t, 'y') u",
                    // a value that fails in the projection itself
                    "CASE WHEN k = 'a' THEN 'x' ELSE '1' END::INT t"
            }) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 3);
                for (String order : new String[]{" ORDER BY k DESC LIMIT 1", " ORDER BY k LIMIT 1, 3", " ORDER BY n, k DESC LIMIT 3"}) {
                    assertBatchMatchesLegacy("SELECT k, " + projection + " FROM " + groups + order);
                }
                // a CASE that does not read the failing cell of a returns every row
                if (projection.endsWith("::INT t")) {
                    assertBatchFailsLikeLegacy("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1", "inconvertible value: x [CHAR -> INT]");
                } else if (!projection.startsWith("CASE WHEN k")) {
                    assertBatchFailsLikeLegacy("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1", overflow);
                }
            }
            // a kernel that cannot fail reads a column whose cell failed in a projection below a sort
            final String failedInt = "SELECT k, i + 1 u FROM (SELECT k, CASE WHEN k = 'a' THEN 'x' ELSE '1' END::INT i FROM " + groups + " ORDER BY k)";
            assertBatch(failedInt + " ORDER BY k DESC LIMIT 1", "k\tu\nd\t2\n", null);
            assertBatchMatchesLegacy(failedInt + " ORDER BY k DESC LIMIT 1");
            assertBatchFailsLikeLegacy(failedInt + " ORDER BY k LIMIT 1", "inconvertible value: x [CHAR -> INT]");
            assertRowsBeforeErrorOnBothEngines("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k DESC", "d\t-1.0000\nc\t2.5000\nb\t1.5000\n", overflow);
            assertBatchMatchesLegacy("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k LIMIT -3");
            assertBatchFailsLikeLegacy("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k DESC LIMIT -1", overflow);
            // a filter raises the error of a cell it reads to decide, and only then
            assertBatchFailsLikeLegacy("SELECT k, s FROM " + groups + " WHERE s > 0", overflow);
            assertBatchFailsLikeLegacy("SELECT k, t FROM " + text + " WHERE t IS NOT NULL", overflow);
            assertBatchMatchesLegacy("SELECT k, s FROM " + groups + " WHERE k <> 'a' AND s > 0 ORDER BY k");
            assertBatchMatchesLegacy("SELECT * FROM " + text + " WHERE k <> 'a' ORDER BY k");
            assertBatchMatchesLegacy("SELECT * FROM " + text + " WHERE n < 3 ORDER BY k");
            // an aggregate raises the error of a cell it reads as a key or an argument
            assertBatchMatchesLegacy("SELECT n, count() c FROM " + text + " GROUP BY n ORDER BY n");
            assertBatchMatchesLegacy("SELECT k, max(t) m FROM " + text + " WHERE k <> 'a' GROUP BY k ORDER BY k");
            assertBatchFailsLikeLegacy("SELECT t, count() c FROM " + text + " GROUP BY t ORDER BY t", overflow);
            assertBatchFailsLikeLegacy("SELECT n, max(t) m FROM " + text + " GROUP BY n ORDER BY n", overflow);
            // a join keeps the error with the payload of either side and raises it when it reads a key
            assertBatchMatchesLegacy("SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON (k) WHERE j.w > 1 ORDER BY g.k");
            assertBatchMatchesLegacy("SELECT j.k, g.t, j.w FROM j JOIN " + text + " g ON (k) WHERE j.w > 1 ORDER BY j.k");
            assertBatchMatchesLegacy("SELECT j.k, g.t, j.w FROM j LEFT JOIN " + text + " g ON (k) WHERE j.w > 1 ORDER BY j.k");
            assertBatchMatchesLegacy("SELECT g.k, g.t FROM " + text + " g CROSS JOIN j WHERE j.w = 4 AND g.k = 'b'");
            // a projection whose column reads an earlier column of it evaluates as a level of its own
            assertBatchMatchesLegacy("SELECT g.k, g.u, j.w FROM (SELECT k, s::VARCHAR t, concat(t, 'y') u FROM " + groups + ") g JOIN j ON (k) WHERE j.w > 1 ORDER BY g.k");
            assertBatchFailsLikeLegacy("SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON g.t = j.w::VARCHAR ORDER BY g.k", overflow);
            // legacy's sort over an input without random access reads every value it keeps: the batch sort reads the
            // values of the rows it emits only, by the read-time rule
            for (String sql : new String[]{
                    "SELECT k, t FROM (SELECT k, t FROM " + text + " UNION ALL SELECT 'z' k, '1' t FROM long_sequence(1)) ORDER BY k DESC LIMIT 1",
                    // the projection that casts a branch's column to the type of the union reads the failing cell
                    "SELECT k, t FROM (SELECT k, CAST(s AS FLOAT) t FROM " + groups + " UNION ALL SELECT 'z' k, 1.0 t FROM long_sequence(1)) ORDER BY k DESC LIMIT 1",
                    // an order-sensitive projection, which computes a value when an operation above it reads it, and its filter
                    "SELECT k, t FROM (SELECT * FROM (SELECT k, s::DOUBLE t, rnd_int(1, 2, 0) * 0 r FROM " + groups + ") WHERE r = 0"
                            + " UNION ALL SELECT 'z' k, 1.0 t, 0 r FROM long_sequence(1)) ORDER BY k DESC LIMIT 1"
            }) {
                TestUtils.assertContains(failure(sql), overflow);
                final boolean isNumeric = sql.contains("DOUBLE") || sql.contains("FLOAT");
                assertBatch(sql, isNumeric ? "k\tt\nz\t1.0\n" : "k\tt\nz\t1\n", null);
                // a sort that emits a range copies the rows it keeps
                final String range = sql.replace("LIMIT 1", "LIMIT 1, 3");
                TestUtils.assertContains(failure(range), overflow);
                assertBatch(range, isNumeric ? "k\tt\nd\t-1.0\nc\t2.5\n" : "k\tt\nd\t-1.0000\nc\t2.5000\n", null);
            }
            final String joined = "SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON (k) ORDER BY g.k DESC LIMIT 1";
            TestUtils.assertContains(failure(joined), overflow);
            assertBatch(joined, "k\tt\tw\nd\t-1.0000\t4\n", null);
            final String windowed = "SELECT k, t, row_number() OVER () rn FROM " + text + " ORDER BY k DESC LIMIT 1";
            TestUtils.assertContains(failure(windowed), overflow);
            assertBatch(windowed, "k\tt\trn\nd\t-1.0000\t4\n", null);
            // a projection with a volatile value computes its rows one by one, each left to right
            final String volatileRows = "SELECT k, s::VARCHAR t, rnd_int(1, 2, 0) * 0 r FROM " + groups + " ORDER BY k DESC LIMIT 1";
            TestUtils.assertContains(failure(volatileRows), overflow);
            assertBatch(volatileRows, "k\tt\tr\nd\t-1.0000\t0\n", null);
            // a time series join copies the slave rows it may match, and their values when it reads them: the value of
            // the slave row of time 2 fails, and no master row matches that row
            execute("CREATE TABLE am (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO am VALUES ('a', 1), ('a', 4), ('b', 5)");
            execute("CREATE TABLE asl (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO asl VALUES ('a', 1, 1), ('a', 2, 2), ('a', 3, 3), ('b', 2, 4)");
            final String slave = "(SELECT k, CASE WHEN x = 2 THEN 'x' ELSE '1' END::INT i, ts FROM asl)";
            assertBatch("SELECT am.k, am.ts, s.i FROM am ASOF JOIN " + slave + " s ON (k) WHERE am.k = 'a'",
                    "k\tts\ti\na\t1970-01-01T00:00:00.000001Z\t1\na\t1970-01-01T00:00:00.000004Z\t1\n", "ts");
            assertBatchMatchesLegacy("SELECT am.k, am.ts, s.i FROM am ASOF JOIN " + slave + " s ON (k) WHERE am.k = 'a'");
            assertBatchFailsLikeLegacy("SELECT am.k, am.ts, s.i FROM am ASOF JOIN " + slave + " s ON (k)", "inconvertible value: x [CHAR -> INT]");
        });
        runParallel(4, (engine, compiler, context) -> {
            // a projection in the drivers: a value of the projection fails in one row, an input cell fails in another
            engine.execute("CREATE TABLE p (x LONG, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the sum of key 1 adds three of the large values and fails
            engine.execute("INSERT INTO p SELECT x, CASE WHEN x IN (1, 30_001, 60_001) THEN " + big + " ELSE x::DECIMAL(76, 4) END,"
                    + " (x * 1_000_000L)::TIMESTAMP FROM long_sequence(100_000)", context);
            final String values = "SELECT x, CASE WHEN x = 70_000 THEN 'x' ELSE '1' END::INT i, x::VARCHAR || 'v' t FROM p";
            for (String sql : new String[]{
                    values + " ORDER BY x DESC LIMIT 3",
                    values + " ORDER BY x LIMIT 69_996, 69_999",
                    "SELECT * FROM (" + values + ") WHERE x <> 70_000 AND i = 1 ORDER BY x LIMIT 69_997, 69_999",
                    "SELECT k, s::VARCHAR t, s * 2 u FROM (SELECT x % 30_000 k, sum(v) s FROM p GROUP BY k) ORDER BY k DESC LIMIT 4",
                    "SELECT k, s::VARCHAR t FROM (SELECT x % 30_000 k, sum(v) s FROM p GROUP BY k) WHERE k <> 1 ORDER BY k LIMIT 3",
                    "SELECT count() c, count(t) n FROM (SELECT x, i, t FROM (" + values + ") WHERE x <> 70_000)"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testComparisonKeepsOperandErrorOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bad_times (a TIMESTAMP, b TIMESTAMP)");
            execute("INSERT INTO bad_times VALUES ('2300-01-01', '2400-01-01')");
            for (String op : new String[]{"<", ">", "<=", ">="}) {
                String sql = "SELECT a FROM bad_times WHERE (a::timestamp_ns)::long " + op + " (b::timestamp_ns)::long";
                try (RecordCursorFactory legacy = select(sql)) {
                    final String expected = failureOf(legacy);
                    Assert.assertNotNull(expected);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        Assert.assertEquals(sql, expected, failureOf(batch));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testComputedNarrowValuesWidenLikeLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE nt AS (SELECT
                        CASE x % 5 WHEN 0 THEN -128 WHEN 1 THEN -127 WHEN 2 THEN 127 WHEN 3 THEN -5 ELSE 0 END::BYTE b,
                        CASE x % 5 WHEN 0 THEN -32_768 WHEN 1 THEN -32_767 WHEN 2 THEN 32_767 WHEN 3 THEN -5 ELSE 0 END::SHORT s,
                        (48 + x % 10)::SHORT d,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN -2_147_483_647 WHEN 2 THEN 2_147_483_647 WHEN 3 THEN -5 ELSE 0 END::INT i,
                        CAST(CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN -3.4028235E38 WHEN 2 THEN 3.4028235E38 WHEN 3 THEN -5.5 ELSE 0 END AS FLOAT) f,
                        CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '0.0.0.1' WHEN 2 THEN '255.255.255.255' WHEN 3 THEN '10.0.0.5' ELSE '128.0.0.0' END::IPv4 ip,
                        x::TIMESTAMP ts
                    FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            // a generated kernel of each narrow result type, BYTE, SHORT, CHAR, BOOLEAN, INT, FLOAT and IPv4, over more than one batch
            final String[] values = {"-b", "abs(b)", "-s", "abs(s)", "d::CHAR", "s > 0", "abs(i)", "i + 1", "-f", "ip & '255.255.255.0'::IPv4"};
            final String[] targets = {"BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP_NS", "DECIMAL(18, 2)"};
            for (String value : values) {
                for (String target : targets) {
                    // legacy has no BOOLEAN or IPv4 cast to DECIMAL, nor a DECIMAL(18, 2) for the largest FLOAT
                    if (!target.startsWith("DECIMAL") || !value.equals("s > 0") && !value.startsWith("ip") && !value.equals("-f")) {
                        assertBatchMatchesLegacy("SELECT (" + value + ")::" + target + " v FROM nt");
                    }
                }
            }
            assertBatchMatchesLegacy("SELECT k, count() c FROM (SELECT abs(s)::LONG k FROM nt) GROUP BY k ORDER BY k");
            assertBatchMatchesLegacy("SELECT (-b)::INT v, ts FROM nt ORDER BY v DESC, ts LIMIT 7");
        });
    }

    @Test
    public void testConditionalBranchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE branches (i INT, b BOOLEAN, c CHAR, s SYMBOL)");
            execute("INSERT INTO branches VALUES (1,true,'1','cat'),(2,false,'2','猫'),(3,true,'Ａ',null)");
            for (String type : new String[]{"boolean", "byte", "short", "char", "int", "long", "float4", "double", "date", "timestamp", "timestamp_ns"}) {
                final String a = "i::" + type;
                final String b = "(i+1)::" + type;
                assertBatchMatchesLegacy("SELECT case when i=1 then " + a + " else " + b + " end,"
                        + "coalesce(" + a + "," + b + "), case s when '猫' then " + a + " else " + b + " end FROM branches");
            }
            assertBatchMatchesLegacy("SELECT case i::long when 13 then 100 when 2 then 200 end, "
                    + "case i::byte when 1000 then 20 when 1 then 10 end, case s when null then 20 when '猫' then 10 end FROM branches");
            assertSameRandomResult("SELECT case rnd_int(1,3,0) when 1 then rnd_int() when 2 then rnd_int() else 3 end, rnd_int() FROM branches");
            final String negative = "SELECT case (i-2) when -1 then 7 else 8 end i, "
                    + "case (i-2)::long when -1 then 7 else 8 end l, case (i-2)::timestamp when -1 then 7 else 8 end t FROM branches";
            final String expectedKeys = "i\tl\tt\n7\t7\t7\n8\t8\t8\n8\t8\t8\n";
            try (RecordCursorFactory legacy = select(negative)) {
                assertFactory(expectedKeys, legacy);
            }
            assertBatch(negative, expectedKeys, null);
            assertBatchFailsLikeLegacy("SELECT case i when -1 then 7 when -1 then 8 end FROM branches", "duplicate branch");
            bindVariableService.setBoolean(0, false);
            final String query = "SELECT i, case when $1 and i=3 then c::int else i end v FROM branches";
            try (RecordCursorFactory legacy = select(query)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query)) {
                    Assert.assertEquals(outcome(legacy), outcome(batch));
                    bindVariableService.setBoolean(0, true);
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    printRowsBeforeError(legacy, expected);
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals(expected, actual);
                    bindVariableService.setBoolean(0, false);
                    Assert.assertEquals(outcome(legacy), outcome(batch));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            bindVariableService.setChar(1, 'Ａ');
            for (String sql : new String[]{"SELECT case when i=0 then $2::int else i end FROM branches",
                    "SELECT coalesce(i, $2::int) FROM branches", "SELECT case b when true then i when false then 0 else $2::int end FROM branches"}) {
                try (RecordCursorFactory legacy = select(sql)) {
                    final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        Assert.assertEquals(sql, failureOf(legacy), failureOf(batch));
                        bindVariableService.setChar(1, '1');
                        Assert.assertEquals(sql, outcome(legacy), outcome(batch));
                        bindVariableService.setChar(1, 'Ａ');
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine2);
                    }
                }
            }
        });
    }

    @Test
    public void testConditionalNullKeyWithWideValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table nullable_keys (a int, ts timestamp)");
            execute("insert into nullable_keys values (1, 60000000), (null, 120000000), (3, 180000000)");
            assertBatchMatchesLegacy("select a is null, case when a is null then 1 else 2 end, case a when null then 1 else 2 end from nullable_keys");
            assertBatchMatchesLegacy("select case when a is null then null else interval(ts,ts) end from nullable_keys");
        });
    }

    @Test
    public void testConstantFiltersGateTheirInput() throws Exception {
        assertMemoryLeak(() -> {
            final boolean[] isUnreadable = {false};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    return isUnreadable[0] && Utf8s.endsWithAscii(name, "poisoned.d");
                }
            };
            execute("CREATE TABLE gated AS (SELECT x poisoned, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE lp (k INT, g INT)");
            execute("INSERT INTO lp VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE lb (k INT, w INT)");
            execute("INSERT INTO lb VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t1 (k INT)");
            execute("INSERT INTO t1 VALUES (1), (2), (3)");
            execute("CREATE TABLE t3 (k INT, v INT)");
            execute("INSERT INTO t3 VALUES (1, 10), (1, 20), (2, 30)");
            bindVariableService.clear();
            bindVariableService.setBoolean("flag", false);
            assertExplain("SELECT poisoned FROM gated WHERE :flag", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |* 0 | Filter       |       |       1 |
                    |  1 | └─Table Scan | gated |       1 |
                    ---------------------------------------
                    
                      0 - filter: :flag
                    """);
            assertExplain("(FORMAT ALL) SELECT * FROM (SELECT k, k * 2 m FROM lp) WHERE :flag", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Filter       |       |       1 |
                    |  2 |   └─Table Scan | lp    |       1 |
                    -----------------------------------------
                    
                      0 - columns: [k, k * 2 AS m]
                          output: [k INT, m INT]
                      1 - filter: :flag
                          output: [k INT]
                      2 - output: [k INT]
                    """);
            assertExplain("SELECT poisoned FROM gated WHERE 1 = 2", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Empty Scan | gated |       1 |
                    -------------------------------------
                    """);

            // a false gate opens no partition of the table
            engine.releaseAllReaders();
            isUnreadable[0] = true;
            assertBatch("SELECT poisoned FROM gated WHERE :flag", "poisoned\n", null);
            assertBatch("SELECT poisoned FROM gated WHERE 1 = 2", "poisoned\n", null);
            bindVariableService.setBoolean("flag", true);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.assertContains(failure("SELECT poisoned FROM gated WHERE :flag"), "poisoned.d");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            isUnreadable[0] = false;

            // a false gate over another input runs none of it
            bindVariableService.setBoolean("flag", false);
            assertRowsEvaluated("SELECT k FROM (SELECT k FROM lp WHERE test_latched_counter() LIMIT 10) WHERE :flag", "k\n", 0);
            assertRowsEvaluated("SELECT k FROM (SELECT k FROM lp WHERE test_latched_counter() LIMIT 10) WHERE 1 = 2", "k\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k WHERE :flag", "k\tw\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k WHERE 1 = 2", "k\tw\n", 0);
            bindVariableService.setBoolean("flag", true);
            assertRowsEvaluated("SELECT k FROM (SELECT k FROM lp WHERE test_latched_counter() LIMIT 10) WHERE :flag", "k\n1\n2\n", 2);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k WHERE :flag", "k\tw\n1\t10\n2\t20\n", 2);

            for (boolean flag : new boolean[]{false, true}) {
                bindVariableService.setBoolean("flag", flag);
                assertBatchMatchesLegacy("SELECT poisoned FROM gated WHERE :flag");
                assertBatchMatchesLegacy("SELECT poisoned, ts FROM gated WHERE :flag AND now() > '2000-01-01'");
                assertBatchMatchesLegacy("SELECT * FROM (SELECT k, k * 2 m FROM lp) WHERE :flag");
                assertSameRandomResult("SELECT * FROM (SELECT k, rnd_int() r FROM lp) WHERE :flag");
                assertBatchMatchesLegacy("SELECT k FROM (SELECT k FROM lp LIMIT 10) WHERE :flag");
                assertBatchMatchesLegacy("SELECT lp.k, lb.w FROM lp JOIN lb ON lp.k = lb.k WHERE :flag");
                assertBatchMatchesLegacy("SELECT lp.k, lb.w FROM lp CROSS JOIN lb WHERE :flag");
            }
            assertBatchMatchesLegacy("SELECT poisoned FROM gated WHERE (SELECT max(k) FROM lp) > 1");
            assertBatchMatchesLegacy("SELECT poisoned FROM gated WHERE (SELECT max(k) FROM lp) > 2");

            // the gate evaluates once per opening, and a reused factory sees each binding
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT poisoned FROM gated WHERE :flag")) {
                for (boolean flag : new boolean[]{false, true, false}) {
                    bindVariableService.setBoolean("flag", flag);
                    assertFactory(flag ? "poisoned\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n" : "poisoned\n", factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }

            // the gate's own failure fails the query when it opens, before any row
            final String lateral = "SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t3 WHERE t3.k = t1.k ORDER BY v LIMIT :lim) l ORDER BY t1.k, l.v";
            bindVariableService.setLong("lim", -1);
            assertBatchFailsLikeLegacy(lateral, "negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
            bindVariableService.setLong("lim", 1);
            assertBatchMatchesLegacy(lateral);
        });
    }

    @Test
    public void testConversionsMatchLegacyForEveryValueClass() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE conv (b BYTE, s SHORT, i INT, l LONG, f FLOAT, dd DOUBLE, d DATE)");
            execute("""
                    INSERT INTO conv VALUES
                    (0, 0, null, null, null, null, null),
                    (-128, -32_768, -2_147_483_647, -9_223_372_036_854_775_807L, CAST(-(2.0 - power(2.0, -23)) * power(2.0, 127) AS FLOAT), -power(10.0, 400), -62_135_596_800_000),
                    (-1, -1, -1, -1, -0.0, -0.0, -1),
                    (1, 1, 1, 1, CAST(power(2.0, -149) AS FLOAT), 4.9E-324, 1),
                    (127, 32_767, 2_147_483_647, 9_223_372_036_854_775_807L, CAST((2.0 - power(2.0, -23)) * power(2.0, 127) AS FLOAT), power(10.0, 400), 253_402_300_799_999),
                    (5, 300, 16_777_217, 9_007_199_254_740_993L, 1.5, 2.5, 0)
                    """);
            assertBatchMatchesLegacy("""
                    SELECT i::long a, CAST(i AS FLOAT) b, i::double c, CAST(l AS FLOAT) e, l::double g, f::double h, s::char k, CAST(b AS FLOAT) m, s::double n,
                    d::timestamp p, d::double q, i + 0L r, i * 1.0 t, l * 1.0 u, f * 1.0 v, s + 0L w, b * 1.0 x, CAST(dd AS FLOAT) y FROM conv
                    """);
            assertBatchMatchesLegacy("""
                    SELECT 2_147_483_647::long a, CAST(-2_147_483_647 AS FLOAT) b, 16_777_217::double c, 9_007_199_254_740_993L::double e,
                    CAST(9_007_199_254_740_993L AS FLOAT) g, CAST(-0.0 AS FLOAT)::double h, 300::short::char k, null::int::long m, null::int::double n
                    FROM long_sequence(1)
                    """);
            assertBatchMatchesLegacy("SELECT i[1] a, i[i] b FROM conv");
            final String parameters = "SELECT $1::long a, CAST($1 AS FLOAT) b, $1::double c, $1 + 0L e, $1 * 1.0 g FROM long_sequence(1)";
            for (int value : new int[]{Numbers.INT_NULL, Integer.MIN_VALUE + 1, -1, 0, 1, 16_777_217, Integer.MAX_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setInt(0, value);
                assertBatchMatchesLegacy(parameters);
            }
            for (long value : new long[]{Numbers.LONG_NULL, Long.MIN_VALUE + 1, -1, 0, 9_007_199_254_740_993L, Long.MAX_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setLong(0, value);
                assertBatchMatchesLegacy("SELECT CAST($1 AS FLOAT) a, $1::double b, $1 * 1.0 c FROM long_sequence(1)");
            }
            for (float value : new float[]{Float.NaN, Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -0.0f, Float.MIN_VALUE, Float.MAX_VALUE, Float.POSITIVE_INFINITY}) {
                bindVariableService.clear();
                bindVariableService.setFloat(0, value);
                assertBatchMatchesLegacy("SELECT $1::double a, $1 * 1.0 b FROM long_sequence(1)");
            }
        });
    }

    /**
     * The days of today() and its like are those of the statement, so any driver may compare with them.
     */
    @Test
    public void testDaysOfTheStatementFilterInDrivers() throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor("2024-01-03T10:00:00.000000Z"));
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 4_000_000) ts FROM long_sequence(120_000))", context);
            for (String predicate : new String[]{
                    "ts IN today() OR ts IN tomorrow() OR ts IN yesterday()",
                    "ts IN yesterday() OR x % 11 = 3",
                    "NOT ts IN today() AND x % 3 = 0",
            }) {
                final String query = "SELECT x FROM t WHERE " + predicate;
                final StringSink plan = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "EXPLAIN " + query, plan);
                assertRunsInDrivers(plan.toString(), 4, "Ordered Gather");
                TestUtils.assertEquals(query, printRows(compiler, context, query, QueryEngine.LEGACY), printRows(compiler, context, query, QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testDoubleComparisonBoundariesByOperation() throws Exception {
        assertMemoryLeak(() -> {
            final double b = 0.75 * Numbers.DOUBLE_TOLERANCE;
            final double c = 1.5 * Numbers.DOUBLE_TOLERANCE;
            execute("create table boundary (id int, d double, rhs double)");
            execute("insert into boundary values (3," + c + ",0.0),(1,0.0," + b + "),(2," + b + "," + c + "),(4,0.0,0.0)");
            final String[][] cases = {
                    {"select id, d=rhs eq from boundary order by id", "id\teq\n1\ttrue\n2\ttrue\n3\tfalse\n4\ttrue\n"},
                    {"select id from boundary where d=rhs order by id", "id\n1\n2\n4\n"},
                    {"select min(id) i,count() n from boundary group by d order by i", "i\tn\n1\t2\n2\t1\n3\t1\n"},
                    {"select count() n from (select distinct d from boundary)", "n\n3\n"},
                    {"select count() n from (select d from boundary union select rhs from boundary)", "n\n3\n"},
                    {"select count() n from (select d from boundary except select d from boundary where id=1)", "n\n2\n"},
                    {"select l.id a,r.id b from boundary l join boundary r on l.d=r.d order by a,b",
                            "a\tb\n1\t1\n1\t4\n2\t2\n3\t3\n4\t1\n4\t4\n"},
                    {"select id from boundary order by d,id", "id\n1\n4\n2\n3\n"}
            };
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final int savedJit = sqlExecutionContext.getJitMode();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        sqlExecutionContext.setJitMode(jit);
                        for (String[] test : cases) {
                            try (RecordCursorFactory f = select(test[0])) {
                                assertFactory(test[1], f);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJit);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testExecutionHooksBelongToTheirEngine() throws Exception {
        // the test hooks of an engine are told of its own work alone: another engine of the JVM generates and runs a
        // query whose sort keeps copies of computed texts, which neither the compile observer nor the copy observer of
        // the first engine sees, and the same query on the first engine tells both
        final String master = "CREATE TABLE hook_m AS (SELECT x id, (x % 10)::INT k, (x * 2_000_000)::TIMESTAMP ts FROM long_sequence(1_000))"
                + " TIMESTAMP(ts) PARTITION BY HOUR";
        final String slave = "CREATE TABLE hook_s AS (SELECT x id, (x % 10)::INT k, ('s' || x) s, (x * 2_000_000 - 1_000_000)::TIMESTAMP ts"
                + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR";
        final String sql = "SELECT m.id, s.s FROM hook_m m ASOF JOIN (SELECT k, s || '' s, ts FROM hook_s) s ON (k) ORDER BY m.k, m.id";
        assertMemoryLeak(() -> {
            final AtomicInteger generations = new AtomicInteger();
            final AtomicLong copied = new AtomicLong();
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            hooks.setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    generations.incrementAndGet();
                }
            });
            hooks.setRetainedCopyObserver(copied::addAndGet);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String expected;
                try (CairoEngine other = new CairoEngine(configuration);
                     SqlCompiler compiler = other.getSqlCompiler();
                     SqlExecutionContext context = TestUtils.createSqlExecutionCtx(other)) {
                    other.execute(master, context);
                    other.execute(slave, context);
                    try {
                        expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertEquals(0, generations.get());
                        Assert.assertEquals(0, copied.get());
                    } finally {
                        other.execute("DROP TABLE hook_m", context);
                        other.execute("DROP TABLE hook_s", context);
                    }
                }
                execute(master);
                execute(slave);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    TestUtils.assertEquals(expected, printRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                }
                Assert.assertEquals(1, generations.get());
                Assert.assertTrue(copied.get() > 0);
            } finally {
                hooks.setCompileObserver(null);
                hooks.setRetainedCopyObserver(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExecutionReportsItsFailureToEveryLaterPull() throws Exception {
        // the failure an execution meets, whichever pull of its cursor meets it, is the failure every later pull reports:
        // a cursor read row by row reads the rows before the filter's failing row, as legacy's cursor does, then fails,
        // and so does every later hasNext and a consumer of its batches; a consumer of the batches that meets the
        // failure first leaves it to a row reader too
        assertMemoryLeak(() -> {
            registerRowObserver(engine, "fail_at", n -> {
                if (n == 3_000) {
                    throw CairoException.nonCritical().put("filter fails at ").put(n);
                }
                return n;
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM long_sequence(5_000) WHERE fail_at(x) > 0")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (long x = 1; x < 3_000; x++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, cursor.getRecord().getLong(0));
                    }
                    for (int pull = 0; pull < 2; pull++) {
                        TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), "filter fails at 3000");
                    }
                    final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.FAILED, batches.poll());
                    TestUtils.assertContains(batches.getFailure().getMessage(), "filter fails at 3000");
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(cursor));
                    long rows = 0;
                    ResultBatch.Status status;
                    while ((status = batches.poll()) == ResultBatch.Status.READY) {
                        rows += batches.remaining();
                        batches.skip(batches.remaining());
                    }
                    Assert.assertEquals(ResultBatch.Status.FAILED, status);
                    Assert.assertEquals(2_999, rows);
                    TestUtils.assertContains(batches.getFailure().getMessage(), "filter fails at 3000");
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), "filter fails at 3000");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                engine.getFunctionFactoryCache().getFactories().remove("fail_at");
            }
        });
    }

    @Test
    public void testExpressionHygieneCallsAHostFunctionOncePerRow() throws Exception {
        // the engine calls a function of the server once for each row that reads it, whatever its argument reads, and once
        // for the execution when its arguments have one value for all rows
        final ReadProbe probe = new ReadProbe();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE count_reads_rows AS (SELECT x::INT i, ('s' || (x % 13))::VARCHAR s FROM long_sequence(10_000))");
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            try {
                final String[] queries = {
                        "SELECT count_reads(i) FROM count_reads_rows",
                        "SELECT count_reads(i + 1) FROM count_reads_rows",
                        "SELECT count_reads((i + 1) * 2 - i) FROM count_reads_rows",
                        "SELECT count_reads(i + 1) FROM count_reads_rows WHERE i % 2 = 1",
                        "SELECT count_reads(length(s) + 1) FROM count_reads_rows",
                        "SELECT count_reads($1 + 1) FROM count_reads_rows"
                };
                final long[] reads = {10_000, 10_000, 10_000, 5_000, 10_000, 1};
                bindVariableService.clear();
                bindVariableService.setInt(0, 41);
                for (int q = 0; q < queries.length; q++) {
                    final StringSink expected = new StringSink();
                    printSql(queries[q], expected);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(queries[q])) {
                        for (int pass = 0; pass < 2; pass++) {
                            probe.reads.set(0);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                            }
                            Assert.assertEquals(queries[q], reads[q], probe.reads.get());
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                factories.remove("count_reads");
            }
        });
    }

    @Test
    public void testExpressionHygieneProjectionConstantsWriteOneRowPerBatch() throws Exception {
        // a projection computes a constant of every value class once a batch, which every row of its column maps, and
        // a computed column for every row; a bind variable is computed once too, and a branch of a UNION writes the NULL
        // of a NULL column in the type of the union's column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hyg_constants AS (SELECT x, ('s' || x)::VARCHAR s FROM long_sequence(5_000))");
            bindVariableService.clear();
            bindVariableService.setLong(0, 42);
            final String sql = """
                    SELECT x, 7 i, 1.5 d, 'abc' str, 'v'::VARCHAR vc, 'k'::SYMBOL sym, '11111111-1111-1111-1111-111111111111'::UUID u,
                        0x01::LONG256 l, 12.34::DECIMAL(6, 2) dec, 12.34::DECIMAL(30, 2) wide, #sp052w g, ARRAY[1.0, 2.0] arr,
                        NULL::VARCHAR nv, $1 b, x + 1 y
                    FROM hyg_constants""";
            assertBatchMatchesLegacy(sql);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                int rows = 0;
                while (batch.ensureRows()) {
                    // x and x + 1 hold a value per row; the constants, columns 1 to 12, and the bind variable, column 13, one
                    for (int column = 0; column < 15; column++) {
                        final boolean isConstant = column >= 1 && column <= 13;
                        Assert.assertEquals("column " + column, isConstant, batch.denseColumn(column) == null);
                    }
                    rows += batch.remaining();
                    batch.skip(batch.remaining());
                }
                Assert.assertEquals(5_000, rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacyUnordered("SELECT x, NULL a, NULL b FROM hyg_constants UNION ALL SELECT x, s, x::DOUBLE FROM hyg_constants");
            assertBatchMatchesLegacyUnordered("SELECT x, NULL a FROM hyg_constants UNION ALL SELECT x, 'k'::SYMBOL FROM hyg_constants");
        });
    }

    @Test
    public void testExpressionPlumbDeclaredFailuresBecomeCellErrors() throws Exception {
        // row 3 of t fails each value below, which a family the compile declares fallible computes: a projection keeps
        // the failure in the cell of the row, which a consumer raises when it reads the cell, and only then, as legacy
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (SELECT x k,
                        CASE WHEN x = 3 THEN 'x' ELSE '7' END::CHAR c,
                        CASE WHEN x = 3 THEN 'x' ELSE '7' END::VARCHAR s,
                        CASE WHEN x = 3 THEN '3000-01-01' ELSE '2000-01-01' END::TIMESTAMP tm,
                        CASE WHEN x = 3 THEN rpad('9', 76, '9') ELSE '1' END::DECIMAL(76, 0) d,
                        CASE WHEN x = 3 THEN 100 ELSE x END::INT i,
                        CASE WHEN x = 3 THEN ARRAY[1.0] ELSE ARRAY[1.0, 2.0] END a,
                        ARRAY[3.0, 4.0] b,
                        timestamp_sequence('2024-01-01', 3_600_000) ts
                    FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String groups = "(SELECT k, first(c) c, first(s) s, first(tm) tm, first(d) d, first(i) i, first(a) a, first(b) b FROM t GROUP BY k)";
            // {value, a predicate over it, its value at rows 1 and 2, the error of row 3}
            final String[][] values = {
                    // conversions: a CHAR read as a digit, a microsecond timestamp read in nanoseconds, text read as a number
                    {"c + 1", "c + 1 > 0", "8\t8", "inconvertible value: x [CHAR -> INT]"},
                    {"c::INT", "c::INT > 0", "7\t7", "inconvertible value: x [CHAR -> INT]"},
                    {"tm::TIMESTAMP_NS", "tm::TIMESTAMP_NS > 0", "2000-01-01T00:00:00.000000000Z\t2000-01-01T00:00:00.000000000Z",
                            "inconvertible value: 32503680000000000 [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"s + 1", "s + 1 > 0", "8\t8", "inconvertible value: `x` [VARCHAR -> INT]"},
                    // operations: a decimal cast, decimal arithmetic, a decimal rescaled to its operand's scale, an array product
                    {"i::DECIMAL(2, 0)", "i::DECIMAL(2, 0) > 0m", "1\t2", "inconvertible value: 100 [INT -> DECIMAL(2,0)]"},
                    {"d + d", "d + d > 0m", "2\t2", "'+' operation failed: Overflow in addition: result exceeds maximum precision"},
                    // a rounding that lets the exception of the decimal through, which is a flyweight
                    {"round(d, CASE WHEN i = 100 THEN -76 ELSE 0 END)", "round(d, CASE WHEN i = 100 THEN -76 ELSE 0 END) > 0m", "1\t1",
                            "Overflow in division: resulting scale would exceed maximum (76)"},
                    {"greatest(d, 0.5m)", "greatest(d, 0.5m) > 0m", "1.0\t1.0",
                            "inconvertible value: 9999999999999999999999999999999999999999999999999999999999999999999999999999 [DECIMAL(76,0) -> DECIMAL(76,1)]"},
                    {"dot_product(a, b)", "dot_product(a, b) > 0", "11.0\t11.0", "arrays have different shapes [leftShape=[1], rightShape=[2]]"},
            };
            for (String[] value : values) {
                final String[] rows = value[2].split("\t");
                final String projection = "SELECT k, " + value[0] + " v FROM " + groups;
                // a sort that emits other rows reads no failed cell, and one that emits the row raises its error after the rows before it
                assertBatchMatchesLegacy(projection + " ORDER BY k LIMIT 2");
                assertBatchMatchesLegacy(projection + " ORDER BY k DESC LIMIT 2");
                assertRowsBeforeErrorOnBothEngines(projection + " ORDER BY k", "1\t" + rows[0] + "\n2\t" + rows[1] + "\n", value[3]);
                // a filter raises the error of a row it reads to decide
                assertBatchFailsLikeLegacy("SELECT k FROM t WHERE " + value[1], value[3]);
                // a sort by the value reads it for every row
                assertBatchFailsLikeLegacy("SELECT k FROM t ORDER BY " + value[0], value[3]);
            }
        });
    }

    @Test
    public void testExpressionRegisteredStateClosesOnEveryPath() throws Exception {
        // a part that a kernel registers lives with its expression: an execution that opens it releases it, and the
        // expression closes it when the compile fails after the part registered, after an open fails, and when the
        // plan closes
        assertMemoryLeak(() -> {
            execute("CREATE TABLE expression_parts AS (SELECT x v FROM long_sequence(3))");
            final ExpressionPartProbe probe = new ExpressionPartProbe();
            engine.getFunctionFactoryCache().getFactories().put(EXPRESSION_PART, new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT " + EXPRESSION_PART + "(v), " + EXPRESSION_PART + "(v + 1) FROM expression_parts";
                probe.isCompileFailing = true;
                final SqlException compileFailure = Assert.assertThrows(SqlException.class, () -> {
                    try (RecordCursorFactory factory = select(sql); RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected the compile to fail");
                    }
                });
                TestUtils.assertContains(compileFailure.getFlyweightMessage(), "part compile failed");
                Assert.assertTrue(probe.constructions > 0);
                Assert.assertEquals(probe.constructions, probe.closes);
                probe.isCompileFailing = false;
                try (RecordCursorFactory factory = select(sql)) {
                    probe.isOpenFailing = true;
                    final SqlException openFailure = Assert.assertThrows(SqlException.class, () -> {
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("expected the open to fail");
                        }
                    });
                    TestUtils.assertContains(openFailure.getFlyweightMessage(), "part open failed");
                    Assert.assertTrue(probe.opens > 0);
                    Assert.assertEquals(probe.opens, probe.releases);
                    probe.isOpenFailing = false;
                    for (int execution = 0; execution < 2; execution++) {
                        final int opens = probe.opens;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (long v = 1; v <= 3; v++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(v, cursor.getRecord().getLong(0));
                                Assert.assertEquals(v + 1, cursor.getRecord().getLong(1));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertTrue(probe.opens > opens);
                        Assert.assertEquals(probe.opens, probe.releases);
                    }
                    Assert.assertTrue(probe.closes < probe.constructions);
                }
                Assert.assertEquals(probe.constructions, probe.closes);
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove(EXPRESSION_PART);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExpressionRouteContractGuardFailsACallWithoutARoute() throws Exception {
        // a contract guard: each factory of the registry declares its batch route, see ScalarLoweringTest; one injected
        // from outside it without a route breaks the contract, which fails the batch compile of each call to it, in
        // a projection, a filter, an argument of a routed call and of an aggregate, while legacy evaluates it
        assertMemoryLeak(() -> {
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.LONG;
                }

                @Override
                public String getSignature() {
                    return "route_unknown(L)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                    final Function arg = args.getQuick(0);
                    return new LongFunction() {
                        @Override
                        public void close() {
                            arg.close();
                        }

                        @Override
                        public long getLong(Record rec) {
                            return arg.getLong(rec) * 10;
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                            arg.init(symbolTableSource, executionContext);
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("route_unknown", descriptors);
            try {
                final String[] queries = {
                        "SELECT x, route_unknown(x) d FROM long_sequence(3)",
                        "SELECT x FROM long_sequence(3) WHERE route_unknown(x) > 10",
                        "SELECT x, abs(route_unknown(x) - 25) d FROM long_sequence(3)",
                        "SELECT sum(route_unknown(x)) s FROM long_sequence(3)"
                };
                final String[] legacy = {"x\td\n1\t10\n2\t20\n3\t30\n", "x\n2\n3\n", "x\td\n1\t15\n2\t5\n3\t5\n", "s\n60\n"};
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    TestUtils.assertEquals(sql, legacy[i], printed(sql));
                    assertExpressionRouteContractBroken(sql, "function declares no batch route: route_unknown(L)");
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("route_unknown");
            }
            // the engine still runs queries on both engines
            assertBatchMatchesLegacy("SELECT x, x * 10 d FROM long_sequence(3)");
        });
    }

    @Test
    public void testExpressionRouteExplainPrintsNullConstantsAsLegacy() throws Exception {
        // a NULL constant of text, INT and CHAR prints as legacy's plan prints it, apart from an empty string
        assertMemoryLeak(() -> {
            execute("CREATE TABLE route_explain AS (SELECT x::INT i FROM long_sequence(2))");
            final String sql = "SELECT NULL::STRING t, NULL::VARCHAR v, NULL::SYMBOL k, NULL::INT n, NULL::CHAR c, '' e, 'x'::VARCHAR x,"
                    + " format_type(i, i) f, i FROM route_explain";
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "functions: [null,null,null::symbol,null,'\\u0000','','x',null,i]");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                plan.clear();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "columns: [null AS t, null AS v, null::symbol AS k, null AS n, '\\u0000' AS c, '' AS e, 'x' AS x, null AS f, i]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacy(sql);
        });
    }

    @Test
    public void testExpressionRouteFoldedFunctionsAreConstantsOfTheExecution() throws Exception {
        // a function whose factory returns a constant for any arguments folds while binding, whatever reads its
        // arguments: a column, a constant or a bind variable, in a projection, a filter, a key and an aggregate. Its
        // value is PostgreSQL's catalogue answer QuestDB gives: no type name, partition key or expression, the public
        // owner, age 0, a visible table, no recovery
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE route_folded AS (
                        SELECT CASE WHEN x % 3 = 0 THEN NULL ELSE x::INT END i, CASE WHEN x % 4 = 0 THEN NULL ELSE x * 1_000_000_000 END l,
                            CASE WHEN x % 2 = 0 THEN NULL ELSE 'é😀' || x END s, x % 2 = 0 b
                        FROM long_sequence(7)
                    )""");
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            bindVariableService.setLong(1, Long.MIN_VALUE + 1);
            bindVariableService.setStr(2, "");
            final String expected = """
                    t\tu\ta\tv\tp\te\tr\tk
                    \tpublic\t0\ttrue\t\t\tfalse\tINT
                    """;
            for (String args : new String[]{"i, i, l, i, i, s, i", "$1, $1, $2, $1, $1, $3, $1", "NULL, 7, -1, 0, 2_147_483_647, '', NULL::INT"}) {
                final String[] a = args.split(", ");
                final String sql = "SELECT format_type(" + a[0] + ", " + a[1] + ") t, pg_catalog.pg_get_userbyid(" + a[1] + ") u, pg_catalog.age(" + a[2] + ") a,"
                        + " pg_catalog.pg_table_is_visible(" + a[3] + ") v, pg_get_partkeydef(" + a[4] + ") p, pg_get_expr(" + a[5] + ", " + a[6] + ") e,"
                        + " pg_is_in_recovery() r, typeOf(i) k FROM route_folded LIMIT 1";
                TestUtils.assertEquals(sql, expected, printed(sql));
                assertBatchMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT i, version() v, current_schema() s, current_database() d FROM route_folded WHERE pg_catalog.pg_table_is_visible(i) AND NOT pg_is_in_recovery()",
                    "SELECT pg_catalog.pg_get_userbyid(i) u, count() c, max(pg_catalog.age(l)) a FROM route_folded GROUP BY u",
                    "SELECT format_type(i, i) t, sum(i) s FROM route_folded WHERE format_type(i, i) IS NULL GROUP BY t",
                    "SELECT i, pi() * i r, typeOf(s) k, current_setting('server_version_num') n FROM route_folded ORDER BY i DESC LIMIT -3"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // the plan holds the constants, no call
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN SELECT format_type(i, i) t, pg_catalog.pg_get_userbyid(i) u, pg_catalog.age(l) a FROM route_folded", plan);
                TestUtils.assertContains(plan, "columns: [null AS t, 'public' AS u, 0 AS a]");
                for (String call : new String[]{"format_type(", "pg_get_userbyid(", "age("}) {
                    Assert.assertFalse(plan.toString(), Chars.contains(plan, call));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testExpressionRoutePlanReturnsItsRowsOnAnyLaterDispatcher() throws Exception {
        // a plan prepared on four workers returns legacy's rows when it executes after its workers left: on no dispatcher,
        // on one driver, and on the dispatcher of a later pool of two or four workers, a scalar filter and a plain one,
        // an execution alone and two at once, the second of which the plan builds while the first is open
        assertMemoryLeak(() -> {
            execute("CREATE TABLE route_later AS (SELECT x id, (x * 7_919) % 20_011 v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE route_later_u AS (SELECT (x * 10)::INT w FROM long_sequence(149))");
            for (String sql : new String[]{
                    "SELECT id FROM route_later WHERE v > (SELECT max(w) FROM route_later_u)",
                    "SELECT id FROM route_later WHERE v > 1_490"
            }) {
                final String expected = sortedRows(printed(sql));
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4);
                        SqlExecutionContextImpl other = TestUtils.createSqlExecutionCtx(engine, 4)
                ) {
                    final RecordCursorFactory factory;
                    try (PlanCapacityWorkers ignored = new PlanCapacityWorkers(4)) {
                        TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "|       4 |");
                        context.setQueryEngine(QueryEngine.BATCH);
                        other.setQueryEngine(QueryEngine.BATCH);
                        factory = compiler.compile(sql, context).getRecordCursorFactory();
                    }
                    Assert.assertTrue(factory.supportsConcurrentExecutions());
                    try (factory) {
                        for (int workers : new int[]{0, 2, 4}) {
                            try (PlanCapacityWorkers ignored = workers == 0 ? null : new PlanCapacityWorkers(workers)) {
                                for (int execution = 0; execution < 2; execution++) {
                                    try (RecordCursor cursor = factory.getCursor(context)) {
                                        final StringSink rows = new StringSink();
                                        CursorPrinter.println(cursor, factory.getMetadata(), rows);
                                        TestUtils.assertEquals(sql + " on " + workers + " workers", expected, sortedRows(rows));
                                    }
                                }
                                try (RecordCursor first = factory.getCursor(context); RecordCursor second = factory.getCursor(other)) {
                                    for (RecordCursor cursor : new RecordCursor[]{second, first}) {
                                        final StringSink rows = new StringSink();
                                        CursorPrinter.println(cursor, factory.getMetadata(), rows);
                                        TestUtils.assertEquals(sql + " at once on " + workers + " workers", expected, sortedRows(rows));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFilterAndProject() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 'x', 'one'),
                    ('2024-01-01T12:00:00.000000Z', NULL, 'y', NULL),
                    ('2024-01-02T00:00:00.000000Z', 3, NULL, 'three'),
                    ('2024-01-03T00:00:00.000000Z', -4, 'x', '')
                    """);
            assertBatch(
                    "SELECT ts, a * 2 AS b, s, v FROM t WHERE a > 0 OR a IS NULL",
                    """
                            ts\tb\ts\tv
                            2024-01-01T00:00:00.000000Z\t2\tx\tone
                            2024-01-01T12:00:00.000000Z\tnull\ty\t
                            2024-01-02T00:00:00.000000Z\t6\t\tthree
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT v, s FROM t WHERE s = 'x'",
                    """
                            v\ts
                            one\tx
                            \tx
                            """,
                    null
            );
            assertBatch("SELECT a FROM t WHERE s = 'missing'", "a\n", null);
            assertBatch("SELECT a FROM t WHERE s IS NULL", "a\n3\n", null);
        });
    }

    @Test
    public void testFilterOverProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 'aaaa'),
                    ('2024-01-01T12:00:00.000000Z', 5, 'bb'),
                    ('2024-01-02T00:00:00.000000Z', 3, 'cccccc'),
                    ('2024-01-03T00:00:00.000000Z', -4, 'dddddddd'),
                    ('2024-01-03T01:00:00.000000Z', 2, NULL)
                    """);
            assertBatch(
                    "SELECT * FROM (SELECT a, length(v) n, v FROM t WHERE a > 0) WHERE n > a",
                    """
                            a\tn\tv
                            1\t4\taaaa
                            3\t6\tcccccc
                            """,
                    null
            );
            assertBatch("SELECT * FROM (SELECT a + 1 AS b, ts FROM t) WHERE b > 4", "b\tts\n6\t2024-01-01T12:00:00.000000Z\n", "ts");
            createAllTypes(10_000, "DAY");
            assertBatchMatchesLegacy("""
                    SELECT * FROM (
                        SELECT a_int, length(a_varchar) n, a_symbol, a_varchar, a_string, a_long256, ts FROM all_types WHERE a_int > 0
                    ) WHERE n > a_int % 40 AND a_varchar = a_varchar AND a_string = a_string AND a_long256 = a_long256 AND a_string <> a_symbol
                    """, "ts");
        });
    }

    @Test
    public void testFilteredAndExpandingTailMorsels() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 64);
        runParallel(4, (engine, compiler, context) -> {
            // explicit reads open the column files of the partitions they read, and no partition of the reader
            final IntList read = new IntList();
            ff = partitionReads("/m~", "/1970-01-", 1, read);
            engine.execute("create table m as (select x v, (x % 5)::int k, "
                    + "(((x-1)/4096)*86400000000L + (x-1)%4096)::timestamp ts from long_sequence(16384)) "
                    + "timestamp(ts) partition by day bypass wal", context);
            engine.execute("create table d as (select 4::int k, x w from long_sequence(29))", context);
            engine.execute("alter table m convert partition to parquet list '1970-01-04'", context);
            context.changePageFrameSizes(32, 32);
            for (String sql : new String[]{
                    "select v from m where v % 37 = 0 limit -11,-3",
                    "select v from m where v % 37 = 0 order by ts desc limit -11,-3",
                    // the 29 rows of d that a row of m matches have no order
                    "select m.v,d.k from m join d on m.k=d.k limit -11,-3",
                    "select m.v,d.k from m join d on m.k=d.k limit -400,-6"
            }) {
                context.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                TestUtils.printSql(compiler, context, sql, expected);
                final boolean descending = sql.contains("desc");
                final AtomicInteger opens = new AtomicInteger();
                engine.releaseAllReaders();
                read.clear();
                engine.setReaderListener((reader, partition) -> {
                    if ("m".equals(reader.getTableToken().getTableName())) {
                        Assert.assertTrue("unneeded partition " + partition + " for " + sql, descending ? partition < 3 : partition > 0);
                        opens.incrementAndGet();
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink rows = new StringSink();
                    TestUtils.printSql(compiler, context, sql, rows);
                    TestUtils.assertEquals(sql, expected, rows);
                    if (isExplicitRead()) {
                        synchronized (read) {
                            Assert.assertTrue(sql, read.size() > 0);
                            for (int i = 0, n = read.size(); i < n; i++) {
                                final int partition = read.getQuick(i);
                                Assert.assertTrue("unneeded partition " + partition + " for " + sql, descending ? partition < 3 : partition > 0);
                            }
                        }
                    } else {
                        Assert.assertTrue(sql, opens.get() > 0);
                    }
                } finally {
                    engine.setReaderListener(null);
                    engine.releaseAllReaders();
                }
            }
        });
    }

    @Test
    public void testFilteredTailKeepsItsSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a, x::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a FROM t WHERE a % 2 = 1 LIMIT -3")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    try (TableWriter writer = getWriter("t")) {
                        final TableWriter.Row row = writer.newRow(9_998);
                        row.putLong(0, 10_001);
                        row.append();
                        writer.commit();
                    }
                    assertCursor("a\n9995\n9997\n9999\n", cursor, factory.getMetadata(), true);
                }
                assertFactory("a\n9997\n10001\n9999\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testFilteredTailVolatilePredicateRunsOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a FROM long_sequence(10_000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            sqlExecutionContext.changePageFrameSizes(100, 100);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() AND rnd_long(1,2,0) > 0 LIMIT -3",
                        "a\n9998\n9999\n10000\n", 10_000);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testFoldedArrayOwnsItsInput() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final SingleElementDoubleArray value = new SingleElementDoubleArray(1);
            value.of(7);
            final Function input = new ArrayFunction() {
                @Override
                public ArrayView getArray(Record rec) {
                    Assert.assertNull("array constructor read an execution row", rec);
                    return value;
                }

                @Override
                public int getType() {
                    return value.getType();
                }

                @Override
                public boolean isConstant() {
                    return true;
                }
            };
            final var cache = engine.getFunctionFactoryCache();
            final var resolver = new FunctionResolver(configuration, cache);
            final var array = cache.getOverloadList("array").getQuick(0);
            try (Function folded = resolver.createFunction(array, 0, "array", new ObjList<>(input), IntList.createWithValues(0), sqlExecutionContext)) {
                value.of(11);
                final ArrayView output = folded.getArray(new BatchRecord());
                Assert.assertEquals(2, output.getDimCount());
                Assert.assertEquals(7, output.getDouble(0), 0);
            }
        });
    }

    @Test
    public void testFuzzFixDecimalComparisonOfConstantAndBindFoldsLikeLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x c2, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            // the comparison mixes a constant with a bind variable, so it folds once per execution beside the column
            // predicate; DECIMAL(9,6) holds three integer digits
            final String[] shapes = {
                    "SELECT c2 FROM t WHERE -4795::DECIMAL(4,0) < (:b0::LONG)::DECIMAL(9,6) AND c2 <= c2",
                    "SELECT c2 FROM t WHERE (:b0::LONG)::DECIMAL(9,6) = 3::DECIMAL(2,0) AND c2 <= c2",
                    "SELECT c2 FROM t WHERE -545180.124259::DECIMAL(18,6) < (:b0::LONG)::DECIMAL(38,2) AND c2 <= c2",
                    "SELECT c2 FROM t WHERE (:b0::LONG)::DECIMAL(76,6) >= -1::DECIMAL(2,1) AND c2 <= c2",
                    "SELECT c2 FROM t WHERE (:b0::DOUBLE)::DECIMAL(2,1) <> -0.2143::DECIMAL(4,4) AND c2 <= c2",
            };
            for (String sql : shapes) {
                for (String value : new String[]{"3", "-3", "0", null}) {
                    bindVariableService.clear();
                    bindVariableService.setStr("b0", value);
                    assertBatchMatchesLegacy(sql);
                }
            }
            // the cast reports the position of the value it cannot convert
            bindVariableService.clear();
            bindVariableService.setStr("b0", "324833");
            for (String sql : new String[]{shapes[0], shapes[1], shapes[0].replace(":b0::LONG", "324833L")}) {
                final int value = sql.contains(":b0") ? sql.indexOf("::LONG") : sql.indexOf("324833L");
                assertBatchCastFailsLikeLegacy(sql, "[" + value + "] inconvertible value: 324833 [LONG -> DECIMAL(9,6)]");
            }
        });
    }

    @Test
    public void testGatherKeepsFinalLimitBatchUntilCursorCloses() throws Exception {
        final int frameRows = 8192;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("gather-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a window decodes deltas to memory of its own, where it would point into a page of plain values, whose memory
            // the tag does not count
            engine.execute("CREATE TABLE t (x LONG PARQUET(DELTA_BINARY_PACKED), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x, x::TIMESTAMP FROM long_sequence(32_768)", context);
            engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 2 >= 0 LIMIT 8193", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                awaitDriversParked(pool);
                for (int x = 1; x <= frameRows; x++) {
                    Assert.assertEquals(x, cursor.getRecord().getLong(0));
                    Assert.assertTrue(cursor.hasNext());
                }
                // the final batch keeps the decode window of the second frame it reads, a batch at least
                Assert.assertTrue(Unsafe.getMemUsedByTag(tag) - before >= (long) BatchRuntime.BATCH_ROW_COUNT * Long.BYTES);
                Assert.assertEquals(frameRows + 1, cursor.getRecord().getLong(0));
                Assert.assertFalse(cursor.hasNext());
            } finally {
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testGenerateSeriesMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            assertBatch("SELECT * FROM generate_series(1, 5)", "generate_series\n1\n2\n3\n4\n5\n", null);
            // a step that runs against the ends swaps them
            assertBatch("SELECT * FROM generate_series(5, -5, 2)", "generate_series\n-5\n-3\n-1\n1\n3\n5\n", null);
            assertBatch("SELECT * FROM generate_series(0.0, 1.0, 0.25)", "generate_series\n0.0\n0.25\n0.5\n0.75\n1.0\n", null);
            assertBatch("SELECT count() FROM generate_series(1, 4_097)", "count\n4097\n", null);
            assertBatch("SELECT count() FROM generate_series(0.0, 4096.0)", "count\n4097\n", null);
            assertBatch("SELECT count() FROM generate_series('2024-01-01', '2024-12-31', '1d')", "count\n366\n", null);
            assertBatch("SELECT count() FROM generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, 60_000_000)", "count\n1441\n", null);
            assertBatch("SELECT 7 k FROM generate_series(1, 3)", "k\n7\n7\n7\n", null);
            for (String series : new String[]{
                    "generate_series(-5, 5)",
                    "generate_series(5, -5)",
                    "generate_series(-5, 5, 3)",
                    "generate_series(-5, 5, -3)",
                    "generate_series(7, 7, -1)",
                    "generate_series(1, 2_048)",
                    "generate_series(4_097, 1, -1)",
                    "generate_series(9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1L)",
                    "generate_series(9_223_372_036_854_775_805L, 9_223_372_036_854_775_801L, -3L)",
                    "generate_series((-9_223_372_036_854_775_807L), 9_223_372_036_854_775_807L, 9_223_372_036_854_775_807L)",
                    "generate_series((-9_000_000_000_000_000_000L), 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L)",
                    "generate_series(-5.0, 5.0)",
                    "generate_series(5.0, -5.0)",
                    "generate_series(-5.2, 5.8, 1.3)",
                    "generate_series(-5.2, 5.8, -1.3)",
                    "generate_series(5.8, -5.2, -1.3)",
                    "generate_series(0.0, 1.0, 0.1)",
                    "generate_series(0.0, 0.0, 1.0)",
                    "generate_series(0.0, 3000.0, 0.5)",
                    "generate_series(-1e308, 1e308, 1e307)",
                    "generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, 3_600_000_000)",
                    "generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, -3_600_000_000)",
                    "generate_series('2024-01-01'::timestamp_ns, '2024-01-01T00:00:01'::timestamp_ns, 1_000_000)",
                    "generate_series('1969-12-31'::timestamp, '1970-01-01'::timestamp, 999_999_999)",
                    "generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, 1L)",
                    "generate_series((-9_000_000_000_000_000_000)::timestamp, 8_000_000_000_000_000_000::timestamp, 3_000_000_000_000_000_000L)",
                    "generate_series('2024-01-01', '2024-03-01', '1d')",
                    "generate_series('2024-01-01', '2024-03-01', '-1d')",
                    "generate_series('2024-03-01', '2024-01-01', '1w')",
                    "generate_series('2024-01-01', '2024-01-01T00:00:01', '1T')",
                    "generate_series('2024-01-01', '2024-01-01T00:00:00.003', '1U')",
                    "generate_series('2024-01-01'::timestamp_ns, '2024-01-01T00:00:00.000003'::timestamp_ns, '1n')",
                    "generate_series('2024-01-01', '2024-01-02', '3h')",
                    "generate_series('2024-01-01', '2024-01-02', '-90m')",
                    "generate_series('2024-01-01', '2024-01-01T00:10', '7s')",
                    "generate_series('2024-01-31', '2025-01-31', '1M')",
                    "generate_series('2024-01-31', '2025-01-31', '-1M')",
                    "generate_series('2024-03-31', '2024-06-30', '1M')",
                    "generate_series('2025-01-31', '2024-01-31', '-1M')",
                    "generate_series('2025-01-31', '2024-01-31', '1M')",
                    "generate_series('2024-01-31', '2024-01-31', '1M')",
                    "generate_series('1904-02-29', '2100-02-28', '4y')",
                    "generate_series('2024-02-29', '1824-02-29', '-y')",
                    "generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1U')",
                    "generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1M')",
                    "generate_series((-9_000_000_000_000_000_000)::timestamp_ns, 8_000_000_000_000_000_000::timestamp_ns, '50_000_000m')",
                    "generate_series('2024-01-01', '2224-01-01', '1M')",
                    "generate_series((-9_223_372_036_854_775_806)::timestamp, (-9_223_372_036_854_775_807)::timestamp, '-1M')"
            }) {
                assertBatchMatchesLegacy("SELECT * FROM " + series);
                assertBatchMatchesLegacy("SELECT count() FROM " + series, null);
            }
            assertBatchMatchesLegacy("SELECT generate_series % 7 k, count() c, sum(generate_series) s FROM generate_series(1, 10_000) GROUP BY k ORDER BY k", null);
            assertBatchMatchesLegacy("SELECT generate_series FROM generate_series(1, 5_000) WHERE generate_series % 3 = 0", null);
            assertBatchMatchesLegacy("SELECT generate_series FROM generate_series(1, 100) ORDER BY generate_series DESC LIMIT 3", null);
            assertBatchMatchesLegacy("SELECT generate_series FROM generate_series(1, 100) LIMIT -3", null);
            // series of more rows than a long counts
            assertBatchMatchesLegacy("SELECT * FROM generate_series(0, 9_223_372_036_854_775_807L) LIMIT 3", null);
            assertBatchMatchesLegacy("SELECT * FROM generate_series((-9_223_372_036_854_775_807L), 9_223_372_036_854_775_807L) LIMIT 3", null);
            // a NULL end reached through a bind variable gives no rows, an infinite one stops at NaN
            bindVariableService.clear();
            bindVariableService.setDouble(0, Double.NaN);
            assertBatch("SELECT * FROM generate_series($1, 5.0)", "generate_series\n", null);
            assertBatchMatchesLegacy("SELECT * FROM generate_series($1, 5.0)", null);
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            assertBatchMatchesLegacy("SELECT * FROM generate_series(0.0, $1, 1e308)", null);
            assertBatchMatchesLegacy("WITH s AS (SELECT * FROM generate_series(1.0, 5.0)) SELECT generate_series * 2 d FROM s", null);
            assertBatchMatchesLegacy("SELECT * FROM generate_series(1, 3) UNION ALL SELECT * FROM generate_series(10, 12)", null);
            assertJoinMatchesLegacy("""
                    SELECT a.generate_series a, b.generate_series b
                    FROM generate_series(1, 3_000) a JOIN generate_series(2_000, 5_000) b ON a.generate_series = b.generate_series
                    """);
            assertBatchMatchesLegacy("SELECT generate_series ts, count() c FROM generate_series('2024-01-01', '2024-01-03', '1h') SAMPLE BY 1d");

            final String constant = " argument must be a non-null constant or bind variable constant";
            final String[][] failures = {
                    {"generate_series(-5, 5, 0)", "[37] step cannot be zero"},
                    {"generate_series(-5.0, 5.0, 0.0)", "[41] step cannot be zero"},
                    {"generate_series((-5)::timestamp, (5)::timestamp, 0)", "[63] step cannot be zero"},
                    {"generate_series('2000', '2020', '0d')", "[46] step cannot be zero"},
                    {"generate_series('2000', '2020', '0')", "[46] invalid period [period=0]"},
                    {"generate_series('2000', '2020', '-0')", "[46] invalid period [period=-0]"},
                    {"generate_series(1, 100, '11')", "[38] invalid period [period=11]"},
                    {"generate_series('2000', '2020', '5x')", "[46] invalid period [period=5x]"},
                    {"generate_series('2000', '2020', 'xd')", "[46] invalid period [period=xd]"},
                    {"generate_series('2000', '2020', '-x')", "[46] invalid period [period=-x]"},
                    {"generate_series('2000', '2020', '')", "[46] empty step"},
                    {"generate_series(null, 5, 3)", "[30] start" + constant},
                    {"generate_series(2.0, null, 3.0)", "[35] end" + constant},
                    {"generate_series('2000', '2020', null)", "[46] step" + constant},
                    {"generate_series(rnd_long(), 5, 1)", "[30] start" + constant}
            };
            for (String[] failure : failures) {
                assertBatchFailsLikeLegacy("SELECT * FROM " + failure[0], failure[1]);
            }
        });
    }

    @Test
    public void testGenerateSeriesPlan() throws Exception {
        assertMemoryLeak(() -> {
            assertExplain("SELECT generate_series FROM generate_series(1, 10) WHERE generate_series > 5", """
                    ----------------------------------------------------
                    | Id | Operation       | Table           | Workers |
                    ----------------------------------------------------
                    |* 0 | Filter          |                 |       1 |
                    |  1 | └─Function Scan | generate_series |       1 |
                    ----------------------------------------------------
                    
                      0 - filter: generate_series > 5
                      1 - start: 1
                          end: 10
                    """);
            assertExplain("SELECT * FROM generate_series(-1.5, 2.5, 0.5)", """
                    --------------------------------------------------
                    | Id | Operation     | Table           | Workers |
                    --------------------------------------------------
                    |  0 | Function Scan | generate_series |       1 |
                    --------------------------------------------------
                    
                      0 - start: -1.5
                          end: 2.5
                          step: 0.5
                    """);
            assertExplain("SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, 3_600_000_000)", """
                    --------------------------------------------------
                    | Id | Operation     | Table           | Workers |
                    --------------------------------------------------
                    |  0 | Function Scan | generate_series |       1 |
                    --------------------------------------------------
                    
                      0 - start: '2024-01-01'::timestamp
                          end: '2024-01-02'::timestamp
                          step: 3_600_000_000
                    
                    Note
                      - output ordered by generate_series
                    """);
            assertExplain("SELECT count() FROM generate_series('2024-01-01', '2024-02-01', '-1d')", """
                    ----------------------------------------------------
                    | Id | Operation       | Table           | Workers |
                    ----------------------------------------------------
                    |  0 | Group By        |                 |       1 |
                    |  1 | └─Function Scan | generate_series |       1 |
                    ----------------------------------------------------
                    
                      0 - values: [count()]
                      1 - start: '2024-01-01'
                          end: '2024-02-01'
                          step: '-1d'
                    """);
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            bindVariableService.setLong(1, 5);
            assertExplain("SELECT * FROM generate_series($1, $2)", """
                    --------------------------------------------------
                    | Id | Operation     | Table           | Workers |
                    --------------------------------------------------
                    |  0 | Function Scan | generate_series |       1 |
                    --------------------------------------------------
                    
                      0 - start: $1
                          end: $2
                    """);
        });
    }

    @Test
    public void testGeneratedComparisonsAndSelectionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cmp AS (SELECT x, (x % 5)::byte b, (x % 3)::byte b2, (x % 7 - 3)::short s, (x % 5 - 2)::short s2,
                    (CASE WHEN x % 13 = 0 THEN 0::short ELSE (97 + x % 4)::short END)::char c, (97 + x % 3)::short::char c2,
                    x % 3 = 0 bo, x % 4 = 0 bo2,
                    CASE WHEN x % 17 = 0 THEN null ELSE (x * 86_400_000)::date END d, (2_500 * 86_400_000L)::date d2,
                    CASE WHEN x % 19 = 0 THEN null ELSE (x * 1_000_000)::timestamp END ts, (2_600 * 1_000_000L)::timestamp ts2,
                    CASE WHEN x % 23 = 0 THEN null ELSE ('10.0.' || (x % 200) || '.1')::ipv4 END ip, '10.0.100.1'::ipv4 ip2
                    FROM long_sequence(5_000))
                    """);
            assertBatchMatchesLegacy("""
                    SELECT b = b2, b != b2, s = s2, s <> s2, c = c2, c < c2, c >= c2, c > c2, bo = bo2, bo != bo2, d = d2, d < d2, d >= d2,
                    d <= d2, ts = ts2, ts < ts2, ts > ts2, ip = ip2, ip < ip2, ip >= ip2, ip > ip2, bo AND bo2, bo OR bo2, NOT bo FROM cmp
                    """);
            assertBatchMatchesLegacy("SELECT x FROM cmp WHERE bo AND ts < ts2");
            assertBatchMatchesLegacy("SELECT x FROM cmp WHERE (c < c2 AND d >= d2) OR NOT (ip < ip2 AND bo)");
            assertBatchMatchesLegacy("SELECT x FROM cmp WHERE NOT bo OR b = b2 AND s <> s2");
            assertBatchMatchesLegacy("SELECT x FROM cmp WHERE bo AND (c >= c2 OR ip > ip2) AND NOT bo2");
        });
    }

    @Test
    public void testGuardedMathKernelOperands() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (i int, l long, d double, s string)");
            execute("insert into t values (null,0,null,'bad'),(11,4,1.25,'3')");
            assertBatchMatchesLegacy("select i % cast(s as int), cast(s as long) % l, round(d,cast(s as int)), "
                    + "round_down(d,cast(s as int)), round_half_even(d,cast(s as int)), round_up(d,cast(s as int)) from t");
            assertSameRandomResult("select i % rnd_int(), rnd_long() % l, round(d,rnd_int(0,3,0)), rnd_int() from t");
        });
    }

    @Test
    public void testHashSplitBuildIsCollectedOncePerExecutionAndSharedByEveryProbeDriver() throws Exception {
        // the build of a hash step is an object of the execution that every probe driver reads: each execution reads the rows
        // of each build once, whatever the drivers that probe it, the step that owns its master or the readers of its rows
        // nothing matched
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 500)::INT k, (x % 300)::INT j FROM long_sequence(40_000))", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x * 10 v FROM long_sequence(600))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(299))", context);
            engine.execute("CREATE TABLE r AS (SELECT (x * 10)::INT k, x v FROM long_sequence(50))", context);
            // the rows that the build of u or r and the one of w read
            final AtomicInteger firstRows = new AtomicInteger();
            final AtomicInteger secondRows = new AtomicInteger();
            registerRowObserver(engine, "see_first", v -> {
                firstRows.incrementAndGet();
                return v;
            });
            registerRowObserver(engine, "see_second", v -> {
                secondRows.incrementAndGet();
                return v;
            });
            final String u = "(SELECT * FROM u WHERE see_first(v) > 0) u";
            final String w = "(SELECT * FROM w WHERE see_second(c) > 0) w";
            try {
                final Object[][] cases = {
                        // the builds of u and w, which their scans' drivers collect, probed in the drivers of t's scan
                        {"SELECT t.id, u.v, w.c FROM t JOIN " + u + " ON t.k = u.k LEFT JOIN " + w + " ON t.j = w.j", 600},
                        // the rows of u nothing matched, 500 to 600, which readers of their own read from the build
                        {"SELECT t.id, u.v, w.c FROM t JOIN " + w + " ON t.j = w.j RIGHT JOIN " + u + " ON t.k = u.k ORDER BY u.k, t.id", 600},
                        // the step over the serial groups of t owns them, and the probes of the drivers after it read its
                        // build of r, the smaller input
                        {"SELECT g.k, g.j, g.n, r.v, w.c FROM (SELECT k, j, count() n FROM t GROUP BY k, j) g JOIN (SELECT * FROM r WHERE see_first(v) > 0) r"
                                + " ON g.k = r.k JOIN " + w + " ON g.j = w.j ORDER BY g.k, g.j", 50}
                };
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int execution = 0; execution < 3; execution++) {
                            firstRows.set(0);
                            secondRows.set(0);
                            final StringSink rows = new StringSink();
                            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(factory.getMetadata(), rows);
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
                                }
                                // the probes of four drivers read the builds
                                Assert.assertEquals(sql, 5, metrics.get(PlanAnalysis.Metric.DRIVERS));
                            }
                            assertRowsMatchLegacy(compiler, context, sql, expected, rows);
                            Assert.assertEquals(sql, (int) c[1], firstRows.get());
                            Assert.assertEquals(sql, 299, secondRows.get());
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("see_first");
                engine.getFunctionFactoryCache().getFactories().remove("see_second");
            }
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEveryHashBuild() throws Exception {
        // the builds that the probes of the drivers hold open, with the readers of the rows nothing matched, the step that
        // owns a serial master before them, and a serial step whose probe follows it in one pipeline
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            hashSplitAssertOpenFailuresReleaseSharedObjects(engine, compiler, context,
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.id = w.lo WHERE t.id > 5",
                    // of the rows of u, only the one of v 50 matches, the two rows of w of lo 50
                    "SELECT t.id, w.c, u.v FROM t JOIN w ON t.id = w.lo RIGHT JOIN u ON t.id = u.v ORDER BY u.v, t.id, w.c",
                    "SELECT t.id, s.v, w.c, u.v FROM (t WHERE id > 5) t SPLICE JOIN (s WHERE v > 2) s JOIN w ON t.id = w.lo JOIN u ON t.k = u.k",
                    "SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x WHERE c.x + b.x > 2 ORDER BY cx, ax, bx"
            );
        });
    }

    @Test
    public void testIPv4TextArithmeticAndNetmask() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table network (ip ipv4, s string, v varchar)");
            execute("insert into network values ('255.1.2.3','10.0.0.0/8','10.0.0.0/24'), "
                    + "('0.0.0.1','x/33','x/0'), (null,null,null)");
            bindVariableService.setStr(0, "255.255.0.0");
            assertBatchMatchesLegacy("select ip&'255.0.0.0', '0.0.0.1'&ip, ip|'0.0.1.1', '128.0.0.1'|ip, "
                    + "ip-'127.0.0.1', '128.0.0.1'-ip, ip&$1, netmask(s), netmask(v) from network");
        });
    }

    @Test
    public void testInPlaceOpenReleasesItsWaitAfterFailure() {
        final RuntimeException opening = new RuntimeException("open");
        final RuntimeException closing = new RuntimeException("wait close");
        final RowCountOperator operator = new RowCountOperator() {
            @Override
            public void beginOpen(SymbolTableSource input, long size, BatchOpen open) {
                open.accept(new TaskWait() {
                    @Override
                    public void arm(Runnable wake) {
                        Assert.fail("the failed open must not arm its wait");
                    }

                    @Override
                    public void close() {
                        throw closing;
                    }

                    @Override
                    public int getReason() {
                        return FiberWaitCoordinator.REASON_NONE;
                    }
                });
                throw opening;
            }
        };
        Assert.assertSame(opening, Assert.assertThrows(RuntimeException.class, () -> BatchOpen.openInPlace(operator, null, -1, sqlExecutionContext)));
        Assert.assertArrayEquals(new Throwable[]{closing}, opening.getSuppressed());
    }

    @Test
    public void testKeyOrderedFilteredTailKeepsMixedSnapshot() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            final String payload = "abcdefgh".repeat(12);
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 2))::SYMBOL s, '"
                    + payload + "'::VARCHAR p, timestamp_sequence(0,3_000_000) ts FROM long_sequence(90_000)), "
                    + "INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'", context);
            context.setQueryEngine(QueryEngine.BATCH);
            context.changePageFrameSizes(1_000, 1_000);
            final String sql = "SELECT id,p FROM t WHERE ts IN '1970-01-02' AND s IN ('k0','k1') "
                    + "AND id > $1 ORDER BY s,ts LIMIT -20000,-19975";
            context.getBindVariableService().setLong(0, 30_000);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        if (pass == 0) {
                            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t"), "append after open")) {
                                final TableWriter.Row row = writer.newRow(172_799_999_999L);
                                row.putLong(0, 90_001);
                                row.putSym(1, "k1");
                                row.putVarchar(2, new Utf8String(payload));
                                row.append();
                                writer.commit();
                            }
                        }
                        for (long i = 0; i < 25; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(45_202 + 2 * (i + pass), cursor.getRecord().getLong(0));
                            TestUtils.assertEquals(payload, cursor.getRecord().getVarcharA(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLoneDriverChecksTheBreakerWhileItWaits() throws Exception {
        // the only driver of an execution without workers waits for a read that never completes; the periodic wake of the
        // wait has its consumer look at the breaker, with a task-wait sink and in place
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waits AS (SELECT x FROM long_sequence(10))");
            final AtomicInteger wakes = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (pipeline != null && !(pipeline instanceof BatchPipeline) && stage == -1) {
                    if (wakes.incrementAndGet() == 1_000) {
                        breaker.cancel();
                    }
                    Assert.assertTrue("the wait goes on after the query was cancelled", wakes.get() < 100_000);
                    sink.accept(new WokenWait(() -> {
                    }));
                    throw QueryPendingException.INSTANCE;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT sum(x) s FROM waits WHERE x > 1")) {
                for (boolean hasSink : new boolean[]{false, true}) {
                    wakes.set(0);
                    breaker.reset();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final TaskWait.Sink outer = TaskWait.enter(hasSink ? wait -> {
                        } : null);
                        try {
                            final CairoException failure = Assert.assertThrows(CairoException.class, () -> {
                                while (true) {
                                    try {
                                        cursor.hasNext();
                                        Assert.fail("the read completed");
                                    } catch (QueryPendingException e) {
                                        Assert.assertTrue(hasSink);
                                    }
                                }
                            });
                            Assert.assertTrue(failure.isCancellation());
                        } finally {
                            TaskWait.enter(outer);
                        }
                    }
                    Assert.assertTrue(wakes.get() >= 1_000);
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testLoneDriverWaitsWithoutItsPages() throws Exception {
        // what the consumer waits for may be the drivers of another segment, and those may wait for the decode pages
        assertMemoryLeak(() -> {
            createSegmentFailureTable(engine, sqlExecutionContext);
            final String sql = "SELECT id, v FROM t";
            final String expected;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                expected = printRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY);
            }
            final AtomicLong held = new AtomicLong();
            final AtomicLong waiting = new AtomicLong(-1);
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (pipeline != null && !(pipeline instanceof BatchPipeline) && stage == -1 && waiting.get() < 0) {
                    final QueryBudget budget = sqlExecutionContext.getMemoryTracker().getBudget();
                    held.set(budget.getDecodePageBytes());
                    sink.accept(new WokenWait(() -> waiting.set(budget.getDecodePageBytes())));
                    throw QueryPendingException.INSTANCE;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, SEGMENT_FAILURE_LIMIT);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StringSink rows = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), rows);
                TestUtils.assertEquals(expected, rows);
                Assert.assertTrue("the window holds pages as its read begins", held.get() > 0);
                Assert.assertEquals(0, waiting.get());
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLongSequence() throws Exception {
        assertMemoryLeak(() -> {
            assertBatch("SELECT * FROM long_sequence(5)", "x\n1\n2\n3\n4\n5\n", null);
            for (String count : new String[]{"0", "-3", "NULL::long", "2_047", "2_048", "2_049", "4_097"}) {
                assertBatchMatchesLegacy("SELECT x FROM long_sequence(" + count + ")", null);
            }
            assertSameRandomResult("SELECT x, rnd_int() a, rnd_double() b, rnd_varchar(1, 8, 1) c FROM long_sequence(5_000, 42, 7)");
            assertBatchMatchesLegacy("SELECT x % 7 k, count() c, sum(x) s FROM long_sequence(10_000) WHERE x % 3 = 0 ORDER BY k", null);
            assertBatch("SELECT x FROM long_sequence(100) ORDER BY x DESC LIMIT 3", "x\n100\n99\n98\n", null);
            assertBatch("SELECT count() FROM long_sequence(4_097)", "count\n4097\n", null);
            assertBatch("SELECT x * 2 y FROM long_sequence(3)", "y\n2\n4\n6\n", null);
            assertBatch("SELECT 7 k FROM long_sequence(3)", "k\n7\n7\n7\n", null);
            assertBatch("SELECT count() FROM long_sequence(0)", "count\n0\n", null);
            assertExplain("SELECT x FROM long_sequence(10) WHERE x > 5", """
                    --------------------------------------------------
                    | Id | Operation       | Table         | Workers |
                    --------------------------------------------------
                    |* 0 | Filter          |               |       1 |
                    |  1 | └─Function Scan | long_sequence |       1 |
                    --------------------------------------------------
                    
                      0 - filter: x > 5
                      1 - count: 10
                    """);
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            assertExplain("SELECT x FROM long_sequence($1)", """
                    ------------------------------------------------
                    | Id | Operation     | Table         | Workers |
                    ------------------------------------------------
                    |  0 | Function Scan | long_sequence |       1 |
                    ------------------------------------------------
                    
                      0 - count: $1
                    """);
            assertExplain("SELECT x FROM long_sequence(2 * 3, -1, $1)", """
                    ------------------------------------------------
                    | Id | Operation     | Table         | Workers |
                    ------------------------------------------------
                    |  0 | Function Scan | long_sequence |       1 |
                    ------------------------------------------------
                    
                      0 - count: 2 * 3
                          seed: -1, $1
                    """);
            assertExplain("SELECT x FROM long_sequence(10, 42, 7)", """
                    ------------------------------------------------
                    | Id | Operation     | Table         | Workers |
                    ------------------------------------------------
                    |  0 | Function Scan | long_sequence |       1 |
                    ------------------------------------------------
                    
                      0 - count: 10
                          seed: 42, 7
                    """);

            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            try (RecordCursorFactory factory = select("SELECT x FROM long_sequence($1)")) {
                assertFactory("x\n1\n2\n3\n", factory);
                bindVariableService.setLong(0, 0);
                assertFactory("x\n", factory);
                bindVariableService.setLong(0, 2_049);
                long expected = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++expected, cursor.getRecord().getLong(0));
                    }
                }
                Assert.assertEquals(2_049, expected);
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertBatchMatchesLegacy("SELECT x, x::symbol s FROM long_sequence(3)");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

            execute("CREATE TABLE from_batch AS (SELECT x, rnd_int() r, rnd_str(1, 4, 1) s FROM long_sequence(3_000, 1, 2))");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            execute("CREATE TABLE from_legacy AS (SELECT x, rnd_int() r, rnd_str(1, 4, 1) s FROM long_sequence(3_000, 1, 2))");
            final StringSink expectedRows = new StringSink();
            printSql("from_legacy", expectedRows);
            final StringSink actualRows = new StringSink();
            printSql("from_batch", actualRows);
            TestUtils.assertEquals(expectedRows, actualRows);
        });
    }

    @Test
    public void testLoweringConstructsNoLegacyFunctionForLoweredCalls() throws Exception {
        assertMemoryLeak(() -> {
            createLoweringTables();
            for (String sql : new String[]{
                    "SELECT test_constructions(x) FROM t",
                    "SELECT x FROM t WHERE test_constructions(x) > 2",
                    "SELECT test_constructions(x) % 2 k, count() FROM t GROUP BY k",
                    "SELECT s, sum(test_constructions(x)), max(test_constructions(y) + x) FROM t GROUP BY s",
                    "SELECT x, sum(test_constructions(x)) OVER (PARTITION BY s ORDER BY ts) FROM t",
                    "SELECT t.x, u.y FROM t JOIN u ON test_constructions(t.x) = u.y",
                    "SELECT t.x, u.y FROM t JOIN u ON t.x = u.x AND test_constructions(t.y) > u.y",
                    "SELECT t.x, u.y FROM t LEFT JOIN u ON t.x = u.x AND test_constructions(t.y) > u.y",
                    "SELECT x FROM t WHERE ts IN interval('1970-01-01T02:00:00'::TIMESTAMP, '1970-01-01T04:00:00'::TIMESTAMP) AND test_constructions(x) > 2",
                    "SELECT x FROM t WHERE ts IN interval(ts, ts + test_constructions(x))",
                    "SELECT x FROM t WHERE (ts + test_constructions(x) * 3_600_000_000) IN interval('1970-01-01T04:00:00'::TIMESTAMP, '1970-01-01T08:00:00'::TIMESTAMP)",
                    "SELECT x FROM t WHERE test_constructions(x) = (SELECT max(x) FROM u)",
                    "SELECT x FROM t WHERE test_constructions(x) < (SELECT max(x) - 2 FROM u)",
                    "SELECT test_constructions(x) + $1 FROM t",
                    "SELECT x FROM t WHERE test_constructions(x) > $1",
                    // audited calls over bind variables are left unconstructed too, so the call over them is
                    "SELECT test_constructions(x + $1) FROM t",
                    "SELECT x FROM t WHERE test_constructions($1 * y - x) > 2",
                    "SELECT test_constructions(x - $1) % 2 k, count() FROM t GROUP BY k",
                    "SELECT s, sum(test_constructions(y + $1)) FROM t GROUP BY s",
                    "SELECT t.x, u.y FROM t JOIN u ON test_constructions(t.x + $1) = u.y",
            }) {
                assertLoweredWithoutConstruction(sql);
            }
        });
    }

    @Test
    public void testMapsIgnoreMapResizeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 32);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE g AS (
                        SELECT ('a' || (x % 100))::SYMBOL s, x v, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // the resize limit caps a structure the batch engine does not carry; the query memory limit bounds its maps
            assertBatch("SELECT count() FROM (SELECT v, count() c FROM g GROUP BY v)", "count\n10000\n", null);
            assertBatch("SELECT count() FROM g a JOIN g b ON a.v = b.v", "count\n10000\n", null);
            assertBatch("SELECT count() FROM (SELECT v FROM g UNION SELECT v FROM g)", "count\n10000\n", null);
            assertBatch("SELECT count() FROM (SELECT v FROM g EXCEPT SELECT v FROM g WHERE v > 5_000)", "count\n5000\n", null);
            // the fill emits each of the 5_000 keys in each of the 3 hours, past one page of its key map
            assertBatch("SELECT count(), sum(c) FROM (SELECT ts, v % 5_000 k, count() c FROM g SAMPLE BY 1h FILL(0))", "count\tsum\n15000\t10000\n", null);
        });
    }

    @Test
    public void testMatViewRefresh() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym VARCHAR, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS SELECT sym, last(price) price, ts FROM base SAMPLE BY 1h");
            execute("CREATE MATERIALIZED VIEW mv_filtered AS SELECT sym, sum(price) price, ts FROM base WHERE price > 1 SAMPLE BY 1h");
            // the scan of the joined sub-query reads the refresh range without outputting the timestamp
            final String selfJoin = "SELECT b.ts, b.sym, sum(s.price) total FROM base b JOIN (SELECT sym, price FROM base WHERE price > 1) s ON b.sym = s.sym SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW mv_join WITH BASE base AS (" + selfJoin + ")");
            execute("CREATE TABLE dim AS (SELECT x::int n FROM long_sequence(4))");
            // decorrelation copies the scan of base into the domain of base.price, and the copy reads the refresh range
            final String lateral = "SELECT base.ts, sum(l.c) s FROM base LEFT JOIN LATERAL (SELECT count() c FROM dim WHERE dim.n < base.price) l ON true SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW mv_lateral WITH BASE base AS (" + lateral + ")");
            execute("""
                    INSERT INTO base VALUES
                        ('a', 1.0, '2024-01-01T00:10'), ('b', 2.0, '2024-01-01T00:20'),
                        ('a', 3.0, '2024-01-01T01:10'), ('b', 4.0, '2024-01-02T05:00')
                    """);
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                        ('a', 5.0, '2024-01-02T05:30'), ('b', 0.5, '2024-01-02T06:00'), ('c', 7.0, '2024-01-03T00:00')
                    """);
            drainWalAndMatViewQueues();
            assertQuery("SELECT sym, price, ts FROM mv ORDER BY ts, sym").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T00:00:00.000000Z
                    b\t2.0\t2024-01-01T00:00:00.000000Z
                    a\t3.0\t2024-01-01T01:00:00.000000Z
                    a\t5.0\t2024-01-02T05:00:00.000000Z
                    b\t4.0\t2024-01-02T05:00:00.000000Z
                    b\t0.5\t2024-01-02T06:00:00.000000Z
                    c\t7.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertQuery("SELECT sym, price, ts FROM mv_filtered ORDER BY ts, sym").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    b\t2.0\t2024-01-01T00:00:00.000000Z
                    a\t3.0\t2024-01-01T01:00:00.000000Z
                    a\t5.0\t2024-01-02T05:00:00.000000Z
                    b\t4.0\t2024-01-02T05:00:00.000000Z
                    c\t7.0\t2024-01-03T00:00:00.000000Z
                    """);
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql("SELECT view_name, invalidation_reason FROM materialized_views() WHERE view_name IN ('mv_join', 'mv_lateral') ORDER BY view_name", sink);
            TestUtils.assertEquals("view_name\tinvalidation_reason\nmv_join\t\nmv_lateral\t\n", sink);
            // the prices 1.0, 2.0, 3.0, 4.0, 5.0, 0.5 and 7.0 exceed 0, 1, 2, 3, 4, 0 and 4 values of dim
            assertQuery("SELECT ts, s FROM mv_lateral ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\ts
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T01:00:00.000000Z\t2
                    2024-01-02T05:00:00.000000Z\t7
                    2024-01-02T06:00:00.000000Z\t0
                    2024-01-03T00:00:00.000000Z\t4
                    """);
            // both sides of the join read the refresh range: [2024-01-01, 2024-01-02T06), then [2024-01-02T05, 2024-01-03T01)
            assertQuery("SELECT ts, sym, total FROM mv_join ORDER BY ts, sym").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tsym\ttotal
                    2024-01-01T00:00:00.000000Z\ta\t3.0
                    2024-01-01T00:00:00.000000Z\tb\t6.0
                    2024-01-01T01:00:00.000000Z\ta\t3.0
                    2024-01-02T05:00:00.000000Z\ta\t5.0
                    2024-01-02T05:00:00.000000Z\tb\t4.0
                    2024-01-02T06:00:00.000000Z\tb\t4.0
                    2024-01-03T00:00:00.000000Z\tc\t7.0
                    """);
            try (
                    MatViewRefreshSqlExecutionContext refreshContext = new MatViewRefreshSqlExecutionContext(engine, 0);
                    TableReader baseReader = engine.getReader("base")
            ) {
                refreshContext.of(baseReader);
                refreshContext.setRange(MicrosTimestampDriver.floor("2024-01-02"), MicrosTimestampDriver.floor("2024-01-02T06:00"), ColumnType.TIMESTAMP);
                final StringSink plan = new StringSink();
                final StringSink expectedRange = new StringSink();
                refreshContext.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + selfJoin + ") ORDER BY ts, sym", expectedRange);
                refreshContext.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + selfJoin + ") ORDER BY ts, sym", plan);
                TestUtils.assertEquals(expectedRange, plan);
                refreshContext.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + lateral + ") ORDER BY ts", expectedRange);
                refreshContext.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + lateral + ") ORDER BY ts", plan);
                TestUtils.assertEquals(expectedRange, plan);
                TestUtils.printSql(engine, refreshContext, "SELECT sym, price, ts FROM base", plan);
                TestUtils.assertEquals("""
                        sym\tprice\tts
                        b\t4.0\t2024-01-02T05:00:00.000000Z
                        a\t5.0\t2024-01-02T05:30:00.000000Z
                        """, plan);
                TestUtils.printSql(engine, refreshContext, "SELECT sym, price, ts FROM base WHERE price > 4", plan);
                TestUtils.assertEquals("""
                        sym\tprice\tts
                        a\t5.0\t2024-01-02T05:30:00.000000Z
                        """, plan);
                TestUtils.printSql(engine, refreshContext, "EXPLAIN SELECT price, ts FROM base", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ----------------------------------------
                        | Id | Operation     | Table | Workers |
                        ----------------------------------------
                        |* 0 | Interval Scan | base  |       1 |
                        ----------------------------------------
                        
                          0 - intervals: ts in refresh range
                        
                        Note
                          - output ordered by ts
                        """), plan);
                TestUtils.printSql(engine, refreshContext, "SELECT sym, price, ts FROM base WHERE ts > '2024-01-02T05:10'", plan);
                TestUtils.assertEquals("""
                        sym\tprice\tts
                        a\t5.0\t2024-01-02T05:30:00.000000Z
                        """, plan);
                TestUtils.printSql(engine, refreshContext, "EXPLAIN SELECT price, ts FROM base WHERE ts > '2024-01-02T05:10'", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ----------------------------------------
                        | Id | Operation     | Table | Workers |
                        ----------------------------------------
                        |* 0 | Interval Scan | base  |       1 |
                        ----------------------------------------
                        
                          0 - intervals: ts > '2024-01-02T05:10'::TIMESTAMP AND ts in refresh range
                        
                        Note
                          - output ordered by ts
                        """), plan);
                TestUtils.printSql(engine, refreshContext, "EXPLAIN SELECT price, ts FROM base WHERE price > 1", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ----------------------------------------
                        | Id | Operation     | Table | Workers |
                        ----------------------------------------
                        |* 0 | Interval Scan | base  |       1 |
                        ----------------------------------------
                        
                          0 - intervals: ts in refresh range
                              filter: price > 1
                              read after filter: ts
                        
                        Note
                          - output ordered by ts
                        """), plan);
            }
        });
    }

    @Test
    public void testMaterializeKeepsTheErrorOfAFailingValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table json_input (j varchar)");
            execute("insert into json_input values ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000)
                    + "\"},{\"x\":3,\"s\":\"third\"}]')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "select u.x, u.s from json_input t, unnest(t.j columns(x int, s varchar)) u";
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 BatchView output = new BatchView(2); BatchRecord result = new BatchRecord()) {
                final BatchCopier copy = new BatchCopier(factory.getMetadata());
                output.open(null);
                copy.clear(output);
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertEquals(3, batch.remaining());
                // a copy reads no value: the value too large to extract stays an error of its cell in the copy
                batch.copyTo(copy, 0, 3, output);
                Assert.assertEquals(3, output.getRowCount());
                batch.copyTo(copy, 2, 3, output);
                Assert.assertEquals(4, output.getRowCount());
                Assert.assertEquals(3, batch.remaining());
                result.of(output);
                result.setRow(0);
                Assert.assertEquals(1, result.getInt(0));
                TestUtils.assertEquals("first", result.getVarcharA(1));
                result.setRow(1);
                Assert.assertEquals(2, result.getInt(0));
                final CairoException error = Assert.assertThrows(CairoException.class, () -> result.getVarcharA(1));
                TestUtils.assertContains(error.getFlyweightMessage(), "JSON UNNEST: value exceeds maximum size of 4096 bytes for column 's'");
                for (int row = 2; row < 4; row++) {
                    result.setRow(row);
                    Assert.assertEquals(3, result.getInt(0));
                    TestUtils.assertEquals("third", result.getVarcharA(1));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMixedRuntimeConstantKernelBindsBeforeInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_input (i LONG)");
            bindVariableService.setTimestamp(0, 0);
            for (String operand : new String[]{"$1", "dateadd('d',0,$1)"}) {
                final String sql = "SELECT i + (" + operand + "::timestamp_ns)::long FROM empty_input";
                try (RecordCursorFactory legacy = select(sql)) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2300-01-01"));
                        // RuntimeConstFunction defers non-critical runtime errors until a row evaluates the operand.
                        Assert.assertEquals("column\n", outcome(legacy));
                        Assert.assertEquals("column\n", outcome(batch));
                        execute("INSERT INTO empty_input VALUES (1)");
                        final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class, () -> print(legacy));
                        final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> print(batch));
                        TestUtils.assertEquals(expected.getFlyweightMessage(), actual.getFlyweightMessage());
                        bindVariableService.setTimestamp(0, 0);
                        Assert.assertEquals(outcome(legacy), outcome(batch));
                        execute("TRUNCATE TABLE empty_input");
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testMixedSwitchKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table switch_keys as (select x, x::decimal(12,2) d, "
                    + "to_long128(x,x+1) w, x::double f from long_sequence(4))");
            assertBatchMatchesLegacy("select case x when 1.25 then 9 when 2.0 then 7 when 3 then 5 else 4 end, "
                    + "case d when 2.00m then d when 3 then 9m end, "
                    + "case x when '2' then d when 3.0 then d end, case f when 2 then 1 when 2.000000001 then 9 else 7 end from switch_keys");
            assertBatchFailsLikeLegacy("select case f when 2 then 1 when 2.000000000001 then 9 else 7 end from switch_keys", "duplicate branch");
            assertSameRandomResult("select case rnd_int(1,4,0) when 2.25 then rnd_long() when 1 then rnd_long() "
                    + "when 3.0 then 8 else 2 end, rnd_int() from switch_keys");
        });
    }

    @Test
    public void testMixedTextAndBinaryEquality() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table eq_input (s string, t string, v varchar, k symbol, a binary, b binary)");
            execute("insert into eq_input values ('β😀','β😀','β😀','β😀',from_base64('AQAA'),from_base64('AQAA')), "
                    + "('','x','','',from_base64('AQAB'),from_base64('AQAA')), (null,null,null,null,null,null), "
                    + "('x',null,null,'X',from_base64('AQ=='),null)");
            assertBatch("select s=t ss, v=s vs, s=v sv, a=b bb, k=lower(s) ks from eq_input",
                    "ss\tvs\tsv\tbb\tks\ntrue\ttrue\ttrue\ttrue\ttrue\nfalse\ttrue\ttrue\tfalse\ttrue\n"
                            + "true\ttrue\ttrue\ttrue\ttrue\nfalse\tfalse\tfalse\tfalse\tfalse\n", null);
            assertBatchMatchesLegacy("select k='X', v='x', 'x'=s, s='x', 'x'=v, s!=cast(null as char), "
                    + "k=cast(null as char), s=cast('x' as char), k='β', v=cast('β' as char) from eq_input");
            bindVariableService.setChar(0, 'X');
            assertBatchMatchesLegacy("select k=$1, v=$1, s=$1, $1=v from eq_input");
            bindVariableService.setChar(0, (char) 0);
            assertBatchMatchesLegacy("select k=$1, v=$1, s=$1, $1=v from eq_input");
            assertSameRandomResult("select v=rnd_char(), rnd_char()=v, rnd_long() from eq_input");
            for (String op : new String[]{"=", "!=", "<>"}) {
                assertBatchMatchesLegacy("select v" + op + "s, s" + op + "v, s" + op + "t, a" + op + "b, "
                        + "a" + op + "null, lower(s)" + op + "k from eq_input");
            }
        });
    }

    @Test
    public void testNarrowIntegerComparedToCharacterLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE digits (b BYTE, h SHORT, i INT, l LONG)");
            execute("INSERT INTO digits VALUES (0,0,0,0),(1,1,1,1),(49,49,49,49),(-1,-1,-1,-1)");
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                assertBatchMatchesLegacy("SELECT b" + op + "'1','1'" + op + "b,h" + op + "'1','1'" + op + "h,"
                        + "i" + op + "'1','1'" + op + "i,l" + op + "'1','1'" + op + "l FROM digits");
            }
        });
    }

    @Test
    public void testNegatedNullLiteral() throws Exception {
        // -(NULL) is the intrinsic minus of every other operand type, so the batch engine lowers it as a number
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::DOUBLE d FROM long_sequence(3))");
            assertBatchMatchesLegacy("SELECT -NULL n, x - NULL m, -(d + NULL) p, x FROM t");
            assertBatchMatchesLegacy("SELECT x FROM t WHERE x > -NULL OR -NULL IS NULL");
        });
    }

    @Test
    public void testNegativeLimitIgnoresLegacyNegativeLimitCap() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE test_latched_counter() LIMIT -5")) {
                assertFactory("x\n9996\n9997\n9998\n9999\n10000\n", factory);
                // one pass over at most the table's rows: no counting pass that legacy's cap would choose
                Assert.assertTrue(String.valueOf(TestLatchedCounterFunctionFactory.getCount()), TestLatchedCounterFunctionFactory.getCount() <= 10_000);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            for (long limit : new long[]{0, 1024 * 1024}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try {
                    assertBatchMatchesLegacy("SELECT x FROM t WHERE x % 3 = 0 LIMIT -2_500");
                    assertBatchMatchesLegacy("SELECT x FROM t WHERE x % 3 = 0 LIMIT -2_500, -2");
                    assertBatchMatchesLegacy("SELECT x, ts FROM t WHERE x % 7 = 1 LIMIT -12_000");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    @Test
    public void testNestedGenerationFailuresReleaseEverything() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int a, timestamp_sequence('2024-01-01', 7_200_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String sql : new String[]{
                    "SELECT a FROM t WHERE a > (SELECT max(t.a) FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h)",
                    "SELECT a > (SELECT max(t.a) FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h) k FROM t",
                    "SELECT t.a FROM t LEFT JOIN (SELECT t.a FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h) x ON x.a = t.a",
                    "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.a + u.a > (SELECT max(t.a) FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h)",
                    "SELECT a FROM t UNION SELECT t.a FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h",
                    "SELECT a % 3 k, sum(CASE WHEN a > (SELECT max(t.a) FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h) THEN 1 END) s FROM t",
                    "SELECT a, sum(CASE WHEN a > (SELECT max(t.a) FROM t HORIZON JOIN (SELECT * FROM u WHERE a::string ~ '[') y LIST (0s) AS h) THEN 1 END) OVER () s FROM t"
            }) {
                assertException(sql, sql.indexOf("["), "Unclosed character class");
            }
            assertBatch("SELECT count() FROM t", "count\n20\n", null);
        });
    }

    @Test
    public void testNullAndEmptyOperandsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, lo TIMESTAMP, hi TIMESTAMP, d DECIMAL(10, 2), a DOUBLE[][])");
            execute("""
                    INSERT INTO t VALUES
                        (1, '2020-01-01', '2020-01-02', 1.00m, ARRAY[[1.0, 2.0]]),
                        (2, NULL, NULL, 2.00m, ARRAY[]::DOUBLE[][]),
                        (3, '2020-01-03', '2020-01-04', NULL, NULL)
                    """);
            for (String sql : new String[]{
                    // an untyped NULL is the NULL interval of the other side
                    "SELECT x, iv = NULL a, iv != NULL b, NULL = iv c, iv IS NULL d, iv IS NOT NULL e FROM (SELECT x, interval(lo, hi) iv FROM t)",
                    "SELECT x FROM t WHERE interval(lo, hi) IS NULL",
                    // nothing is between NULL and an instant
                    "SELECT x, lo BETWEEN (SELECT NULL) AND (SELECT max(hi) FROM t) a, lo BETWEEN (SELECT max(hi) FROM t) AND (SELECT NULL) b, "
                            + "lo NOT BETWEEN (SELECT NULL) AND (SELECT NULL) c FROM t",
                    "SELECT x FROM t WHERE lo BETWEEN (SELECT NULL) AND (SELECT max(hi) FROM t)",
                    // ARRAY[] is empty in every dimension of its type
                    "SELECT x, ARRAY[]::DOUBLE[][] e, a = ARRAY[]::DOUBLE[][] b, dim_length(ARRAY[]::DOUBLE[][][], 3) l FROM t",
                    "SELECT x FROM t WHERE a = ARRAY[]::DOUBLE[][]",
                    // 1.234 is no DECIMAL(10, 2): its arm is out of reach, and so is its sub-query of two rows
                    "SELECT x, CASE d WHEN 1.234m THEN x = (SELECT x::INT FROM long_sequence(2)) ELSE x = 1 END k FROM t",
                    "SELECT x, CASE d WHEN 1.234m THEN x + 1 END k FROM t",
                    "SELECT x, CASE d WHEN 1.234m THEN x + 1 ELSE 7::BYTE END k FROM t",
                    "SELECT x, CASE d WHEN 1.234m THEN 10 WHEN 2.00m THEN 20 END k, sum(CASE d WHEN 1.234m THEN x END) s FROM t"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
            }
        });
    }

    @Test
    public void testNullSimpleCaseDiscardsNestedArmInitializers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nested_null_args AS (SELECT x id,to_uuid(0L,x) u,x::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts)");
            final String arms = " THEN (CASE WHEN $1=t.ts THEN NULL END) ELSE (CASE WHEN $2=t.ts THEN NULL END) END";
            final String valid = "1970-01-01T00:00:00.000001Z";
            final String duplicate = "SELECT arg_max(CASE t.id WHEN 1 THEN NULL WHEN 1 THEN NULL ELSE NULL END,"
                    + "CASE WHEN t.id>0 THEN t.u END) FROM nested_null_args t";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (boolean simple : new boolean[]{true, false}) {
                        bindVariableService.setStr(0, valid);
                        bindVariableService.setStr(1, valid);
                        final String value = (simple ? "CASE t.id WHEN 1" : "CASE WHEN t.id>0") + arms;
                        final String sql = "SELECT arg_max(" + value + ",CASE WHEN t.id<0 THEN t.u END) FROM nested_null_args t";
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 4; open++) {
                                bindVariableService.setStr(0, open == 1 ? "first_bad" : valid);
                                bindVariableService.setStr(1, open == 1 || open == 2 ? "second_bad" : valid);
                                // All-NULL simple and searched CASE fold to NULL constant at bind time, discarding nested arm initializers.
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    Assert.assertEquals(sql, Numbers.LONG_NULL, cursor.getRecord().getTimestamp(0));
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                            }
                        }
                    }
                    try (RecordCursorFactory ignored = select(duplicate)) {
                        Assert.fail(duplicate);
                    } catch (SqlException failure) {
                        Assert.assertEquals(duplicate.lastIndexOf("1 THEN NULL"), failure.getPosition());
                        TestUtils.assertContains(failure.getFlyweightMessage(), "duplicate branch");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testNumericScalarCursorComparisonKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE scalar_left (i INT, l LONG, d DOUBLE)");
            execute("INSERT INTO scalar_left VALUES (1, 9007199254740993L, 1.5), (null,null,null), (3, 4, 3.5)");
            execute("CREATE TABLE scalar_right (i INT, l LONG, d DOUBLE)");
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("INSERT INTO scalar_right VALUES (2,9007199254740992L,1.5)");
                }
                for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                    for (String left : new String[]{"i", "l", "d"}) {
                        for (String right : new String[]{"i", "l", "d"}) {
                            final String value = "(SELECT " + right + " FROM scalar_right)";
                            assertBatchMatchesLegacy("SELECT " + left + op + value + ", " + value + op + left + " FROM scalar_left");
                        }
                    }
                }
            }
            assertBatchMatchesLegacy("SELECT l = (SELECT l FROM scalar_right), (SELECT l FROM scalar_right) < l, "
                    + "i < (SELECT d FROM scalar_right), d >= (SELECT i FROM scalar_right) FROM scalar_left");
            execute("INSERT INTO scalar_right VALUES (null,null,null)");
            assertBatchFailsLikeLegacy("SELECT i = (SELECT l FROM scalar_right) FROM scalar_left", "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testOperandTextLikeShapesMatchLegacy() throws Exception {
        // LIKE and ILIKE over each pattern shape: empty, '%' and '%%', a prefix, a suffix, an infix, and patterns that
        // match through a regular expression, over STRING, VARCHAR and SYMBOL values, with constants and bind variables
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_like AS (
                        SELECT x, CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN 'abc' WHEN 2 THEN 'xabcx' WHEN 3 THEN 'ÉCOLE' WHEN 4 THEN 'a_c'
                            WHEN 5 THEN '%lit' ELSE '' END s
                        FROM long_sequence(14)
                    )""");
            final String patterns = "'' p0, '%' p1, '%%' p2, 'a%' p3, '%c' p4, '%bc%' p5, 'abc' p6, 'a_c' p7, 'a\\_c' p8, '%a%c%' p9, 'a%c' p10, '\\%lit' p11, 'é%' p12, 'É%' p13, 'x%x' p14";
            for (String column : new String[]{"s", "s::VARCHAR", "s::SYMBOL"}) {
                for (String operation : new String[]{"LIKE", "ILIKE"}) {
                    final StringSink sql = new StringSink();
                    sql.put("SELECT x");
                    for (String pattern : patterns.split(", ")) {
                        final int alias = pattern.lastIndexOf(' ');
                        sql.put(", v ").put(operation).put(' ').put(pattern, 0, alias).put(pattern, alias, pattern.length());
                    }
                    sql.put(" FROM (SELECT x, ").put(column).put(" v FROM operand_text_like)");
                    assertBatchMatchesLegacy(sql.toString());
                }
            }
            for (String sql : new String[]{"SELECT x FROM operand_text_like WHERE s LIKE $1", "SELECT x FROM operand_text_like WHERE s::VARCHAR ILIKE $1"}) {
                assertOperandFixedRebinds(sql,
                        bindings -> bindings.setStr(0, "%c"),
                        bindings -> bindings.setStr(0, "a_c%"),
                        bindings -> bindings.setStr(0, ""),
                        bindings -> bindings.setStr(0, "é%"));
            }
        });
    }

    @Test
    public void testOperandWideValuesOfEverySourceMatchLegacy() throws Exception {
        // every wide value class reads a column, a constant, the kernel of a call and the function of a call no kernel
        // computes, with the NULL of its type: UUID and LONG128 halves, the NULL LONG256, GEOHASH -1, the DECIMAL
        // sentinels, NULL intervals and arrays
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_wide AS (
                        SELECT x, timestamp_sequence('2024-01-01', 3_600_000_000) ts,
                            CASE WHEN x % 4 = 0 THEN NULL ELSE to_uuid(x, -x) END u,
                            CASE WHEN x % 4 = 1 THEN NULL ELSE to_long128(x * 3, x) END l,
                            CASE WHEN x % 4 = 2 THEN NULL ELSE to_long256(x, 2 * x, 3 * x, -x) END w,
                            CASE WHEN x % 4 = 3 THEN NULL ELSE make_geohash(x * 7.0, x * 3.0, 5) END g1,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE make_geohash(x * 7.0, x * 3.0, 15) END g3,
                            CASE WHEN x % 5 = 1 THEN NULL ELSE make_geohash(x * 7.0, x * 3.0, 30) END g6,
                            CASE WHEN x % 5 = 2 THEN NULL ELSE make_geohash(x * 7.0, x * 3.0, 60) END g12,
                            CASE WHEN x % 3 = 0 THEN NULL ELSE ((x % 9) / 10.0)::DECIMAL(2, 1) END d8,
                            CASE WHEN x % 3 = 1 THEN NULL ELSE (x * 1.25)::DECIMAL(4, 2) END d16,
                            CASE WHEN x % 3 = 2 THEN NULL ELSE (x * 1.125)::DECIMAL(9, 3) END d32,
                            CASE WHEN x % 4 = 0 THEN NULL ELSE (x * 1000.0625)::DECIMAL(18, 4) END d64,
                            CASE WHEN x % 4 = 1 THEN NULL ELSE (x * 1.5)::DECIMAL(38, 6) END d128,
                            CASE WHEN x % 4 = 2 THEN NULL ELSE (x * 2.25)::DECIMAL(76, 10) END d256,
                            CASE WHEN x % 4 = 3 THEN NULL ELSE ARRAY[x::DOUBLE, -x::DOUBLE, x * 0.5] END a,
                            CASE WHEN x % 3 = 0 THEN NULL ELSE rnd_bin(2, 4, 0) END bin
                        FROM long_sequence(12)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            for (String sql : new String[]{
                    "SELECT x, u = to_uuid(x, -x) e, u = to_uuid(2, -2) c, u != 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' t, u = NULL n,"
                            + " u IN (to_uuid(3, -3), to_uuid(5, -5)) i, u::STRING s FROM operand_wide",
                    "SELECT x, COALESCE(u, to_uuid(0, 0)) c, CASE WHEN x % 2 = 0 THEN u ELSE to_uuid(x, x) END k,"
                            + " CASE WHEN x > 3 THEN l END m, l = to_long128(x * 3, x) e FROM operand_wide",
                    "SELECT x, w = to_long256(x, 2 * x, 3 * x, -x) e, w < to_long256(5, 0, 0, 0) t, w + w s, w::DOUBLE d,"
                            + " COALESCE(w, to_long256(0, 0, 0, 0)) c, NULLIF(w, to_long256(3, 6, 9, -3)) n, w IN (to_long256(1, 2, 3, -1), NULL) i,"
                            + " w::STRING r FROM operand_wide",
                    "SELECT x, g1 = make_geohash(x * 7.0, x * 3.0, 5) e, COALESCE(g3, make_geohash(1.0, 1.0, 15)) c, g6::STRING s,"
                            + " CASE WHEN x > 2 THEN g12 END k, g12::GEOHASH(4c) n, g6 = NULL z FROM operand_wide",
                    "SELECT x, g6 FROM operand_wide WHERE g6 WITHIN (#s, #t, #w) OR g12 WITHIN (#k)",
                    // a SWITCH over a key of each value class, which the key's reader writes for each row
                    "SELECT x, CASE u WHEN to_uuid(2, -2) THEN 1 WHEN NULL THEN 2 ELSE 0 END su, CASE w WHEN to_long256(3, 6, 9, -3) THEN 1 ELSE 0 END sw,"
                            + " CASE d64 WHEN 1000.0625m THEN 1 WHEN NULL THEN 2 ELSE 0 END sd, CASE d128 WHEN 3.000000m THEN 1 ELSE 0 END sx,"
                            + " CASE g6 WHEN make_geohash(14.0, 6.0, 30) THEN 1 ELSE 0 END sg,"
                            + " CASE bin WHEN NULL THEN 1 ELSE 0 END sb FROM operand_wide",
                    "SELECT x, d8 + d8 a, d16 * 2 m, d32 - d64 s, d128 / 3 q, d256 + d128 p, round(d64, 1) r, greatest(d32, d64) g,"
                            + " least(d8, d16) l FROM operand_wide",
                    "SELECT x, COALESCE(d128, 0::DECIMAL(38, 6)) c, COALESCE(d8, d8) e, NULLIF(d64, 3001.8750m) n, NULLIF(d16, d16) m,"
                            + " d128 > d64 g, d256 = d256 q, d32::DOUBLE f, d64::LONG o, d16::DECIMAL(10, 3) w, CASE WHEN x > 3 THEN d32 END k FROM operand_wide",
                    "SELECT x, interval_start(interval(ts, dateadd('s', x::INT, ts))) s, interval_end(interval(ts, dateadd('s', x::INT, ts))) e,"
                            + " interval(ts, dateadd('h', 1, ts)) = interval(ts, dateadd('m', 60, ts)) q, ts IN interval(ts, ts) i FROM operand_wide",
                    "SELECT x, a[2] e, a[1:2] s, array_sum(a) t, a * 2 m, array_count(a) n, CASE WHEN x > 2 THEN a END k,"
                            + " array_sum(a * 2) r FROM operand_wide",
                    // values a projection computes from its own earlier columns, which a filter above it reads
                    "SELECT * FROM (SELECT x, to_uuid(x, x) uu, uu u2, to_long256(x, x, x, x) ww, ww w2, d128 + 1 e, e e2, a * 2 aa, aa a2,"
                            + " make_geohash(x * 7.0, x * 3.0, 30) gg, gg g2 FROM operand_wide)"
                            + " WHERE u2 = to_uuid(3, 3) OR w2 = to_long256(2, 2, 2, 2) OR e2 > 10 OR a2[1] > 20 OR g2 = make_geohash(7.0, 3.0, 30)",
                    "SELECT x, sum(d64 * 2) OVER (ORDER BY ts) s, first_value(d128 + d128) OVER (PARTITION BY x % 3 ORDER BY ts) f FROM operand_wide"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testOrdinaryFilterBindingsAndNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (i int, other symbol)");
            execute("insert into jf values (null, 'a'), (2, 'b'), (4, 'a'), (6, 'b')");
            bindVariableService.setInt(0, 2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select i from jf where i >= $1 and i < 6")) {
                assertFactory("i\n2\n4\n", factory);
                bindVariableService.setInt(0, 3);
                assertFactory("i\n4\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrdinaryFilterRunsOnEveryDriver() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table jf as (select x from long_sequence(50_000))", context);
            context.changePageFrameSizes(512, 512);
            context.setQueryEngine(QueryEngine.BATCH);
            context.getBindVariableService().setLong(0, 5);
            try (RecordCursorFactory factory = compiler.compile("select x from jf where x < $1", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 1; i < 5; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(i, cursor.getRecord().getLong(0));
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testPreparedAdapterRebindsRuntimeConstantKernelOperands() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table encoded (s string, sep string)");
            execute("insert into encoded values ('yq==/qa==', '/')");
            bindVariableService.setInt(0, 0);
            bindVariableService.setStr(1, "yq==");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "select from_base64(upper(split_part(s, sep, $1 + 0))), from_base64(upper($2)) from encoded";
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "field position must not be zero");
                }
                for (int i = 1; i <= 2; i++) {
                    bindVariableService.setInt(0, i);
                    bindVariableService.setStr(1, i == 1 ? "qa==" : "yq==");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(i == 1 ? 'a' : '@', cursor.getRecord().getBin(0).byteAt(0));
                        Assert.assertEquals(i == 1 ? '@' : 'a', cursor.getRecord().getBin(1).byteAt(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPrimitiveCastKernels() throws Exception {
        assertMemoryLeak(() -> {
            final String[] types = {"boolean", "byte", "short", "char", "int", "long", "float4", "double", "date", "timestamp", "timestamp_ns"};
            execute("CREATE TABLE pc (b BOOLEAN, y BYTE, s SHORT, c CHAR, i INT, l LONG, f FLOAT, d DOUBLE, m DATE, u TIMESTAMP, n TIMESTAMP_NS)");
            final double[] fp = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0, 0.75, -128.5,
                    127.5, 32768, -32769, (float) Integer.MAX_VALUE, Integer.MAX_VALUE + 0.5, (double) Long.MAX_VALUE, Math.nextUp((double) Long.MAX_VALUE), Double.MAX_VALUE};
            final long[] ints = {0, -1, 127, -129, Integer.MIN_VALUE, Long.MIN_VALUE, Long.MAX_VALUE};
            try (TableWriter writer = getWriter("pc")) {
                for (int i = 0; i < fp.length; i++) {
                    final long v = ints[i % ints.length];
                    final TableWriter.Row row = writer.newRow();
                    row.putBool(0, i % 2 == 0);
                    row.putByte(1, (byte) v);
                    row.putShort(2, (short) v);
                    row.putChar(3, (char) ('0' + i % 2));
                    row.putInt(4, (int) v);
                    row.putLong(5, v);
                    row.putFloat(6, (float) fp[i]);
                    row.putDouble(7, fp[i]);
                    final long time = i == 0 ? Numbers.LONG_NULL : (i - 7L) * 1_001;
                    row.putDate(8, time);
                    row.putTimestamp(9, time);
                    row.putTimestamp(10, time);
                    row.append();
                }
                writer.commit();
            }
            for (char column : "byscilfdmun".toCharArray()) {
                final StringBuilder sql = new StringBuilder("SELECT ");
                for (int i = 0; i < types.length; i++) {
                    if (i > 0) {
                        sql.append(',');
                    }
                    sql.append(column).append("::").append(types[i]).append(" v").append(i);
                }
                assertBatchMatchesLegacy(sql.append(" FROM pc").toString());
            }
            assertBatchMatchesLegacy("SELECT l::date::timestamp::long, l::timestamp_ns::timestamp::long FROM pc");
        });
    }

    @Test
    public void testPrimitiveCastsPreserveRequiredRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc_err (i INT, c CHAR, u TIMESTAMP, m DATE)");
            execute("INSERT INTO pc_err VALUES (1,'1',-1001,-1001),(2,'0',null,null),(3,'Ａ','2300-01-01','2300-01-01')");
            assertBatchMatchesLegacy("SELECT c::int, c::boolean, u::timestamp_ns, m::timestamp_ns FROM pc_err WHERE i < 3");
            assertBatchMatchesLegacy("SELECT i FROM pc_err WHERE i=3 OR c::boolean");
            assertBatchMatchesLegacy("SELECT i FROM pc_err WHERE i<3 AND c::boolean");
            for (String expr : new String[]{"c::boolean", "c::byte", "c::short", "c::int", "c::long", "c::float4", "c::double", "c::date",
                    "c::timestamp", "c::timestamp_ns", "u::timestamp_ns", "m::timestamp_ns"}) {
                final String sql = "SELECT i, " + expr + " v FROM pc_err";
                assertBatchMatchesLegacy(sql + " LIMIT 2");
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select(sql)) {
                    printRowsBeforeError(factory, expected);
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    printRowsBeforeError(factory, actual);
                    TestUtils.assertEquals(expr, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testPrimitiveComparisonKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc_cmp (b BOOLEAN, t BOOLEAN, y BYTE, z BYTE, s SHORT, h SHORT, c CHAR, a CHAR, "
                    + "l LONG, i INT, d DATE, m DATE, u TIMESTAMP, n TIMESTAMP_NS, x IPV4, v IPV4)");
            execute("INSERT INTO pc_cmp VALUES "
                    + "(true,false,-1,127,-32000,1,'1','Ａ',1,10,-1,0,-1,-1001,'255.255.255.255','127.0.0.1'),"
                    + "(false,true,127,-1,1,-32000,'Ａ','0',9,12,0,1,0,-1,'127.0.0.1','255.255.255.255'),"
                    + "(true,true,0,0,2,2,'0','0',0,null,1,1,1,1000,'128.0.0.1','128.0.0.1'),"
                    + "(false,false,0,0,0,0,null,null,null,null,null,null,null,null,null,null)");
            execute("ALTER TABLE pc_cmp ADD COLUMN text STRING, digits VARCHAR, name SYMBOL");
            execute("UPDATE pc_cmp SET text='1', digits='1', name='1' WHERE l IS NOT NULL");
            assertBatchMatchesLegacy("SELECT y=text, digits=y, s=digits, l=digits, u=c, n=c, c=d, s<c, name<c FROM pc_cmp");
            bindVariableService.setStr("ip", "128.0.0.1");
            bindVariableService.setStr("tm", "1969-12-31T23:59:59.999999999Z");
            for (String op : new String[]{"=", "!=", "<>", "<", ">", "<=", ">="}) {
                final String[] pairs = {"y z", "s h", "c a", "d m", "u n", "n u", "d n", "x v", "v :ip",
                        ":ip x", "u :tm", ":tm u", "n :tm", "x '128.0.0.1'", "'128.0.0.1' x"};
                final StringBuilder sql = new StringBuilder("SELECT ");
                for (int j = 0; j < pairs.length; j++) {
                    final String[] cols = pairs[j].split(" ");
                    if (j > 0) {
                        sql.append(',');
                    }
                    sql.append(cols[0]).append(op).append(cols[1]).append(" v").append(j);
                }
                assertBatchMatchesLegacy(sql.append(" FROM pc_cmp").toString());
            }
            for (String op : new String[]{"=", "!=", "<>"}) {
                assertBatchMatchesLegacy("SELECT b" + op + "t, b" + op + "'T', l" + op + "c, i" + op + "'10', y" + op + "NULL, s" + op + "NULL, "
                        + "b" + op + "NULL, c" + op + "NULL, x" + op + "NULL, 'T'" + op + "b, c" + op + "l, '10'" + op + "i FROM pc_cmp");
            }
            assertBatchMatchesLegacy("SELECT x='128.0.0.1'::symbol, :ip::symbol>=x, x!=:ip::symbol FROM pc_cmp");
            assertBatchMatchesLegacy("SELECT x FROM pc_cmp WHERE NOT(x < v) AND (c >= a OR n = u)");
        });
    }

    @Test
    public void testPrimitiveComparisonReopenAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc_time (i INT, t TIMESTAMP, n TIMESTAMP_NS, d DATE, x IPV4)");
            execute("INSERT INTO pc_time VALUES (1,-1,-1001,-1,'255.255.255.255'),(2,0,0,0,null),(3,null,null,null,'127.0.0.1')");
            bindVariableService.setStr(0, null);
            bindVariableService.setVarchar(1, null);
            final String sql = "SELECT i, t=$1, t<=$1, $1>=t, t>$1, $1<t, n=$1, x>=$2, d=$1 FROM pc_time";
            try (RecordCursorFactory legacy = select(sql)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql)) {
                    for (String time : new String[]{null, "1969-12-31T23:59:59.999999999Z", "1970-01-01", "bad", "1971"}) {
                        bindVariableService.setStr(0, time);
                        for (String addr : new String[]{null, "128.0.0.1", "bad", "255.255.255.255"}) {
                            bindVariableService.setVarchar(1, addr == null ? null : new Utf8String(addr));
                            if ("bad".equals(time) || "bad".equals(addr)) {
                                Assert.assertEquals(failureOf(legacy), failureOf(batch));
                            } else {
                                Assert.assertEquals(outcome(legacy), outcome(batch));
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 0);
            execute("CREATE TABLE pc_empty (n TIMESTAMP_NS)");
            for (String op : new String[]{"=", "<"}) {
                for (String operand : new String[]{"$1", "dateadd('d',0,$1)"}) {
                    final String query = "SELECT n" + op + operand + " FROM pc_empty";
                    try (RecordCursorFactory legacy = select(query)) {
                        final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory batch = select(query)) {
                            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2300-01-01"));
                            final String expected = failureOf(legacy);
                            if ("=".equals(op)) {
                                Assert.assertNotNull(expected);
                            }
                            Assert.assertEquals(query, expected, failureOf(batch));
                            bindVariableService.setTimestamp(0, 0);
                            Assert.assertEquals(outcome(legacy), outcome(batch));
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine2);
                        }
                    }
                }
            }
            execute("INSERT INTO pc_time VALUES (4,'2300-01-01',0,0,null)");
            for (String expr : new String[]{"t=n", "n=t", "n>=t", "t>n"}) {
                final String query = "SELECT i, " + expr + " v FROM pc_time";
                assertBatchMatchesLegacy(query + " LIMIT 3");
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                try (RecordCursorFactory factory = select(query)) {
                    printRowsBeforeError(factory, expected);
                }
                final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(query)) {
                    printRowsBeforeError(factory, actual);
                    TestUtils.assertEquals(expr, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine3);
                }
            }
        });
    }

    @Test
    public void testPrimitiveConditionalKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cond (i INT, l LONG, d DOUBLE, c CHAR, b BOOLEAN, t TIMESTAMP, n TIMESTAMP_NS, x IPV4, s VARCHAR)");
            execute("INSERT INTO cond VALUES (1,-2,1.25,'1',true,-1,-1001,'128.0.0.1','128.0.0.1'),"
                    + "(null,1,null,'2',false,null,1001,null,'255.255.255.255'),(3,null,2.5,null,true,1,null,'1.0.0.1',null)");
            assertBatchMatchesLegacy("SELECT nullif(i,1),nullif(l,i),nullif(d,l),nullif(c,'1'),nullif(x,s),"
                    + "coalesce(i,l,8),coalesce(d,i),coalesce(t,n),coalesce(x,s),"
                    + "case when b then t else n end,case when b then x else s end,case when i=1 then d when b then i else l end,"
                    + "case i when 1 then d when 3 then l else i end,case s when '128.0.0.1' then 7 else 8 end FROM cond");
            assertBatchMatchesLegacy("SELECT case x when '1.0.0.1'::ipv4 then x else null end, "
                    + "case when b then s else 'missing' end, coalesce(s,'missing'), "
                    + "case s when '1.0.0.1' then 'matched' else s end FROM cond");
            assertBatchMatchesLegacy("SELECT i FROM cond WHERE case when b then i in (1,3) else false end");
            assertBatchMatchesLegacy("SELECT case when b then i else c::int end, coalesce(i,c::int),"
                    + "case i when 1 then 10 when 3 then 18 else c::int end FROM cond");
            assertSameRandomResult("SELECT case when rnd_boolean() then rnd_int() else i end, nullif(rnd_long(),l), rnd_long() FROM cond");
        });
    }

    @Test
    public void testProjectedDecimalsOfFewerDigitsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::DECIMAL(2, 0) d8, (x / 8.0)::DECIMAL(9, 3) d32 FROM long_sequence(9))");
            // the engine computes the values with fewer digits than their type has
            for (String value : new String[]{
                    "9::DECIMAL(2)", "9::DECIMAL(18, 4)", "1.5m::DECIMAL(38, 10)", "x::DECIMAL(4)", "d8 * d8", "d8 * d32", "(d8 * d32)::DECIMAL(18, 4)",
                    "d32::DECIMAL(18, 4)", "-d8", "CASE WHEN x > 2 THEN d8 ELSE 1m END"
            }) {
                final String from = " FROM (SELECT x, " + value + " v FROM t)";
                for (String sql : new String[]{
                        "SELECT v" + from,
                        "SELECT v + 1m w" + from,
                        "SELECT v::DECIMAL(30, 10) w" + from,
                        "SELECT v::STRING w" + from,
                        "SELECT x" + from + " WHERE v > 1m",
                        "SELECT v, sum(v) s, max(v) m" + from,
                        "SELECT v" + from + " UNION SELECT d32 FROM t",
                        "SELECT d8 FROM t UNION ALL SELECT v" + from,
                        "SELECT l.x, z.x z FROM (SELECT x, v" + from + ") l JOIN (SELECT x, v" + from + ") z ON l.v = z.v",
                        "SELECT v, x" + from + " ORDER BY v DESC, x"
                }) {
                    assertBatchMatchesLegacyUnordered(sql);
                }
            }
        });
    }

    @Test
    public void testProjectionReferences() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE x::INT END a, rnd_varchar(1, 8, 3) v, rnd_symbol('p', 'q', NULL) s,
                            rnd_double_array(1, 2) arr, (x * 1.5)::DECIMAL(12, 2) dc, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : new String[]{
                        "SELECT a + 1 AS b, b * 2 AS c, ts FROM t",
                        "SELECT a, a + 1 AS b, b + 2 AS c, c + 4 AS d FROM t",
                        "SELECT a + 1 AS x, a + 2 AS y, x + y AS z FROM t",
                        // an earlier column read as it is, and an output that takes an input's name
                        "SELECT a * 2 AS k, k FROM t",
                        "SELECT a + 1 AS b, b * 2 AS a FROM t",
                        "SELECT upper(v) AS u, u || '_' || u AS w FROM t",
                        "SELECT concat(s, '!')::SYMBOL AS u, u || '?' AS w, s FROM t",
                        "SELECT arr, arr[1] AS f, f * 2 AS d FROM t",
                        "SELECT dc * 2 AS d2, d2 + dc AS d3 FROM t",
                        "SELECT sum(c) s, count() n FROM (SELECT a + 1 AS b, b * 2 AS c FROM t)",
                        "SELECT * FROM (SELECT a + 1 AS b, b * 2 AS c, ts FROM t) WHERE c > 100",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t ORDER BY c DESC, b LIMIT 5",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t LIMIT -3",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t WHERE s = 'p' AND a > 4_000",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t WHERE a = 1",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t WHERE a < 0",
                        "SELECT a + 1 AS b, b * 2 AS c FROM t UNION ALL SELECT a, a FROM t WHERE a < 10",
                        "SELECT l.b, r.c FROM (SELECT a + 1 AS b FROM t WHERE a < 100) l JOIN (SELECT a AS k, k + 1 AS b2, b2 * 2 AS c FROM t) r ON l.b = r.b2",
                        "SELECT b, count() n FROM (SELECT a % 3 AS m, m + 1 AS b FROM t) ORDER BY b",
                        "SELECT b, row_number() OVER (PARTITION BY b ORDER BY ts) rn FROM (SELECT a % 3 AS m, m + 1 AS b, ts FROM t)",
                        "WITH r AS (SELECT a + 1 AS b, b * 2 AS c FROM t) SELECT c FROM r WHERE b < 20"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            assertBindingsMatchLegacy("SELECT $1 + a AS b, b * $2 AS c FROM t", new long[][]{{1, 2}, {-5, 3}, {Numbers.LONG_NULL, 1}});
            assertExplain("SELECT a + 1 AS b, b * 2 AS c, ts FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [a + 1 AS b, b * 2 AS c, ts]
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testProjectionReferencesParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(300_000))", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT x + 1 AS b, b * 2 AS c, v || '!' AS w, w || w AS ww FROM big WHERE x % 7 <> 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT interval(0, x) i, i <> interval(0, 7) b FROM big WHERE x % 3 <> 0");
        });
    }

    @Test
    public void testResultCursorReportsKnownCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(9))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory limited = select("SELECT x FROM t LIMIT -4,-1");
                    RecordCursorFactory filtered = select("SELECT x FROM t WHERE x > 3");
                    RecordCursor known = limited.getCursor(sqlExecutionContext);
                    RecordCursor unknown = filtered.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(3, known.size());
                Assert.assertEquals(-1, unknown.size());
                for (long x = 6; x <= 8; x++) {
                    Assert.assertTrue(known.hasNext());
                    Assert.assertEquals(x, known.getRecord().getLong(0));
                    Assert.assertEquals(3, known.size());
                }
                Assert.assertFalse(known.hasNext());
                Assert.assertTrue(unknown.hasNext());
                Assert.assertEquals(4, unknown.getRecord().getLong(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessCopyMapsNullExtendedRowsOntoItsNullRow() throws Exception {
        // a block join over a copy maps the rows it NULL-extends onto the NULL row of the copy's chunk, with the rows it
        // joins: the rows that join one row of the copy read its value in place, not copies of it
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(6))", context);
            final String sql = "SELECT l.x, r.y, r.v FROM l LEFT JOIN (SELECT x::INT y, ('value of row ' || x)::VARCHAR v FROM long_sequence(4)) r "
                    + "ON l.x < r.y";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowAccessBlockJoin(compiler, context, sql);
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, actual);
                TestUtils.assertEquals("""
                        x\ty\tv
                        1\t2\tvalue of row 2
                        1\t3\tvalue of row 3
                        1\t4\tvalue of row 4
                        2\t3\tvalue of row 3
                        2\t4\tvalue of row 4
                        3\t4\tvalue of row 4
                        4\tnull\t
                        5\tnull\t
                        6\tnull\t
                        """, actual);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    // the address of the value of each joined row of the copy, by its y
                    final LongList addresses = new LongList();
                    addresses.setAll(5, 0);
                    int joined = 0;
                    int nullExtended = 0;
                    while (cursor.hasNext()) {
                        final int y = record.getInt(1);
                        final Utf8Sequence value = record.getVarcharA(2);
                        if (y == Numbers.INT_NULL) {
                            Assert.assertNull(value);
                            nullExtended++;
                            continue;
                        }
                        joined++;
                        if (addresses.getQuick(y) == 0) {
                            addresses.setQuick(y, value.ptr());
                        } else {
                            Assert.assertEquals("y=" + y, addresses.getQuick(y), value.ptr());
                        }
                    }
                    Assert.assertEquals(6, joined);
                    Assert.assertEquals(3, nullExtended);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessNullExtendedRowsOfEveryTypeMatchLegacy() throws Exception {
        // frames of up to 3_000 rows hold a range of 2_048 rows and one of the rest; the copies hold chunks of 2_048
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (k INT)", context);
            // even keys from 2 to 40_000 join one row of r, the others none
            engine.execute("INSERT INTO l VALUES (-4), (2), (3), (4_096), (4_097), (4_098), (9_999), (10_000), (20_000), (39_998), (40_000), (40_002), "
                    + "(7), (8), (1), (0)", context);
            engine.execute("""
                    CREATE TABLE r AS (
                        SELECT (x * 2)::INT id, x % 2 = 0 bo, (x % 100)::BYTE bt, x::SHORT sh, rnd_char() ch, x * 3 lg, CAST(x / 4.0 AS FLOAT) f,
                            x / 8.0 d, (x * 86_400_000)::DATE dt, ('s' || (x % 5))::SYMBOL sym, ('str' || x)::STRING str,
                            ('载荷' || x)::VARCHAR vc, rnd_bin(1, 8, 0) bin, rnd_uuid4() u, rnd_long256() l256, rnd_ipv4() ip,
                            rnd_geohash(5) g1, rnd_geohash(20) g4, rnd_geohash(40) g8, (x * 1.5)::DECIMAL(18, 3) dc,
                            (x * 7)::DECIMAL(38, 4) dc2, ARRAY[x::DOUBLE, -x::DOUBLE] arr, timestamp_sequence(0, 10_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE r CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String on = " ON c.id >= l.k AND c.id < l.k + 1";
            // the frames of the table, those a filter selects, and a copy of a pipeline
            for (String copy : new String[]{"r", "(SELECT * FROM r WHERE id % 3 <> 1)", "(SELECT * FROM r LIMIT 19_000)"}) {
                for (String sql : new String[]{"SELECT l.k, c.* FROM l LEFT JOIN " + copy + " c" + on, "SELECT l.k, c.* FROM l FULL JOIN " + copy + " c" + on,
                        "SELECT c.*, l.k FROM " + copy + " c RIGHT JOIN l" + on}) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertRowAccessBlockJoin(compiler, context, sql);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            }
        });
    }

    @Test
    public void testRowAccessReplayedRangesMapNullExtendedRowsLikeLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            // 59_999 joins the last row of d, 100_000 none, then 59_998 the last row again: its batch starts with the
            // NULL-extended row of 100_000 and maps it, with the row it joins, onto a replayed range
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (59_999), (100_000), (59_998), (-1)", context);
            // a copy of d takes more than 15 MB
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(512) + "'::varchar v FROM long_sequence(30_000))", context);
            final String sql = "SELECT l.x, d.y, length(d.v) n FROM l LEFT JOIN (SELECT y * 2 y, v FROM r) d ON l.x < d.y AND l.x > 59_997";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "v", 8L << 20, 4));
                for (int pass = 0; pass < 2; pass++) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record row = cursor.getRecord();
                        while (cursor.hasNext()) {
                            actual.put(row.getInt(0)).put('\t').put(row.getInt(1)).put('\t').put(row.getInt(2)).put('\n');
                        }
                    }
                    // the length of a NULL VARCHAR is -1
                    TestUtils.assertEquals("59999\t60000\t512\n100000\tnull\t-1\n59998\t60000\t512\n-1\tnull\t-1\n", actual);
                    Assert.assertNull(context.getMemoryTracker());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowErrorsFollowTheRowsBeforeThem() throws Exception {
        // an operator that fails on a row first delivers the rows before it, so LIMIT that stops before the row succeeds;
        // legacy's serial execution is the oracle: long_sequence() runs its filters serially
        assertMemoryLeak(() -> {
            final String castAt = "(CASE WHEN x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::TIMESTAMP::TIMESTAMP_NS";
            final String dateCastAt = "(CASE WHEN x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::DATE::TIMESTAMP_NS";
            // reads the order-sensitive r, which is always true, so the filter cannot move below it
            final String rCastAt = "(CASE WHEN r AND x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::TIMESTAMP::TIMESTAMP_NS";
            final String[] queries = {
                    "SELECT x, " + castAt.formatted(70) + " b FROM long_sequence(3_000)",
                    "SELECT x, " + castAt.formatted(2_100) + " b FROM long_sequence(3_000)",
                    "SELECT x, " + castAt.formatted(1) + " b FROM long_sequence(3_000)",
                    "SELECT x FROM long_sequence(3_000) WHERE " + castAt.formatted(130) + " > 0",
                    "SELECT x FROM long_sequence(3_000) WHERE " + castAt.formatted(1) + " > 0",
                    "SELECT x FROM long_sequence(3_000) WHERE x > 120 AND " + castAt.formatted(130) + " > 0",
                    // the earlier row fails first, and on one row the left column does
                    "SELECT " + castAt.formatted(10) + " a, " + dateCastAt.formatted(5) + " b FROM long_sequence(20)",
                    "SELECT " + castAt.formatted(5) + " a, " + dateCastAt.formatted(10) + " b FROM long_sequence(20)",
                    "SELECT " + castAt.formatted(5) + " a, " + dateCastAt.formatted(5) + " b FROM long_sequence(20)",
                    // an order-sensitive projection evaluates row by row, and with a filter that reads it
                    "SELECT x, rnd_long(1, 2, 0) > 0 r, " + castAt.formatted(70) + " b FROM long_sequence(3_000)",
                    "SELECT x, rnd_long(1, 2, 0) > 0 r, " + castAt.formatted(1) + " b FROM long_sequence(3_000)",
                    "SELECT x, r FROM (SELECT x, rnd_long(1, 2, 0) > 0 r FROM long_sequence(20)) WHERE " + rCastAt.formatted(7) + " > 0",
                    "SELECT x, r FROM (SELECT x, rnd_long(1, 2, 0) > 0 r FROM long_sequence(20)) WHERE " + rCastAt.formatted(1) + " > 0",
                    // a column that reads an earlier column of the projection
                    "SELECT x + 0 y, " + castAt.formatted(70).replace("x =", "y =") + " b, b c FROM long_sequence(3_000)",
                    "SELECT " + castAt.formatted(5) + " a, a b FROM long_sequence(20)",
                    "SELECT x, " + castAt.formatted(70) + " b FROM long_sequence(3_000) LIMIT 69",
                    "SELECT x FROM long_sequence(3_000) WHERE " + castAt.formatted(130) + " > 0 LIMIT 129",
                    "SELECT u.value FROM long_sequence(3_000), UNNEST(ARRAY[" + castAt.formatted(70) + "::LONG::DOUBLE]) u",
                    "SELECT u.value FROM long_sequence(3_000), UNNEST(ARRAY[" + castAt.formatted(1) + "::LONG::DOUBLE]) u",
                    "SELECT u.value FROM long_sequence(3_000), UNNEST(ARRAY[" + castAt.formatted(70) + "::LONG::DOUBLE]) u LIMIT 69"
            };
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            for (String sql : queries) {
                try (RecordCursorFactory factory = select(sql)) {
                    printRowsBeforeError(factory, expected);
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    printRowsBeforeError(factory, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                    // the operator raises the error once, and a new execution runs again
                    printRowsBeforeError(factory, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testRuntimeIntervals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            bindVariableService.clear();
            for (String bound : new String[]{"2024-01-02T05:30:00.000000Z", "2024-01-05", "2030-01-01", "1970-01-01"}) {
                bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor(bound));
                assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts > $1", "ts");
                assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts > $1 AND a % 3 = 0 LIMIT 5", "ts");
                assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts BETWEEN $1 AND dateadd('d', 2, $1)", "ts");
            }
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts > $1", "ts");
            setCurrentMicros(MicrosTimestampDriver.floor("2024-01-06T12:00:00.000000Z"));
            assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts > dateadd('d', -2, now())", "ts");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong("bound", -MicrosTimestampDriver.floor("2024-01-02T01:00"));
            try (
                    RecordCursorFactory factory = select("SELECT a FROM t WHERE ts BETWEEN $1 AND $2");
                    RecordCursorFactory computed = select("SELECT a FROM t WHERE ts >= abs(:bound)::timestamp LIMIT 1")
            ) {
                assertFactory("a\n26\n", computed);
                bindVariableService.setLong("bound", MicrosTimestampDriver.floor("2024-01-08T05:00"));
                assertFactory("a\n174\n", computed);
                bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-02T01:00"));
                bindVariableService.setTimestamp(1, MicrosTimestampDriver.floor("2024-01-02T03:00"));
                assertFactory("a\n26\n27\n28\n", factory);
                bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-08T05:00"));
                bindVariableService.setTimestamp(1, MicrosTimestampDriver.floor("2024-01-09T05:00"));
                assertFactory("a\n174\n175\n176\n177\n178\n179\n180\n181\n182\n183\n184\n185\n186\n187\n188\n189\n190\n191\n192\n193\n194\n195\n196\n197\n198\n", factory);
                bindVariableService.setTimestamp(1, MicrosTimestampDriver.floor("2024-01-07T22:00"));
                assertFactory("a\n167\n168\n169\n170\n171\n172\n173\n174\n", factory);
                bindVariableService.setTimestamp(1, Numbers.LONG_NULL);
                assertFactory("a\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-03"));
            assertExplain("SELECT a, ts FROM t WHERE ts > $1", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts > $1
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT a, ts FROM t WHERE ts > $1 AND ts < dateadd('d', 1, $1)", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts > $1 AND ts < dateadd('d', 1, $1)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT a, ts FROM t WHERE ts > $1 AND a > 0", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts > $1
                          filter: a > 0
                          dictionary filter: a > 0
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testServesInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x'), ('2024-01-02T00:00:00.000000Z', 2, 'y')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            execute("INSERT INTO u SELECT ts, a * 10, s FROM t WHERE a > 1");
            execute("CREATE TABLE w AS (SELECT ts, a, s FROM t WHERE s = 'x') TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertQuery("SELECT * FROM u UNION ALL SELECT * FROM w")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\ta\ts
                            2024-01-02T00:00:00.000000Z\t20\ty
                            2024-01-01T00:00:00.000000Z\t1\tx
                            """);
        });
    }

    @Test
    public void testSharedObjectDriversReleasedEarlyLeaveSharedObjectsToTheOthers() throws Exception {
        // a copy that the memory limit cannot hold reads its input again by block, one driver at a time, so the segment
        // releases its other drivers before they start and runs on its first one, which then reads the build, the copy
        // and the counts that the drivers built first share, the execution building the stages the last driver first:
        // the segment owns the build and the copy, which no release of a driver frees, and the count of each driver
        // reads the probe of its own driver. d.y = 2 * r.y for r.y 1..30,000 and l.x is 0, 1 and 4: u.k matches l.x 0
        // and 1, for 4 and 6 rows of d.y < 4 * l.x + 10; the 90,000 pairs of u and d match l.x 4 at d.y 4, once for
        // each row of u, and l.x 0 and 1 match none
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (0), (1), (4)", context);
            // a copy of d takes more than 15 MB
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(512) + "'::varchar v FROM long_sequence(30_000))", context);
            engine.execute("CREATE TABLE u AS (SELECT (x - 1)::INT k FROM long_sequence(3))", context);
            final String rows = "SELECT u.k, l.x, d.y, length(d.v) n FROM u JOIN l ON u.k = l.x JOIN (SELECT y * 2 y, v FROM r) d ON d.y < l.x * 4 + 10";
            // the hint has the larger input built
            final String count = "SELECT /*+ leading(u d) */ count() FROM u JOIN (SELECT y * 2 y, v FROM r) d ON length(d.v) > u.k RIGHT JOIN l ON d.y = l.x";
            final String rowsPlan = explainBatch(compiler, context, rows);
            TestUtils.assertContains(rowsPlan, "Cross Join       |       |       4");
            TestUtils.assertContains(rowsPlan, "Hash Join      |       |       4");
            TestUtils.assertContains(explainBatch(compiler, context, count), "Partial Group By       |       |       4");
            final StringSink expectedRows = new StringSink();
            expectedRows.put("k\tx\ty\tn\n");
            for (int x = 0; x < 2; x++) {
                for (int y = 2; y < x * 4 + 10; y += 2) {
                    expectedRows.put(x).put('\t').put(x).put('\t').put(y).put("\t512\n");
                }
            }
            TestUtils.assertEquals(expectedRows, printRows(compiler, context, rows, QueryEngine.LEGACY));
            TestUtils.assertEquals("count\n5\n", printRows(compiler, context, count, QueryEngine.LEGACY));
            engine.getBatchTestHooks().setLaneOrderReversed(true);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{rows, count}) {
                    final CharSequence expected = sql == rows ? expectedRows : "count\n5\n";
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "v", 8L << 20, 4));
                        try {
                            // the execution the plan built as it was described, and one the open of a second query builds
                            try (
                                    SqlExecutionContextImpl other = TestUtils.createSqlExecutionCtx(engine, context.getSharedQueryWorkerCount());
                                    RecordCursor first = factory.getCursor(context);
                                    RecordCursor second = factory.getCursor(other)
                            ) {
                                final StringSink actual = new StringSink();
                                for (int execution = 0; execution < 2; execution++) {
                                    final RecordCursor cursor = execution == 0 ? second : first;
                                    for (int pass = 0; pass < 2; pass++) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                        TestUtils.assertEquals(sql, expected, actual);
                                        cursor.toTop();
                                    }
                                }
                            }
                            Assert.assertNull(context.getMemoryTracker());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                engine.getBatchTestHooks().setLaneOrderReversed(false);
            }
        });
    }

    @Test
    public void testShowCreateDatabaseOrdersObjectsLikeLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // m_mv joins z_join, which sorts after it: only the plan of m_mv's query shows that it reads z_join
            execute("CREATE TABLE a_base (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE z_join (ts TIMESTAMP, k SYMBOL, label STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW m_mv WITH BASE a_base AS (SELECT a_base.ts, z_join.label, avg(a_base.v) v FROM a_base JOIN z_join ON k SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE TABLE base (ts TIMESTAMP, s SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW b_mv AS (SELECT ts, s, avg(v) v FROM base SAMPLE BY 1d) PARTITION BY DAY");
            execute("CREATE VIEW a_view AS (SELECT ts, s FROM b_mv)");
            drainWalAndMatViewQueues();
            // the assertion helpers clear the engine, and with it the graph of views, so the dumps print directly
            for (String sql : new String[]{"SHOW CREATE DATABASE", "SHOW CREATE DATABASE INCLUDE (MATERIALIZED_VIEWS)"}) {
                final StringSink legacy = new StringSink();
                printSql(sql, legacy);
                final String text = legacy.toString();
                Assert.assertTrue(text.indexOf("CREATE TABLE 'z_join'") < text.indexOf("CREATE MATERIALIZED VIEW 'm_mv'"));
                Assert.assertTrue(text.indexOf("CREATE MATERIALIZED VIEW 'b_mv'") < text.indexOf("CREATE MATERIALIZED VIEW 'm_mv'"));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink batch = new StringSink();
                    printSql(sql, batch);
                    TestUtils.assertEquals(legacy, batch);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSkippedConditionalGetterStillInitializes() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("create table masks as (select x from long_sequence(3))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong(0, 0);
            final String sql = "select x from masks where case when x>$1 then true else test_fault() end";
            try (RecordCursorFactory factory = select(sql)) {
                TestFaultFunctionFactory.armToFailAfterInits(0);
                final CairoException init = Assert.assertThrows(CairoException.class, () -> count(factory, sqlExecutionContext));
                TestUtils.assertContains(init.getFlyweightMessage(), "injected init failure");
                TestFaultFunctionFactory.armToFailAfter(0);
                Assert.assertEquals(3, count(factory, sqlExecutionContext));
                bindVariableService.setLong(0, 3);
                final CairoException getter = Assert.assertThrows(CairoException.class, () -> count(factory, sqlExecutionContext));
                TestUtils.assertContains(getter.getFlyweightMessage(), "injected");
            } finally {
                TestFaultFunctionFactory.disarm();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSleepRewindBindsAtEngineExecutionBoundary() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    setCurrentMicros(7_000);
                    bindVariableService.setDouble(0, 0.0001);
                    try (RecordCursorFactory factory = select("select sleep from sleep($1)");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(7_000, cursor.getRecord().getTimestamp(0));
                        Assert.assertFalse(cursor.hasNext());
                        setCurrentMicros(-1);
                        bindVariableService.setDouble(0, 0.02);
                        final long earliestWake = configuration.getMillisecondClock().getTicks() + 20;
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        final long wake = cursor.getRecord().getTimestamp(0);
                        if (mode == QueryEngine.BATCH) {
                            Assert.assertTrue(wake / 1_000 >= earliestWake);
                        } else {
                            Assert.assertEquals(7_000, wake);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testSleepSourceBindsDurationAtOpen() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                bindVariableService.setDouble(0, 0.0);
                setCurrentMicros(42_000);
                try (RecordCursorFactory factory = select("SELECT sleep FROM sleep($1)")) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(42_000, cursor.getRecord().getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        bindVariableService.setDouble(0, -1.0);
                        assertFactoryFails(factory, "sleep duration must be a finite non-negative number of seconds");
                        bindVariableService.setDouble(0, 0.0001);
                    }
                }
            } finally {
                setCurrentMicros(-1);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSubqueriesInExpressionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, x * 0.5 b, rnd_symbol('p', 'q', 'r', NULL) s, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT (x * 7)::int a, rnd_symbol('q', 'r') s, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT a FROM t WHERE a > (SELECT max(a) FROM u)",
                    "SELECT a, a > (SELECT avg(a) FROM u) k FROM t",
                    "SELECT a > (SELECT max(a) FROM u) k, count() c FROM t ORDER BY k",
                    "SELECT a, s FROM t WHERE s IN (SELECT s FROM u WHERE a > 100)",
                    "SELECT a, s FROM t WHERE s NOT IN (SELECT s FROM u WHERE a < 50) AND a < 300",
                    "SELECT a FROM t WHERE a > (SELECT max(a) FROM u WHERE a < (SELECT avg(a) FROM t))",
                    "SELECT a FROM t WHERE a > (SELECT a FROM u WHERE a > 1_000)",
                    "SELECT a, b FROM t WHERE b > (SELECT min(a) FROM u) AND a % 7 = 0 ORDER BY ts DESC LIMIT 20",
                    "SELECT a, sum(CASE WHEN s IN (SELECT s FROM u) THEN a END) OVER () w FROM t",
                    "SELECT a FROM t WHERE ts > (SELECT max(ts) - 7_200_000_000 FROM u)"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatchFailsLikeLegacy("SELECT a FROM t WHERE a < (SELECT a FROM u) LIMIT 5", "scalar sub-query returned more than one row");
            bindVariableService.clear();
            bindVariableService.setInt(0, 100);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a FROM t WHERE a < (SELECT max(a) FROM u WHERE a < $1)")) {
                for (int bound : new int[]{100, 8, 1}) {
                    bindVariableService.setInt(0, bound);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    printSql("SELECT a FROM t WHERE a < (SELECT max(a) FROM u WHERE a < $1)", expected);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the scan evaluates a conjunction of comparisons with scalar sub-queries
            assertExplain("SELECT a FROM t WHERE a > (SELECT min(a) FROM u) AND a < (SELECT max(a) FROM u)", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |* 0 | Table Scan       | t     |       1 |
                    |  1 | ├─Subquery #1    |       |       1 |
                    |  2 | │ └─Group By     |       |       1 |
                    |  3 | │   └─Table Scan | u     |       1 |
                    |  4 | └─Subquery #2    |       |       1 |
                    |  5 |   └─Group By     |       |       1 |
                    |  6 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - filter: a > (subquery #1) AND a < (subquery #2)
                      2 - values: [min(a)]
                      5 - values: [max(a)]
                    """);
        });
    }

    @Test
    public void testSupportArrayBindInsertSelectFailsLikeLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x id, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t (v VARCHAR, d DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final VarcharArrayParser varchars = new VarcharArrayParser();
            try {
                for (String sql : new String[]{"INSERT INTO t(v, ts) SELECT $1, ts FROM a", "INSERT INTO t(d, ts) SELECT $1, ts FROM a"}) {
                    for (boolean isWeak : new boolean[]{true, false}) {
                        final String[] failures = new String[2];
                        for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            bindVariableService.clear();
                            if (isWeak) {
                                bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false), 0);
                            } else {
                                varchars.of("{x}");
                                bindVariableService.setArray(0, varchars);
                            }
                            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                            sqlExecutionContext.setQueryEngine(mode);
                            try {
                                final SqlException e = Assert.assertThrows(SqlException.class, () -> execute(sql));
                                failures[mode == QueryEngine.LEGACY ? 0 : 1] = "[" + e.getPosition() + "] " + e.getFlyweightMessage();
                            } finally {
                                sqlExecutionContext.setQueryEngine(previousEngine);
                            }
                        }
                        // legacy points at the target column
                        final String target = sql.contains("(v,") ? "VARCHAR [from=$1, to=v]" : "DOUBLE[] [from=$1, to=d]";
                        TestUtils.assertEquals("[" + (sql.indexOf('(') + 1) + "] inconvertible types: " + (isWeak ? "unknown" : "VARCHAR[]")
                                + " -> " + target, failures[0]);
                        TestUtils.assertEquals(failures[0], failures[1]);
                    }
                }
                assertQuery("SELECT count() FROM t").noRandomAccess().sizeMayVary().returns("count\n0\n");
            } finally {
                varchars.close();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testSupportErrorExplainShowsStatementOverBatchPlan() throws Exception {
        // EXPLAIN of a statement that consumes a batch plan's rows shows the statement as the operation over the plan
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE srcw (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tgt (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tgtw (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String insert = "INSERT INTO tgt SELECT id, ts FROM src WHERE id > 1";
            assertExplain(insert, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Insert       | tgt   |       1 |
                    |* 1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    
                      1 - filter: id > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT BASIC) " + insert, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Insert       | tgt   |       1 |
                    |  1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    """);
            // the JSON format states the explicit read of the scan and the column it reads after its filter
            final String lateRead = isExplicitRead()
                    ? ",\n          \"details\": {\n            \"read\": \"io\",\n            \"read after filter\": \"ts\"\n          }"
                    : "";
            assertExplain("(FORMAT JSON) " + insert, """
                    [
                      {
                        "Plan": {
                          "id": 0,
                          "Node Type": "Insert",
                          "table": "tgt",
                          "workers": 1,
                          "Plans": [
                            {
                              "id": 1,
                              "Node Type": "Table Scan",
                              "table": "src",
                              "workers": 1,
                              "output": "[id INT, ts TIMESTAMP]"%s,
                              "predicates": {
                                "filter": "id > 1"
                              }
                            }
                          ]
                        },
                        "notes": [
                          "output ordered by ts"
                        ]
                      }
                    ]
                    """.formatted(lateRead));
            assertExplain("INSERT INTO tgtw SELECT id, ts FROM src", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Insert       | tgtw  |       1 |
                    |  1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("CREATE TABLE c1 AS (SELECT id, ts FROM src WHERE id > 1)", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Create Table | c1    |       1 |
                    |* 1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    
                      1 - filter: id > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("CREATE VIEW v1 AS (SELECT id, ts FROM src WHERE id > 1)", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Create View  | v1    |       1 |
                    |* 1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    
                      1 - filter: id > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT BASIC) CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM srcw SAMPLE BY 1h) PARTITION BY DAY", """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Create Materialized View | mv    |       1 |
                    |  1 | └─Stream Group By        |       |       1 |
                    |  2 |   └─Table Scan           | srcw  |       1 |
                    ---------------------------------------------------
                    """);
            // a statement without a query keeps the statement line alone
            assertExplain("INSERT INTO tgt VALUES (1, 0)", "Insert into table: tgt\n");
            // the EXPLAIN shows the same text each time it opens
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("EXPLAIN " + insert)) {
                final String first = print(factory);
                TestUtils.assertContains(first, "|  0 | Insert       | tgt   |       1 |");
                TestUtils.assertEquals(first, print(factory));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertNull(engine.getTableTokenIfExists("c1"));
            Assert.assertNull(engine.getTableTokenIfExists("v1"));
            Assert.assertNull(engine.getTableTokenIfExists("mv"));
        });
    }

    @Test
    public void testSupportErrorOrderByKeyTypeRaisesLegacyError() throws Exception {
        // the record comparator rejects a key of a type it cannot compare as the plan generates, position 0, for the keys
        // the binder lets through; a window's keys reach it unchecked
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ot AS (
                        SELECT x::INT id, rnd_double_array(1, 0, 0, 2) arr, rnd_double_array(2, 0, 0, 2, 2) arr2, rnd_bin(2, 2, 0) bin,
                        rnd_symbol('a', 'b') sy, timestamp_sequence('2024-01-01', 3_600_000_000) ts
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[][] rejected = {
                    // an expression key, leading and not, and a column key
                    {"SELECT id FROM ot ORDER BY current_schemas(id > 2), id", "text[]"},
                    {"SELECT id FROM ot ORDER BY id DESC, current_schemas(id > 2)", "text[]"},
                    {"SELECT id, cs FROM (SELECT id, current_schemas(id > 2) cs FROM ot) ORDER BY cs", "text[]"},
                    {"SELECT NULL n, id FROM ot ORDER BY id, n", "NULL"},
                    // inside a sub-query, a Top K, over a filter, over no rows and under EXPLAIN
                    {"SELECT id FROM (SELECT id FROM ot ORDER BY current_schemas(id > 2)) WHERE id > 1", "text[]"},
                    {"SELECT id FROM ot ORDER BY current_schemas(id > 2) LIMIT 2", "text[]"},
                    {"SELECT id FROM ot ORDER BY current_schemas(id > 2) DESC LIMIT -2", "text[]"},
                    {"SELECT id FROM ot WHERE id > 0 ORDER BY current_schemas(id > 2) LIMIT 2", "text[]"},
                    {"SELECT NULL n, id FROM ot ORDER BY n LIMIT 1", "NULL"},
                    {"SELECT id FROM ot WHERE id > 5 ORDER BY current_schemas(id > 2)", "text[]"},
                    {"EXPLAIN SELECT id FROM ot ORDER BY current_schemas(id > 2)", "text[]"},
                    // window keys, which the binder does not check
                    {"SELECT id, row_number() OVER (ORDER BY arr) FROM ot", "DOUBLE[]"},
                    {"SELECT id, row_number() OVER (ORDER BY arr2 DESC) FROM ot", "DOUBLE[][]"},
                    {"SELECT id, row_number() OVER (ORDER BY id, bin) FROM ot", "BINARY"},
                    {"SELECT id, row_number() OVER (ORDER BY iv) FROM (SELECT id, interval(ts, ts) iv FROM ot)", "INTERVAL"},
                    {"SELECT id, row_number() OVER (ORDER BY n) FROM (SELECT id, NULL n FROM ot)", "NULL"},
                    {"SELECT id, row_number() OVER (PARTITION BY sy ORDER BY arr) FROM ot", "DOUBLE[]"},
                    {"SELECT id, sum(id) OVER (ORDER BY arr ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM ot", "DOUBLE[]"},
                    {"SELECT id, row_number() OVER (ORDER BY ts, arr) FROM ot", "DOUBLE[]"},
                    {"SELECT id, row_number() OVER (ORDER BY arr) FROM ot WHERE id > 5", "DOUBLE[]"},
                    {"SELECT * FROM (SELECT id, row_number() OVER (ORDER BY arr) rn FROM ot) ORDER BY id LIMIT 2", "DOUBLE[]"},
            };
            // the binder rejects a sort key of a type that does not compare, at the key
            final String[][] unbound = {
                    {"SELECT id FROM ot ORDER BY arr", "arr", "DOUBLE[]"},
                    {"SELECT id FROM ot ORDER BY id, arr2 DESC", "arr2", "DOUBLE[][]"},
                    {"SELECT id FROM ot ORDER BY arr * 2 LIMIT 2", "*", "DOUBLE[]"},
                    {"SELECT id FROM ot ORDER BY bin", "bin", "BINARY"},
                    {"SELECT id FROM ot ORDER BY interval(ts, ts)", "interval", "INTERVAL"},
                    {"SELECT id, row_number() OVER (ORDER BY current_schemas(id > 2)) FROM ot", "current_schemas", null},
            };
            final TestWorkerPool pool = new TestWorkerPool("order-key-types", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlExecutionContextImpl parallel = TestUtils.createSqlExecutionCtx(engine, 4)) {
                for (SqlExecutionContext context : new SqlExecutionContext[]{sqlExecutionContext, parallel}) {
                    for (String[] c : rejected) {
                        assertSupportErrorOnBothEngines(c[0], 0, "column type is not supported for order by: " + c[1], context);
                    }
                    assertSupportErrorOnBothEngines(
                            "SELECT id, row_number() OVER (ORDER BY cs) FROM (SELECT id, current_schemas(id > 2) cs FROM ot)",
                            49, "cannot cache window rows with a text[] column [column=cs]", context);
                    for (String[] c : unbound) {
                        assertSupportErrorOnBothEngines(c[0], c[0].indexOf(c[1]),
                                c[2] != null ? c[2] + " is not a supported type in ORDER BY clause" : "Invalid column: " + c[1], context);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testSupportSourceEchoFailsAtTheRowLegacyFails() throws Exception {
        // a value of an extension's function that fails is an error of its cell: it fails a query that reads the cell,
        // with legacy's error, and no query that never reads it
        assertMemoryLeak(() -> {
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (String sql : new String[]{
                        "SELECT x, support_echo(x + 1_000) e FROM long_sequence(2_000)",
                        "SELECT x FROM long_sequence(2_000) WHERE support_echo(x + 1_000) > 0",
                        "SELECT sum(support_echo(x + 1_000)) s FROM long_sequence(2_000)",
                        "SELECT x % 3 k, max(support_echo(x + 1_000)) m FROM long_sequence(2_000) GROUP BY k"
                }) {
                    assertBatchFailsLikeLegacy(sql, "support_echo fails at 1013");
                }
                assertBatchMatchesLegacy("SELECT x, support_echo(x + 1_000) e FROM long_sequence(2_000) LIMIT 5");
                assertBatchMatchesLegacy("SELECT x, CASE WHEN x <> 13 THEN support_echo(x + 1_000) END e FROM long_sequence(20)");
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceEchoMatchesLegacyForEveryType() throws Exception {
        // an extension whose kernel is its own function evaluates it for each row, over every type its value can have, as
        // a column, a constant or a bind variable, in projections, filters, keys and aggregates
        assertMemoryLeak(() -> {
            execute(allTypesTable(3_000, "HOUR"));
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                final String[] columns = {"a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date",
                        "a_double", "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16", "a_decimal32",
                        "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256", "a_string", "a_varchar",
                        "a_binary", "a_symbol", "a_array"};
                final StringSink echoes = new StringSink();
                for (String column : columns) {
                    echoes.put("support_echo(").put(column).put(") ").put(column).put(", ");
                }
                // the echo of each column returns the column
                final StringSink expected = new StringSink();
                printSql("SELECT " + String.join(", ", columns) + ", ts FROM all_types", expected);
                assertBatch("SELECT " + echoes + "ts FROM all_types", expected.toString(), "ts");
                bindVariableService.clear();
                bindVariableService.setInt(0, 7);
                bindVariableService.setStr(1, "q");
                for (String sql : new String[]{
                        "SELECT " + echoes + "ts FROM all_types",
                        "SELECT support_echo(42) i, support_echo('k') s, support_echo(1.5) d, support_echo(NULL::INT) n, a_int FROM all_types",
                        "SELECT a_int + support_echo($1) n, concat(support_echo($2), a_string) c FROM all_types WHERE a_long > support_echo($1)",
                        "SELECT support_echo(support_echo(a_int) + 1) i, abs(support_echo(a_long)) l, length(support_echo(a_string)) s,"
                                + " support_echo(a_varchar) || 'x' v, support_echo(a_symbol) = 'x' k FROM all_types",
                        "SELECT a_int, a_symbol FROM all_types WHERE support_echo(a_int) > 500 AND support_echo(a_symbol) IS NOT NULL",
                        "SELECT a_varchar FROM all_types WHERE support_echo(a_boolean)",
                        "SELECT ts FROM all_types WHERE support_echo(a_uuid) = a_uuid AND support_echo(a_decimal64) = a_decimal64",
                        "SELECT a_string FROM all_types WHERE support_echo(a_string) LIKE '%A%' OR support_echo(a_geoint) = a_geoint",
                        "SELECT support_echo(a_symbol) k, count() c FROM all_types GROUP BY k ORDER BY k",
                        "SELECT support_echo(a_short) k, sum(a_long) s FROM all_types GROUP BY k ORDER BY k",
                        "SELECT support_echo(a_varchar) k, count() c FROM all_types GROUP BY k ORDER BY k LIMIT 30",
                        "SELECT sum(support_echo(a_long)) s, max(support_echo(a_double)) m, count(support_echo(a_varchar)) c,"
                                + " min(support_echo(a_date)) d, max(support_echo(a_decimal128)) x FROM all_types",
                        "SELECT a_boolean, sum(support_echo(a_int)) s, first(support_echo(a_symbol)) f FROM all_types GROUP BY a_boolean ORDER BY a_boolean",
                        "SELECT ts, sum(support_echo(a_long)) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) w FROM all_types"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceEchoUnderParallelWorkers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (String sql : new String[]{
                        "SELECT a_int, support_echo(a_varchar) v FROM all_types WHERE support_echo(a_long) > 900",
                        "SELECT support_echo(a_symbol) k, count() c, sum(support_echo(a_double)) s FROM all_types GROUP BY k ORDER BY k",
                        "SELECT a_boolean, max(support_echo(a_decimal256)) m, min(support_echo(a_string)) s FROM all_types GROUP BY a_boolean ORDER BY a_boolean"
                }) {
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRegisteredQueryKeepsProtocolOwner() throws Exception {
        assertMemoryLeak(() -> {
            final QueryRegistry registry = engine.getQueryRegistry();
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
                try (RecordCursorFactory factory = select("SELECT x FROM support_rows('SELECT x FROM long_sequence(2)')")) {
                    final long first = registry.registerOwner("first portal", sqlExecutionContext);
                    long second = -1;
                    try {
                        final MemoryTracker sibling;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            registry.unmountOwner(first, sqlExecutionContext);
                            second = registry.registerOwner("second portal", sqlExecutionContext);
                            sibling = sqlExecutionContext.getMemoryTracker();
                            Assert.assertEquals(second, sibling.getQueryId());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(0));
                        }
                        Assert.assertSame(sibling, sqlExecutionContext.getMemoryTracker());
                        Assert.assertEquals(second, sqlExecutionContext.getQueryRegistryOwnerId());
                    } finally {
                        try {
                            registry.unregister(second, sqlExecutionContext);
                        } finally {
                            registry.unregister(first, sqlExecutionContext);
                        }
                    }
                    Assert.assertNull(registry.getEntry(first));
                    Assert.assertNull(registry.getEntry(second));
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsCloseFactoryWhenNestedMetadataFails() throws Exception {
        assertMemoryLeak(() -> {
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            final RuntimeException opening = new IllegalStateException("reading nested metadata");
            final RuntimeException closing = new IllegalStateException("closing nested source");
            final AtomicBoolean failed = new AtomicBoolean();
            hooks.onMetadata = () -> {
                if (StackWalker.getInstance().walk(stack -> stack.anyMatch(frame ->
                        frame.getClassName().equals("io.questdb.griffin.batch.plan.BatchSegmentPlanner") && frame.getMethodName().equals("functionSourceRows")))) {
                    failed.set(true);
                    throw opening;
                }
            };
            hooks.onClose = () -> {
                if (failed.getAndSet(false)) {
                    throw closing;
                }
            };
            registerSupportSourceFunctions(engine, hooks);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertSame(opening, Assert.assertThrows(IllegalStateException.class, () -> {
                    try (RecordCursorFactory ignored = select("SELECT r FROM support_rows('SELECT x FROM long_sequence(1)')")) {
                        Assert.fail();
                    }
                }));
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
                Assert.assertArrayEquals(new Throwable[]{closing}, opening.getSuppressed());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsCopyNestedRecordFields() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE nested_fields AS (
                      SELECT CASE WHEN x % 5 <> 0 THEN x END n,
                             CAST(CASE x % 4 WHEN 0 THEN NULL WHEN 1 THEN '猫' WHEN 2 THEN '' ELSE 'last' END AS SYMBOL) s
                      FROM long_sequence(4_103)
                    )""");
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 2;
            registerSupportSourceFunctions(engine, hooks);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = select("SELECT r FROM support_rows('SELECT n, s FROM nested_fields')")) {
                        final RecordMetadata fields = factory.getMetadata().getMetadata(0).getMetadata(0);
                        Assert.assertEquals(ColumnType.LONG, fields.getColumnType("n"));
                        Assert.assertEquals(ColumnType.SYMBOL, fields.getColumnType("s"));
                        Assert.assertEquals(mode == QueryEngine.LEGACY, fields.isSymbolTableStatic("s"));
                        for (int execution = 0; execution < 2; execution++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (int i = 1; i <= 4_103; i++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    final Record outer = cursor.getRecord().getRecord(0);
                                    Assert.assertNotNull("missing record on " + mode + " at row " + i, outer);
                                    final Record row = outer.getRecord(0);
                                    Assert.assertNotNull(row);
                                    Assert.assertEquals(i % 5 == 0 ? Numbers.LONG_NULL : i, row.getLong(0));
                                    final String symbol = switch (i % 4) {
                                        case 0 -> null;
                                        case 1 -> "猫";
                                        case 2 -> "";
                                        default -> "last";
                                    };
                                    TestUtils.assertEquals(symbol, row.getSymA(1));
                                    TestUtils.assertEquals(symbol, row.getSymB(1));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testSupportSourceRowsExplain() throws Exception {
        // the source of a factory that serves no batches is the factory's own plan
        assertMemoryLeak(() -> {
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                assertExplain("SELECT * FROM support_rows('SELECT x FROM long_sequence(3)')", """
                        -----------------------------------------------
                        | Id | Operation     | Table        | Workers |
                        -----------------------------------------------
                        |  0 | Function Scan | support_rows |       1 |
                        -----------------------------------------------
                        """);
                assertExplain("SELECT x FROM support_rows('SELECT x FROM long_sequence(3)') WHERE x > 1", """
                        -------------------------------------------------
                        | Id | Operation       | Table        | Workers |
                        -------------------------------------------------
                        |* 0 | Filter          |              |       1 |
                        |  1 | └─Function Scan | support_rows |       1 |
                        -------------------------------------------------
                        
                          0 - filter: x > 1
                        """);
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsFailLikeLegacy() throws Exception {
        // a cursor that fails to open or to read fails the query with its own error, releases what it held, and the
        // factory runs again once the cursor works
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            try {
                final String sql = "SELECT a_symbol, a_long FROM support_rows('SELECT * FROM all_types')";
                hooks.failingRow = 2_500;
                assertBatchFailsLikeLegacy(sql, "support_rows fails at row 2500");
                assertBatchFailsLikeLegacy("SELECT a_symbol, count() c FROM support_rows('SELECT * FROM all_types') GROUP BY a_symbol",
                        "support_rows fails at row 2500");
                hooks.failingRow = -1;
                hooks.isOpenFailing = true;
                assertBatchFailsLikeLegacy(sql, "support_rows cannot open");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final String failure = Assert.assertThrows(CairoException.class, () -> print(factory)).getFlyweightMessage().toString();
                    TestUtils.assertContains(failure, "support_rows cannot open");
                    hooks.isOpenFailing = false;
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    Assert.assertEquals(printed("SELECT a_symbol, a_long FROM all_types"), print(factory));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsMatchLegacyForEveryType() throws Exception {
        // a table function whose factory serves no batches runs through its cursor: every type, SYMBOL columns as the
        // cursor's keys and dictionaries, in joins, keys and aggregates, over more rows than one batch
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            try {
                final String rows = "support_rows('SELECT * FROM all_types')";
                // the rows of the source are the rows of the table, as many as its cursor reports
                assertBatch("SELECT * FROM " + rows, printed("SELECT * FROM all_types"), "ts");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT * FROM " + rows); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(5_000, cursor.size());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                for (String sql : new String[]{
                        "SELECT * FROM " + rows,
                        "SELECT a_varchar, a_symbol, a_int, ts FROM " + rows + " WHERE a_int > 0 AND a_symbol IS NOT NULL",
                        "SELECT count() c FROM " + rows,
                        "SELECT a_symbol, count() c, sum(a_long) s, max(a_varchar) m FROM " + rows + " GROUP BY a_symbol ORDER BY a_symbol",
                        "SELECT a_boolean, min(a_decimal256) d, first(a_symbol) f, last(a_uuid) u FROM " + rows + " GROUP BY a_boolean ORDER BY a_boolean",
                        "SELECT r.a_symbol, t.a_long, r.a_array FROM " + rows + " r JOIN all_types t ON r.ts = t.ts AND r.a_symbol = t.a_symbol",
                        "SELECT t.ts, r.a_symbol FROM all_types t JOIN " + rows + " r ON r.a_long = t.a_long AND r.ts = t.ts WHERE t.a_int > 500",
                        "SELECT r.ts, r.a_long, t.a_long tl FROM " + rows + " r ASOF JOIN all_types t ON (a_symbol)",
                        "SELECT r.a_symbol, s.a_symbol FROM support_rows('SELECT * FROM all_types WHERE a_int > 900') r"
                                + " JOIN support_rows('SELECT * FROM all_types WHERE a_int < -900') s ON r.a_symbol = s.a_symbol ORDER BY r.ts, s.ts",
                        "SELECT a_symbol, a_long FROM " + rows + " WHERE a_symbol IN (SELECT a_symbol FROM " + rows + " WHERE a_int > 950)",
                        "SELECT a_long, a_symbol IN (SELECT a_symbol FROM " + rows + " WHERE a_int < -950) m FROM all_types"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsReExecute() throws Exception {
        // the cursor's toTop runs the execution again, and an execution that starts while another reads builds a factory
        // of the call of its own: each opens its own cursor
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            try {
                final String expected = printed("SELECT a_symbol, a_long, ts FROM all_types WHERE a_int > 0");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT a_symbol, a_long, ts FROM support_rows('SELECT * FROM all_types') WHERE a_int > 0")) {
                    final int built = hooks.instances.get();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        TestUtils.assertEquals(expected, actual);
                        Assert.assertEquals(1, hooks.opens.get());
                        cursor.toTop();
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        TestUtils.assertEquals(expected, actual);
                        Assert.assertEquals(2, hooks.opens.get());
                    }
                    Assert.assertEquals(built, hooks.instances.get());
                    try (RecordCursor first = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(first.hasNext());
                        TestUtils.assertEquals(expected, print(factory));
                        TestUtils.assertEquals(expected, print(factory));
                        long rowCount = 1;
                        while (first.hasNext()) {
                            rowCount++;
                        }
                        Assert.assertEquals(expected.chars().filter(c -> c == '\n').count() - 1, rowCount);
                    }
                    Assert.assertTrue(hooks.instances.get() > built);
                    Assert.assertEquals(5, hooks.opens.get());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsRejectChangedRecordFieldTypes() throws Exception {
        assertMemoryLeak(() -> {
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            registerSupportSourceFunctions(engine, hooks);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select("SELECT r FROM support_rows('SELECT x FROM long_sequence(2)')");
                    RecordCursor first = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(first.hasNext());
                Assert.assertEquals(1, first.getRecord().getRecord(0).getLong(0));
                hooks.recordDepth = 2;
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> {
                    try (RecordCursor second = factory.getCursor(sqlExecutionContext)) {
                        second.hasNext();
                    }
                });
                Assert.assertTrue(first.hasNext());
                Assert.assertEquals(2, first.getRecord().getRecord(0).getLong(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testSupportSourceRowsStopAtCancel() throws Exception {
        // a cancel stops a source that reads a cursor at its next batch, and the factory runs again after a reset
        assertMemoryLeak(() -> {
            execute(allTypesTable(20_000, "HOUR"));
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a_long FROM support_rows('SELECT * FROM all_types')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                    batch.skip(batch.remaining());
                    breaker.cancel();
                    final long readAtCancel = hooks.rows.get();
                    while (batch.poll() == ResultBatch.Status.READY) {
                        batch.skip(batch.remaining());
                    }
                    Assert.assertEquals(ResultBatch.Status.FAILED, batch.poll());
                    Assert.assertTrue(((CairoException) batch.getFailure()).isInterruption());
                    Assert.assertTrue(hooks.rows.get() <= readAtCancel + BATCH_ROW_COUNT);
                    Assert.assertTrue(hooks.rows.get() < 20_000);
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                Assert.assertEquals(printed("SELECT a_long FROM all_types"), print(factory));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testSupportSourceRowsUnderParallelWorkers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            try {
                final String rows = "support_rows('SELECT * FROM all_types')";
                for (String sql : new String[]{
                        "SELECT r.a_symbol, t.a_long, r.a_varchar FROM " + rows + " r JOIN all_types t ON r.ts = t.ts WHERE t.a_int > 0",
                        "SELECT a_symbol, count() c, sum(a_double) s FROM " + rows + " GROUP BY a_symbol ORDER BY a_symbol",
                        "SELECT t.a_symbol, count() c FROM all_types t JOIN " + rows + " r ON r.ts = t.ts GROUP BY t.a_symbol ORDER BY t.a_symbol"
                }) {
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceValuesWithoutKernelFamilyMatchLegacy() throws Exception {
        // a function without a kernel whose value no kernel family holds, a text[], a regclass or a RECORD, evaluates
        // its own function: a text[] is its text, the fields of a RECORD are read through the function, and a regclass
        // reaches no writer of a row
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE x::INT END i, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                final String values = "SELECT i, support_text_array(i) a, support_regclass(i) c, support_record(i) r, ts FROM pt";
                // a row reader reads no value of a regclass or a RECORD, so the rows compare as legacy prints them
                for (String sql : new String[]{values, "SELECT * FROM (" + values + ") WHERE i > 1_000", values + " ORDER BY i DESC LIMIT 7"}) {
                    assertBatch(sql, printed(sql), legacyTimestamp(sql));
                }
                for (String sql : new String[]{
                        "SELECT i, support_text_array(i) a, ts FROM pt ORDER BY i DESC",
                        "SELECT i, (support_record(i)).v v, support_text_length(support_text_array(i)) n FROM pt WHERE (support_record(i)).v % 3 = 0",
                        "SELECT (support_record(i)).v % 5 k, count() c, sum(support_text_length(support_text_array(i))) n FROM pt GROUP BY k ORDER BY k"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
                // the text of the array and the field of the record are the function's own
                Assert.assertEquals("i\ta\tn\tv\n1\t{1,b}\t5\t1\n2\t{2,b}\t5\t2\n3\t{3,b}\t5\t3\nnull\t\t-1\tnull\n",
                        printed("SELECT i, support_text_array(i) a, support_text_length(support_text_array(i)) n, (support_record(i)).v v FROM pt LIMIT 4"));
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSwitchOverKeysOfEveryWidthMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE x % 20 END n,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_geohash(10) END g,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 3)::TIMESTAMP END lo
                        FROM long_sequence(100)
                    )""");
            final StringSink arms = new StringSink();
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String key = "(n / 10.0)::DECIMAL(" + precision + ", 1)";
                for (int count : new int[]{1, 4, 25}) {
                    arms.clear();
                    for (int i = 0; i < count; i++) {
                        // of one digit after the point and of two, the second of which no key has
                        arms.put(" WHEN ").put(i / 10).put('.').put(i % 10).put(i % 4 == 3 ? "1m" : "m").put(" THEN ").put(i);
                    }
                    assertBatchMatchesLegacyUnordered("SELECT x, CASE " + key + arms + " END k FROM t");
                    assertBatchMatchesLegacyUnordered("SELECT x, CASE " + key + arms + " WHEN NULL THEN -1 ELSE -2 END k FROM t");
                    assertBatchMatchesLegacyUnordered("SELECT CASE " + key + arms + " END k, count() c FROM t");
                }
            }
            for (String key : new String[]{"g", "g::GEOHASH(5b)", "(g::STRING || 'abcdefghij')::GEOHASH(6c)", "(g::STRING || 'abcdefghij')::GEOHASH(12c)"}) {
                assertBatchMatchesLegacyUnordered("SELECT x, CASE " + key + " WHEN #sp THEN 1 WHEN #s THEN 2 WHEN NULL THEN 3 WHEN ##00000 THEN 4 ELSE 5 END k FROM t");
            }
            assertBatchMatchesLegacyUnordered("SELECT x, CASE iv WHEN interval(1::TIMESTAMP, 10::TIMESTAMP) THEN 1 WHEN NULL THEN 2 WHEN interval(1::TIMESTAMP, 11::TIMESTAMP) THEN 3 END k FROM (SELECT x, interval(lo, 10::TIMESTAMP) iv FROM t)");
        });
    }

    @Test
    public void testTaskWaitArmingKeepsTheWaitFromAStop() throws Exception {
        // a driver on a worker registers a wait and its run arms it, while the consumer closes the cursor: the stop finds
        // the driver held by the run, see BatchTestHooks#setStopWaitObserver, and ends the wait only once the run armed it
        // and left. A stop that took the driver as waiting before the run armed its wait closed the wait under the arm
        readOnTheDriver();
        final TestWorkerPool pool = new TestWorkerPool("task-wait-arming-stop", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final CountDownLatch armEntered = new CountDownLatch(1);
            final CountDownLatch released = new CountDownLatch(1);
            final AtomicBoolean isClosed = new AtomicBoolean();
            final AtomicBoolean isClosedWhileArming = new AtomicBoolean();
            final TaskWait wait = new TaskWait() {
                @Override
                public void arm(Runnable wake) {
                    armEntered.countDown();
                    awaitLatch(released);
                    isClosedWhileArming.set(isClosed.get());
                }

                @Override
                public void close() {
                    isClosed.set(true);
                    // a stop that closes the wait as the run arms it lets the arm go on, which then sees the close
                    released.countDown();
                }

                @Override
                public int getReason() {
                    return FiberWaitCoordinator.REASON_PROGRESS;
                }
            };
            engine.getBatchTestHooks().setStopWaitObserver(released::countDown);
            try {
                taskWaitArmingQuery(engine, compiler, context, wait, armEntered, result -> {
                    // the close stops the drivers while the run arms the wait
                });
            } finally {
                engine.getBatchTestHooks().setStopWaitObserver(null);
            }
            Assert.assertFalse("the stop closed the wait while the run armed it", isClosedWhileArming.get());
            Assert.assertTrue("the stop left the wait open", isClosed.get());
        });
    }

    @Test
    public void testTaskWaitArmingRunsTheDriverTheWaitWokeAsItArmed() throws Exception {
        // the wait of a driver on a worker fires as the run arms it: the run finds the driver woken and makes it ready
        // again, so its next run ends the wait and reads every row. A wake that found the driver arming and took it for
        // running was lost, and the driver waited for a wait that had fired
        readOnTheDriver();
        final TestWorkerPool pool = new TestWorkerPool("task-wait-arming-wake", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final CountDownLatch armEntered = new CountDownLatch(1);
            final CountDownLatch closed = new CountDownLatch(1);
            final TaskWait wait = new TaskWait() {
                @Override
                public void arm(Runnable wake) {
                    armEntered.countDown();
                    wake.run();
                }

                @Override
                public void close() {
                    closed.countDown();
                }

                @Override
                public int getReason() {
                    return FiberWaitCoordinator.REASON_PROGRESS;
                }
            };
            taskWaitArmingQuery(engine, compiler, context, wait, armEntered, result -> {
                Assert.assertTrue("the driver whose wait fired as its run armed it ran no more", closed.await(1, TimeUnit.MINUTES));
                long x = 0;
                ResultBatch.Status status;
                while ((status = result.poll()) != ResultBatch.Status.END) {
                    Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                    while (result.remaining() > 0) {
                        result.nextRow();
                        x++;
                    }
                }
                Assert.assertEquals(TASK_WAIT_ARMING_ROWS, x);
            });
        });
    }

    @Test
    public void testTextAndTimestampScalarCursorComparisonKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sc_text (v VARCHAR, s SYMBOL, u TIMESTAMP, n TIMESTAMP_NS)");
            execute("INSERT INTO sc_text VALUES ('猫','猫',-1,-1001), ('','10',0,1), (null,null,null,null)");
            execute("CREATE TABLE sc_right (v VARCHAR, n TIMESTAMP_NS, t STRING)");
            execute("INSERT INTO sc_right VALUES ('猫',-1001,'1970-01-01')");
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                final String q = "(SELECT v FROM sc_right)";
                final String ns = "(SELECT n FROM sc_right)";
                final String txt = "(SELECT t FROM sc_right)";
                assertBatchMatchesLegacy("SELECT s" + op + q + "," + q + op + "s,u" + op + ns + "," + ns + op + "u,n" + op + txt
                        + "," + txt + op + "n FROM sc_text");
            }
            for (String op : new String[]{"=", "!=", "<>"}) {
                assertBatchMatchesLegacy("SELECT NULL" + op + "(SELECT n FROM sc_right),(SELECT n FROM sc_right)" + op + "NULL FROM sc_text");
            }
            assertBatchMatchesLegacy("SELECT s=(SELECT 10L),NULL=(SELECT n FROM sc_right),NULL!=(SELECT 1L) FROM sc_text");
            execute("TRUNCATE TABLE sc_right");
            assertBatchMatchesLegacy("SELECT u=(SELECT n FROM sc_right),v=(SELECT v FROM sc_right) FROM sc_text");
            execute("INSERT INTO sc_right VALUES ('bad',1,'bad')");
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                for (String subquery : new String[]{"(SELECT t FROM sc_right)", "(SELECT v FROM sc_right)"}) {
                    for (String predicate : new String[]{"n " + op + " " + subquery, subquery + " " + op + " n"}) {
                        final String sql = "SELECT " + predicate + " FROM sc_text";
                        assertBatchFailsLikeLegacy(sql, "the cursor selected invalid timestamp value: bad");
                    }
                }
            }
        });
    }

    @Test
    public void testTextConditionalKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txt_choice (i INT, s STRING, v VARCHAR, k SYMBOL, c CHAR)");
            execute("INSERT INTO txt_choice VALUES (1,'cat','猫','猫','猫'),(2,'','',null,null),(3,null,null,'cat','Ａ'),(4,'猫','cat','dog','3')");
            for (String name : new String[]{"string", "varchar"}) {
                final String cast = "::" + name;
                final String a = "s" + cast;
                final String b = "v" + cast;
                assertBatchMatchesLegacy("SELECT case when i=2 then c when i=1 then k else " + a + " end, "
                        + "case k when '猫' then c when 'cat' then " + b + " else " + a + " end, "
                        + "coalesce(" + a + ",k,c), nullif(" + a + "," + b + "), lower(coalesce(" + a + "," + b + ")), "
                        + "length(case when i=1 then " + b + " else " + a + " end) FROM txt_choice");
                assertBatchMatchesLegacy("SELECT nullif(" + a + ",case when i=3 then c::int" + cast + " else " + b + " end),"
                        + "case when i<3 then " + a + " else " + b + " end FROM txt_choice");
            }
            bindVariableService.setStr("txt", null);
            final String bound = "SELECT case when i=3 then :txt else s end, coalesce(v,:txt), nullif(k,:txt) FROM txt_choice";
            try (RecordCursorFactory legacy = select(bound)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(bound)) {
                    for (String value : new String[]{null, "cat", "猫", "", null}) {
                        bindVariableService.setStr("txt", value);
                        Assert.assertEquals(outcome(legacy), outcome(batch));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            assertSameRandomResult("SELECT coalesce(s,rnd_str(2,5,0)),case when i=1 then rnd_varchar(2,5,0) else v end,rnd_int() FROM txt_choice");
        });
    }

    @Test
    public void testTimestampClauseProvesNoOrder() throws Exception {
        assertTimestampClauseProvesNoOrder(1);
    }

    @Test
    public void testTimestampClauseProvesNoOrderToDrivers() throws Exception {
        assertTimestampClauseProvesNoOrder(4);
    }

    @Test
    public void testTouchInParallelFilter() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE src (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO src VALUES (1, '2024-01-01'), (2, '2024-01-02')", context);
            engine.execute("CREATE TABLE r AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the filter's drivers each touch the frames of their own copy of the sub-query
            assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM r WHERE x > length(touch(SELECT * FROM src)) * 1_000");
        });
    }

    @Test
    public void testUnnestExplain() throws Exception {
        assertMemoryLeak(() -> assertExplain("SELECT * FROM UNNEST('[7, 9]'::VARCHAR COLUMNS(v INT)) WITH ORDINALITY u(value, n)", """
                ----------------------------------------------------
                | Id | Operation         | Table         | Workers |
                ----------------------------------------------------
                |  0 | Projection        |               |       1 |
                |  1 | └─Unnest          |               |       1 |
                |  2 |   └─Function Scan | long_sequence |       1 |
                ----------------------------------------------------
                
                  0 - columns: [u.value, u.n]
                  1 - expressions: ['[7, 9]']
                      columns: [value, n]
                      ordinality: true
                  2 - count: 1
                """));
    }

    @Test
    public void testUnnestJsonStringBufferAdmission() throws Exception {
        assertMemoryLeak(() -> {
            final int n = 1024;
            final String value = "\"" + "x".repeat(1000) + "\"";
            final String strings = "[" + (value + ",").repeat(n - 1) + value + "]";
            final String nulls = "[" + "null,".repeat(n - 1) + "null]";
            final VarcharBindVariable json = new VarcharBindVariable();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6_800_000);
            try (
                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    JsonUnnestSource source = new JsonUnnestSource(json, new ObjList<>("v"), IntList.createWithValues(ColumnType.VARCHAR), 4096)
            ) {
                source.setMemoryTracker(tracker);
                json.setValue(nulls + " ".repeat(strings.length() - nulls.length()));
                Assert.assertEquals(n, source.init(null));
                Assert.assertNull(source.getVarcharA(0, 0));
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                json.setValue(strings);
                try {
                    source.init(null);
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) <= before);
                final String smallValue = "é".repeat(80);
                json.setValue("[null," + ("\"" + smallValue + "\",").repeat(n - 2) + "\"last\"]");
                Assert.assertEquals(n, source.init(null));
                Assert.assertNull(source.getVarcharA(0, 0));
                TestUtils.assertEquals(smallValue, source.getVarcharA(0, n / 2).toString());
                TestUtils.assertEquals("last", source.getVarcharA(0, n - 1).toString());
                source.cursorClosed();
                Assert.assertEquals(0L, tracker.getUsed());
            }
        });
    }

    @Test
    public void testUnnestLimitAtFullBatchDoesNotOpenNextArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table vectors as (select array_agg(x::double) a from long_sequence(2048))");
            execute("insert into vectors values (array[3.0])");
            assertRowsEvaluated("""
                    select count() cnt, sum(n) total from (
                        select u.n from vectors,
                        unnest(case when test_latched_counter() then a else array[0.0] end) with ordinality u(v,n)
                        limit 2048
                    )
                    """, "cnt\ttotal\n2048\t2098176\n", 1);
        });
    }

    @Test
    public void testUnnestMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (id INT, s SYMBOL, arr DOUBLE[], m DOUBLE[][], j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO r VALUES
                    (1, 'a', ARRAY[1.5, -2.0, NULL], ARRAY[[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]], '[{"a": 1, "b": "x"}, {"a": -7, "b": null}]', '2024-01-01'),
                    (2, NULL, NULL, NULL, NULL, '2024-01-01T01'),
                    (3, 'b', ARRAY[]::DOUBLE[], ARRAY[[7.0]], '[]', '2024-01-02'),
                    (NULL, 'a', ARRAY[0.0], ARRAY[[8.0, 9.0], [10.0, 11.0]], '[{"a": 2147483647, "b": "été"}, {"b": ""}, {"a": "z"}]', '2024-01-03'),
                    (5, 'c', ARRAY[3.0, 4.0, 5.0, 6.0], ARRAY[[]]::DOUBLE[][], 'not json', '2024-01-03T12')
                    """);
            final String[] queries = {
                    "SELECT r.id, u.value FROM r, UNNEST(r.arr) u",
                    "SELECT * FROM r CROSS JOIN UNNEST(r.arr, r.m) WITH ORDINALITY u(a, b, n)",
                    "SELECT r.ts, r.s, u.value FROM r, UNNEST(r.m) u",
                    "SELECT r.id, a.value v, b.value w FROM r, UNNEST(r.m) a, UNNEST(a.value) b",
                    "SELECT r.id, u.a, u.b FROM r, UNNEST(r.j COLUMNS(a INT, b VARCHAR)) u",
                    "SELECT value FROM UNNEST(ARRAY[1.0, NULL, 3.0])",
                    "SELECT * FROM UNNEST(ARRAY[1.0, 2.0], ARRAY[[5.0], [6.0], [7.0]]) WITH ORDINALITY",
                    "SELECT r.id, u.value FROM r, UNNEST(r.arr) u WHERE u.value > 0 OR r.id IS NULL",
                    "SELECT r.s, count() c, sum(u.value) t FROM r, UNNEST(r.arr) u ORDER BY r.s",
                    "SELECT r.id, u.value FROM r, UNNEST(r.arr) u ORDER BY u.value DESC, r.id LIMIT 4",
            };
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testUntypedEmptyArrayShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arr_t AS (SELECT x FROM long_sequence(3))");
            for (String array : new String[]{"ARRAY[ARRAY[], ARRAY[]]", "ARRAY[ARRAY[], ARRAY[], ARRAY[], ARRAY[]]"}) {
                assertBatchMatchesLegacy("SELECT " + array + " AS v FROM arr_t");
            }
            assertBatchMatchesLegacy("SELECT r.v FROM long_sequence(4) l LEFT JOIN (SELECT x, ARRAY[ARRAY[], ARRAY[]] v FROM arr_t) r ON l.x = r.x ORDER BY l.x");
            assertBatchMatchesLegacy("SELECT ARRAY[ARRAY[ARRAY[], ARRAY[]], ARRAY[ARRAY[], ARRAY[]]] FROM arr_t");
            final String values = "SELECT x, ARRAY[ARRAY[], ARRAY[]] AS v FROM arr_t UNION ALL SELECT -x, ARRAY[ARRAY[], ARRAY[], ARRAY[], ARRAY[]] FROM arr_t";
            final String sql = "SELECT x, v FROM (" + values + ") ORDER BY x";
            assertBatchMatchesLegacy(sql);
            assertBatchMatchesLegacy("SELECT v FROM (" + sql + ") LIMIT -4, -1");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final int type = factory.getMetadata().getColumnType(1);
                Assert.assertEquals(ColumnType.UNDEFINED, ColumnType.decodeArrayElementType(type));
                for (int i = 0; i < 6; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    final ArrayView array = cursor.getRecord().getArray(1, type);
                    Assert.assertEquals(type, array.getType());
                    Assert.assertFalse(array.isNull());
                    Assert.assertEquals(2, array.getDimCount());
                    Assert.assertEquals(i < 3 ? 4 : 2, array.getDimLen(0));
                    Assert.assertEquals(0, array.getDimLen(1));
                    Assert.assertEquals(0, array.getCardinality());
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUpdateExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT)");
            assertExplain("UPDATE t SET a = a + 1", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Update       | t     |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - set: [a + 1 AS a]
                    """, 1);
        });
    }

    @Test
    public void testUpdateFromDuplicateKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x AS id, (x % 5)::INT k, 0::LONG v FROM long_sequence(5000))");
            execute("CREATE TABLE ref AS (SELECT * FROM t)");
            execute("CREATE TABLE s AS (SELECT (x % 5)::INT k, x v FROM long_sequence(13))");
            Assert.assertEquals(3_000, update("UPDATE ref SET v = s.v FROM s WHERE ref.k = s.k AND ref.k IN (1,2,4)"));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(3_000, update("UPDATE t SET v = s.v FROM s WHERE t.k = s.k AND t.k IN (1,2,4)"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // each updated row takes the value of one of the rows it matches, which have distinct values, and no other changes
            for (String table : new String[]{"t", "ref"}) {
                assertQuery("SELECT count() FROM " + table + " t JOIN s ON t.k = s.k AND t.v = s.v").noLeakCheck().expectSize().noRandomAccess().returns("count\n3000\n");
                assertQuery("SELECT count() FROM " + table + " WHERE k IN (0, 3) AND v = 0").noLeakCheck().expectSize().noRandomAccess().returns("count\n2000\n");
            }
        });
    }

    @Test
    public void testUpdateUnderBatchDefault() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE n (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO w VALUES (1, '2024-01-01'), (2, '2024-01-02')");
            execute("INSERT INTO n VALUES (1, '2024-01-01'), (2, '2024-01-02')");
            drainWalQueue();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("UPDATE w SET a = a * 10 WHERE a > 1");
                Assert.assertEquals(1, update("UPDATE n SET a = a * 10 WHERE a > 1"));
                Assert.assertEquals(0, update("UPDATE n SET a = 0 WHERE false"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery("SELECT a FROM n").noLeakCheck().expectSize().returns("a\n1\n20\n");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("w")));
            assertQuery("SELECT a, ts FROM w").noLeakCheck().timestamp("ts").expectSize().returns("""
                    a\tts
                    1\t2024-01-01T00:00:00.000000Z
                    20\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUuidScoreCandidatesRetainFailingIntermediateTimestampValues() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("CREATE TABLE uuid_choices AS (SELECT id, k, s, s::VARCHAR v, s::SYMBOL sym,"
                    + " CASE WHEN k IS NULL THEN NULL WHEN id=128 THEN '80000000-0000-0000-0000-000000000001'"
                    + " WHEN id=133 THEN '80000000-0000-0000-0000-000000000002' ELSE '7fffffff-0000-0000-0000-000000000001' END::UUID hi,"
                    + " CASE WHEN k IS NULL THEN NULL WHEN id=128 THEN '80000000-0000-0000-0000-000000000001'"
                    + " WHEN id=133 THEN '7fffffff-0000-0000-0000-000000000001' ELSE '80000000-0000-0000-0000-000000000002' END::UUID lo, ts"
                    + " FROM (SELECT x id, CASE WHEN x%5<>4 THEN (x%5)::INT END k,"
                    + " CASE WHEN x=128 THEN 'intermediate_bad' WHEN x=133 THEN '1970-01-03T00:00:00.123456789Z'"
                    + " WHEN x%5=4 THEN 'null_score' ELSE '1970-01-02T00:00:00.987654321Z' END s,"
                    + " (x*1_000_000)::TIMESTAMP ts FROM long_sequence(32_768))) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String value : new String[]{"s", "v", "sym"}) {
                for (String call : new String[]{"arg_min", "arg_max"}) {
                    final String score = "arg_max".equals(call) ? "hi" : "lo";
                    for (boolean keyed : new boolean[]{false, true}) {
                        final String sql = "SELECT " + (keyed ? "k, " : "") + call + "(" + value + "," + score + ") stamp"
                                + " FROM uuid_choices WHERE id <> :skip" + (keyed ? " GROUP BY k ORDER BY k" : "");
                        context.getBindVariableService().setLong("skip", -1);
                        assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                        String expected = null;
                        for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            context.setParallelGroupByEnabled(mode == QueryEngine.BATCH);
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(mode);
                            context.getBindVariableService().setLong("skip", -1);
                            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                                final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> printFactoryRows(factory, context));
                                TestUtils.assertContains(error.getFlyweightMessage(), "intermediate_bad");
                                context.getBindVariableService().setLong("skip", 128);
                                final String rows = printFactoryRows(factory, context);
                                if (expected == null) {
                                    expected = rows;
                                    TestUtils.assertContains(rows, "1970-01-03T00:00:00.123456789Z");
                                } else {
                                    TestUtils.assertEquals(sql, expected, rows);
                                    final StringSink budgetRows = new StringSink();
                                    Assert.assertNull(sql, memoryFloorRows(factory, context, 512, budgetRows));
                                    for (long limit : new long[]{1L << 20, 0}) {
                                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, budgetRows));
                                        TestUtils.assertEquals(sql, expected, budgetRows);
                                    }
                                }
                            } finally {
                                context.setParallelGroupByEnabled(true);
                                context.setQueryEngine(previousEngine);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWalTransactionsCatalogueStopsAtFirstEnd() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table w (ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into w values (0)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select sequencerTxn from wal_transactions('w')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    Assert.assertEquals(1, batch.remaining());
                    Assert.assertEquals(1, batch.nextRow().getLong(0));
                    // With capacity one, observing EOF requires fetching one more batch.
                    if (BatchRuntime.BATCH_ROW_COUNT == 1) {
                        Assert.assertFalse(batch.ensureRows());
                    }
                    try (var writer = engine.getWalWriter(engine.verifyTableName("w"))) {
                        writer.newRow(1).append();
                        writer.commit();
                    }
                    Assert.assertFalse(batch.ensureRows());
                    Assert.assertFalse(batch.ensureRows());
                }
                Assert.assertEquals(2, count(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWeakArrayCastInFilter() throws Exception {
        assertMemoryLeak(() -> {
            final var values = new io.questdb.cairo.arr.DoubleArrayParser();
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                sqlExecutionContext.setQueryEngine(mode);
                for (String expression : new String[]{"($1+$1)", "array_reverse($1)", "array_elem_max($1,$1)"}) {
                    bindVariableService.clear();
                    bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true), 0);
                    final String sql = "select count() from long_sequence(2) where dim_length(" + expression + "::double[][],1)>0";
                    try (RecordCursorFactory factory = select(sql)) {
                        values.of("{{2,3}}");
                        bindVariableService.setArray(0, values);
                        assertFactory("count\n2\n", factory);
                        bindVariableService.clear();
                        values.of("{2,3}");
                        bindVariableService.setArray(0, values);
                        SqlException e = Assert.assertThrows(SqlException.class, () -> printFactory(factory));
                        Assert.assertEquals(expression.charAt(0) == '(' ? sql.indexOf('+') : sql.indexOf(expression), e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: DOUBLE[] -> DOUBLE[][]");
                    }
                }
            }
        });
    }

    @Test
    public void testWeakArrayResultCast() throws Exception {
        assertMemoryLeak(() -> {
            final var values = new io.questdb.cairo.arr.DoubleArrayParser();
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                sqlExecutionContext.setQueryEngine(mode);
                for (String function : new String[]{"($1+$1)", "array_reverse($1)"}) {
                    final String sql = "select " + function + "::double[][] a from long_sequence(1)";
                    bindVariableService.clear();
                    bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true), 0);
                    try (RecordCursorFactory factory = select(sql)) {
                        values.of("{2,3}");
                        bindVariableService.setArray(0, values);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail();
                        } catch (SqlException e) {
                            Assert.assertEquals(function.charAt(0) == '(' ? sql.indexOf('+') : sql.indexOf(function), e.getPosition());
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: DOUBLE[] -> DOUBLE[][]");
                        }
                        bindVariableService.clear();
                        values.of("{{2,3}}");
                        bindVariableService.setArray(0, values);
                        assertFactory(function.charAt(0) == '(' ? "a\n[[4.0,6.0]]\n" : "a\n[[3.0,2.0]]\n", factory);
                    }
                }
            }
        });
    }

    @Test
    public void testWeakElementwiseArrayResultCast() throws Exception {
        assertMemoryLeak(() -> {
            final var values = new io.questdb.cairo.arr.DoubleArrayParser();
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                sqlExecutionContext.setQueryEngine(mode);
                for (String name : new String[]{"array_elem_max", "array_elem_min", "array_elem_avg", "array_elem_sum"}) {
                    bindVariableService.clear();
                    bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true), 0);
                    final String sql = "select " + name + "($1,$1)::double[][] a from long_sequence(2)";
                    try (RecordCursorFactory factory = select(sql)) {
                        assertFactory("a\nnull\n", factory);
                        values.of("{2,3}");
                        bindVariableService.setArray(0, values);
                        assertFactory(name.equals("array_elem_sum") ? "a\n[[4.0,6.0]]\n" : "a\n[[2.0,3.0]]\n", factory);
                        bindVariableService.clear();
                        values.of("{{{2,3}}}");
                        bindVariableService.setArray(0, values);
                        CairoException e = Assert.assertThrows(CairoException.class, () -> printFactory(factory));
                        TestUtils.assertContains(e.getFlyweightMessage(), "cannot cast array to lower dimension [from=DOUBLE[][][] (3D), to=DOUBLE[][] (2D)]");
                        Assert.assertEquals(sql.indexOf(name), e.getPosition());
                        bindVariableService.clear();
                        values.of("{{4},{5}}");
                        bindVariableService.setArray(0, values);
                        assertFactory(name.equals("array_elem_sum") ? "a\n[[8.0],[10.0]]\n" : "a\n[[4.0],[5.0]]\n", factory);
                    }
                }
            }
        });
    }

    @Test
    public void testWideConditionalBindingsAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wide_binds as (select x, x::timestamp ts from long_sequence(3))");
            bindVariableService.setUuid(0, 11, 22);
            bindVariableService.setBoolean(1, false);
            final String query = "select case x when 1.25 then null when 2 then $1::uuid end u, "
                    + "case when x=2 and $2 then interval(ts,dateadd('m',-1,ts)) else interval(ts,ts) end i from wide_binds";
            try (RecordCursorFactory legacy = select(query)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query)) {
                    for (int i = 0; i < 3; i++) {
                        bindVariableService.setUuid(0, i, i + 22);
                        bindVariableService.setBoolean(1, i == 1);
                        if (i == 1) {
                            final StringSink left = new StringSink();
                            final StringSink right = new StringSink();
                            printRowsBeforeError(legacy, left);
                            printRowsBeforeError(batch, right);
                            TestUtils.assertEquals(left, right);
                        } else {
                            Assert.assertEquals(outcome(legacy), outcome(batch));
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWideConditionalKernels() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(35, "DAY");
            for (String col : new String[]{"decimal8", "decimal16", "decimal32", "decimal64", "decimal128", "decimal256",
                    "geobyte", "geoshort", "geoint", "geolong", "uuid", "long128", "long256", "binary", "array"}) {
                final String value = "a_" + col;
                final String selected = "case when a_boolean then " + value + " end";
                assertBatchMatchesLegacy("SELECT " + selected + ", case a_boolean when false then " + value + " end FROM all_types");
                if (!col.equals("long128") && !col.equals("binary") && !col.equals("array")) {
                    assertBatchMatchesLegacy("SELECT coalesce(" + selected + "," + value + ") FROM all_types");
                }
                if (col.startsWith("decimal") || col.equals("long256")) {
                    assertBatchMatchesLegacy("SELECT nullif(" + value + "," + selected + ") FROM all_types");
                }
            }
            assertSameRandomResult("SELECT case when rnd_boolean() then a_uuid else rnd_uuid4() end,rnd_int() FROM all_types");
            assertSameRandomResult("SELECT coalesce(a_uuid,rnd_uuid4()),nullif(rnd_long256(),a_long256),rnd_long() FROM all_types");
            assertSameRandomResult("SELECT coalesce(rnd_int(),a_decimal128),nullif(a_decimal256,rnd_long()),rnd_long() FROM all_types");
            assertBatchMatchesLegacy("SELECT coalesce(a_string,a_uuid),coalesce(a_varchar,a_uuid) FROM all_types");
            assertBatchMatchesLegacy("SELECT nullif(a_decimal64,a_decimal16), coalesce(a_decimal32,a_decimal64), "
                    + "case when a_boolean then a_decimal8 else a_decimal128 end, "
                    + "case when a_boolean then a_uuid else '00000000-0000-0000-0000-000000000001' end FROM all_types");
            assertBatchMatchesLegacy("SELECT coalesce(case when a_boolean then interval(ts, ts) end, "
                    + "interval('2024-01-01'::timestamp,'2024-01-02'::timestamp)) FROM all_types");
            assertBatchMatchesLegacy("SELECT (case when a_boolean then a_uuid end) = a_uuid, "
                    + "(case when a_boolean then a_long256 end) = a_long256, "
                    + "length(case when a_boolean then a_binary end), dim_length(case when a_boolean then a_array end,1) FROM all_types");
        });
    }

    @Test
    public void testWriteSinkCommitsLagBatchBeforeTimestampError() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table source as (select x id, case when x = 4098 then 'bad' else '2024-01-01' end ts from long_sequence(4100))");
            execute("create table dest (id long, ts timestamp) timestamp(ts) partition by day wal");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery query = compiler.compile("insert batch 2049 into dest select id, ts from source", sqlExecutionContext);
                try (
                        InsertOperation insert = query.popInsertOperation();
                        OperationFuture future = insert.execute(sqlExecutionContext)
                ) {
                    future.await();
                    Assert.fail("expected invalid timestamp");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "bad");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            drainWalQueue();
            assertQuery("select count(), min(id), max(id) from dest").noRandomAccess().expectSize().noLeakCheck()
                    .returns("count\tmin\tmax\n2049\t1\t2049\n");
        });
    }
}
