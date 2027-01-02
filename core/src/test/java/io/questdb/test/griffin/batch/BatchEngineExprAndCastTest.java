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
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DoubleArrayParser;
import io.questdb.cairo.arr.NoopArrayWriteState;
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
import io.questdb.griffin.engine.functions.catalogue.Constants;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionCursorFactory;
import io.questdb.griffin.engine.functions.test.TestConstructionCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.Long256Util;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;


public class BatchEngineExprAndCastTest extends AbstractBatchEngineTest {
    @Test
    public void testArrayReductionBindAndSwappedDotProduct() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, array[2.0,3.0] a from long_sequence(3))");
            assertBatch("select dot_product(x,a) d1, dot_product(a,x) d2 from t", "d1\td2\n5.0\t5.0\n10.0\t10.0\n15.0\t15.0\n", null);
            final DoubleArrayParser values = new DoubleArrayParser();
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
            final StringSink cross = new StringSink();
            cross.put("x\ty\n");
            for (int l = 1; l <= 5; l++) {
                for (int r = 1; r <= 5; r++) {
                    cross.put(l).put('\t').put(r).put('\n');
                }
            }
            final String expectedCross = cross.toString();
            // the calls whose result has type NULL when all of their values do
            for (String call : new String[]{
                    "n", "NULL", "-n", "CASE WHEN b THEN NULL END", "CASE WHEN b THEN n ELSE NULL END", "CASE x WHEN 1 THEN NULL WHEN 2 THEN n END",
                    "switch(n, n, n)", "ceil(n, n)", "ceiling(n, n)", "floor(n, n)", "greatest(n, NULL)", "least(n, n)", "round_down(n)",
                    "round_half_even(n)", "round_up(n)"
            }) {
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select("SELECT " + call + " r" + from)) {
                        Assert.assertEquals(call, ColumnType.NULL, factory.getMetadata().getColumnType(0));
                    }
                });
                assertBatch("SELECT " + call + " r, x" + from,
                        "r\tx\nnull\t1\nnull\t2\nnull\t3\nnull\t4\nnull\t5\n", null);
                assertBatch("SELECT r, x FROM (SELECT " + call + " r, x" + from + ") ORDER BY x DESC",
                        "r\tx\nnull\t5\nnull\t4\nnull\t3\nnull\t2\nnull\t1\n", null);
                assertBatch("SELECT r || s v FROM (SELECT " + call + " r, s" + from + ")",
                        "v\n1\n2\n3\n4\n5\n", null);
                assertBatch("SELECT x" + from + " WHERE coalesce(" + call + ", x) > 2",
                        "x\n3\n4\n5\n", null);
                assertBatch("SELECT x" + from + " WHERE " + call + " = x",
                        "x\n", null);
                assertBatch("SELECT " + call + " r, count() c" + from,
                        "r\tc\nnull\t5\n", null);
                assertBatchUnordered("SELECT b, first(" + call + ") f, count(" + call + ") c, max(" + call + ") m, sum(" + call + ") a" + from,
                        "b\tf\tc\tm\ta\nfalse\t\t0\t\tnull\ntrue\t\t0\t\tnull\n");
                assertBatch("SELECT first(" + call + ") FILTER (WHERE x > 2) f, count(" + call + ") FILTER (WHERE x > 2) c, sum(" + call + ") FILTER (WHERE b) a, "
                                + "arg_max(" + call + ", x) FILTER (WHERE x > 2) m, string_agg(" + call + ", ',') FILTER (WHERE b) t" + from,
                        "f\tc\ta\tm\tt\n\t0\tnull\tnull\t\n", null);
                assertBatchUnordered("SELECT b, max(" + call + ") FILTER (WHERE x > 2) m" + from,
                        "b\tm\nfalse\t\ntrue\t\n");
                assertBatchUnordered("SELECT l.x, r.x y FROM (SELECT x, " + call + " k" + from + ") l JOIN (SELECT x, NULL k FROM t) r ON l.k = r.k",
                        expectedCross);
                assertBatchUnordered("SELECT " + call + " r" + from + " UNION SELECT s FROM t",
                        "r\n\n1\n2\n3\n4\n5\n");
                assertBatch("SELECT DISTINCT " + call + " r" + from,
                        "r\nnull\n", null);
            }
            // the FILTER runs also for an argument that is always NULL
            assertBatchFails("SELECT first(NULL) FILTER (WHERE dateadd('s', 0, ('bad_' || x)::STRING) > 0) FROM t", "bad_1");
            // no reader of a column of type NULL evaluates it
            assertBatch("SELECT CASE WHEN dateadd('s', 0, ('bad_' || x)::STRING) > 0 THEN NULL END r FROM t",
                    "r\nnull\nnull\nnull\nnull\nnull\n", null);
            assertBatch("SELECT first(CASE WHEN dateadd('s', 0, ('bad_' || x)::STRING) > 0 THEN NULL END) r FROM t",
                    "r\n\n", null);
        });
    }

    @Test
    public void testCatalogueFunctionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            final long mvTxn = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("mv")).getSeqTxn();
            Assert.assertTrue(mvTxn >= 1);
            assertBatchUnorderedNoClear(
                    "SELECT name, suspended, writerTxn, bufferedTxnSize, sequencerTxn, errorTag, errorMessage, memoryPressure FROM wal_tables()",
                    "name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\n"
                            + "base\tfalse\t2\t0\t2\t\t\t0\n"
                            + "lv\tfalse\t0\t0\t0\t\t\t0\n"
                            + "mv\tfalse\t" + mvTxn + "\t0\t" + mvTxn + "\t\t\t0\n"
                            + "v\tfalse\t0\t0\t0\t\t\t0\n"
            );
            assertBatchUnorderedNoClear(
                    "SELECT name, writerTxn, sequencerTxn FROM wal_tables() WHERE name <> 'lv'",
                    "name\twriterTxn\tsequencerTxn\nbase\t2\t2\nmv\t" + mvTxn + "\t" + mvTxn + "\nv\t0\t0\n"
            );
            assertBatchStableNoClear("SELECT * FROM materialized_views()", actual -> {
                Assert.assertEquals(2, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "mv\t");
                TestUtils.assertContains(actual, "\tbase\t");
                TestUtils.assertContains(actual, "\tvalid\t");
                TestUtils.assertContains(actual, "\timmediate\t");
            });
            assertBatchNoClear(
                    "SELECT view_name, base_table_name, view_status, refresh_type FROM materialized_views()",
                    "view_name\tbase_table_name\tview_status\trefresh_type\nmv\tbase\tvalid\timmediate\n"
            );
            assertBatchStableNoClear("SELECT * FROM live_views()", actual -> {
                Assert.assertEquals(2, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "lv\t");
                TestUtils.assertContains(actual, "\tbase\t");
            });
            assertBatchStableNoClear("SELECT * FROM views()", actual -> {
                Assert.assertEquals(2, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "v\tSELECT sym, price FROM base WHERE price > 1\t");
                TestUtils.assertContains(actual, "\tvalid\t");
            });
            assertBatchStableNoClear("SELECT * FROM wal_transactions('base')", actual -> {
                Assert.assertEquals(3, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "sequencerTxn\ttimestamp\twalId\tsegmentId\tsegmentTxn\tstructureVersion\tminTimestamp\tmaxTimestamp\trowCount\talterCommandType");
                TestUtils.assertContains(actual, "\n1\t");
                TestUtils.assertContains(actual, "\n2\t");
            });
            assertBatchNoClear(
                    "SELECT sequencerTxn, structureVersion FROM wal_transactions('base') WHERE sequencerTxn > 1",
                    "sequencerTxn\tstructureVersion\n2\t0\n"
            );
            final String globPrefix = inputRoot.endsWith(File.separator) ? inputRoot : inputRoot + File.separator;
            assertBatchUnorderedNoClear(
                    "SELECT * FROM glob('data/*.parquet')",
                    "path\tdiskSize\tdiskSizeHuman\tmodifiedTime\n"
                            + globPrefix + "data/a.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n".replace("/", File.separator)
                            + globPrefix + "data/b.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n".replace("/", File.separator)
            );
            assertBatchNoClear(
                    "SELECT path, diskSize FROM glob('data/**') ORDER BY path",
                    "path\tdiskSize\n"
                            + globPrefix + "data/a.parquet\t0\n".replace("/", File.separator)
                            + globPrefix + "data/b.parquet\t0\n".replace("/", File.separator)
                            + globPrefix + "data/c.csv\t0\n".replace("/", File.separator)
                            + globPrefix + "data/nested/d.parquet\t0\n".replace("/", File.separator)
            );
            assertBatchUnorderedNoClear(
                    "SELECT * FROM files('" + inputRoot + "')",
                    ("path\tdiskSize\tdiskSizeHuman\tmodifiedTime\n"
                            + "data/a.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/b.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/c.csv\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/nested/d.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n").replace("/", File.separator)
            );
            assertBatchStableNoClear("SELECT * FROM pg_class()", actual -> {
                TestUtils.assertContains(actual, "\tbase\t");
                TestUtils.assertContains(actual, "\tplain\t");
                TestUtils.assertContains(actual, "\tmv\t");
                TestUtils.assertContains(actual, "\tv\t");
                TestUtils.assertContains(actual, "\tlv\t");
            });
            assertBatchUnorderedNoClear(
                    "SELECT relname, relkind FROM pg_catalog.pg_class() WHERE relnamespace = 2_200",
                    """
                            relname\trelkind
                            base\tr
                            lv\tv
                            mv\tm
                            plain\tr
                            v\tv
                            """
            );
            final String[] baseDdl = new String[1];
            assertBatchStableNoClear("SHOW CREATE TABLE base", actual -> {
                TestUtils.assertContains(actual, "CREATE TABLE 'base'");
                TestUtils.assertContains(actual, "PARTITION BY DAY");
                baseDdl[0] = actual;
            });
            assertBatchStableNoClear("SHOW CREATE TABLE plain", actual -> {
                TestUtils.assertContains(actual, "CREATE TABLE 'plain'");
                TestUtils.assertContains(actual, "a INT");
            });
            assertBatchStableNoClear("SHOW CREATE VIEW v", actual -> {
                TestUtils.assertContains(actual, "CREATE VIEW 'v'");
                TestUtils.assertContains(actual, "SELECT sym, price FROM base WHERE price > 1");
            });
            assertBatchStableNoClear("SHOW CREATE MATERIALIZED VIEW mv", actual -> {
                TestUtils.assertContains(actual, "CREATE MATERIALIZED VIEW 'mv'");
                TestUtils.assertContains(actual, "SAMPLE BY 1h");
            });
            assertBatchStableNoClear("SHOW CREATE LIVE VIEW lv", actual -> {
                TestUtils.assertContains(actual, "CREATE LIVE VIEW 'lv'");
                TestUtils.assertContains(actual, "FLUSH EVERY");
            });
            assertBatchStableNoClear("SHOW CREATE DATABASE", actual -> {
                TestUtils.assertContains(actual, "CREATE TABLE 'base'");
                TestUtils.assertContains(actual, "CREATE TABLE 'plain'");
                TestUtils.assertContains(actual, "CREATE VIEW 'v'");
                TestUtils.assertContains(actual, "CREATE MATERIALIZED VIEW 'mv'");
                TestUtils.assertContains(actual, "CREATE LIVE VIEW 'lv'");
            });
            assertBatchStableNoClear("SHOW CREATE DATABASE INCLUDE (TABLES)", actual -> {
                TestUtils.assertContains(actual, "CREATE TABLE 'base'");
                TestUtils.assertContains(actual, "CREATE TABLE 'plain'");
                Assert.assertFalse(actual, actual.contains("CREATE VIEW 'v'"));
                Assert.assertFalse(actual, actual.contains("CREATE MATERIALIZED VIEW 'mv'"));
                Assert.assertFalse(actual, actual.contains("CREATE LIVE VIEW 'lv'"));
            });
            assertBatchNoClear("SELECT ddl FROM (SHOW CREATE TABLE base) WHERE ddl LIKE '%WAL%'", "ddl\n");
            assertBatchNoClear(
                    "SELECT w.name, m.view_status FROM wal_tables() w JOIN materialized_views() m ON w.name = m.view_name",
                    "name\tview_status\nmv\tvalid\n"
            );
            assertBatchUnorderedNoClear(
                    "SELECT name FROM wal_tables() UNION ALL SELECT view_name FROM views() UNION ALL SELECT view_name FROM live_views()",
                    "name\nbase\nlv\nlv\nmv\nv\nv\n"
            );
            assertBatchNoClear("SELECT count() FROM wal_transactions('base')", "count\n2\n");
            // the files of the directory differ from the database's
            assertBatchFails("SELECT * FROM wal_transactions('plain')", "[31] table is not a WAL table: plain");
            assertBatchFails("SELECT * FROM wal_transactions('missing')", "table does not exist: missing");
            assertBatchFails("SHOW CREATE TABLE missing", "table does not exist [table=missing]");
            assertBatchFails("SHOW CREATE TABLE v", "table name expected, got view or materialized view name");
            assertBatchFails("SHOW CREATE VIEW mv", "view name expected, got materialized view name");
            assertBatchFails("SHOW CREATE MATERIALIZED VIEW base", "materialized view name expected, got table name");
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
            final String[] queries = catalogueFunctionQueries();
            final ObjList<RecordCursorFactory> batch = new ObjList<>();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    batch.add(select(sql));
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
                assertReusedBatchFactoriesMatchFresh(queries, batch);
                // an execution returns what it read to the pools when its cursor closes
                Assert.assertEquals(0, engine.getBusyReaderCount());
                try (Path path = new Path()) {
                    Assert.assertTrue(Files.touch(path.of(inputRoot).concat("data").concat("e.parquet").$()));
                    Assert.assertTrue(Files.setLastModified(path.$(), 1_700_000_000_000L));
                }
                assertReusedBatchFactoriesMatchFresh(queries, batch);
                TestUtils.assertContains(outcome(batch.getQuick(5)), "e.parquet");
                for (int c = 0; c < changes.length; c++) {
                    execute(changes[c]);
                    drainWalAndMatViewQueues();
                    assertReusedBatchFactoriesMatchFresh(queries, batch);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    switch (c) {
                        case 0 -> TestUtils.assertContains(outcome(batch.getQuick(21)), "2024-01-03");
                        case 1 -> TestUtils.assertContains(outcome(batch.getQuick(8)), "extra INT");
                        case 2 -> TestUtils.assertContains(outcome(batch.getQuick(0)), "w2\t");
                        case 3 -> TestUtils.assertContains(outcome(batch.getQuick(2)), "v2\t");
                        case 4 -> TestUtils.assertContains(outcome(batch.getQuick(9)), "SELECT sym FROM base");
                        case 5 -> {
                            TestUtils.assertEquals("view_name\tview_status\n", outcome(batch.getQuick(3)));
                            TestUtils.assertContains(outcome(batch.getQuick(11)), "does not exist");
                        }
                        case 6 -> {
                            TestUtils.assertEquals("view_name\tbase_table_name\tview_status\tinvalidation_reason\n", outcome(batch.getQuick(1)));
                            TestUtils.assertContains(outcome(batch.getQuick(10)), "does not exist");
                        }
                        case 7 -> Assert.assertFalse(outcome(batch.getQuick(2)).contains("v2\t"));
                        case 8 ->
                                TestUtils.assertContains(outcome(batch.getQuick(8)), "table does not exist [table=base]");
                    }
                }
                TestUtils.assertContains(outcome(batch.getQuick(4)), "table does not exist: base");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                Misc.freeObjList(batch);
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
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        final String hidden = outcome(batch, hiding);
                        final String visible = outcome(batch, sqlExecutionContext);
                        final String hiddenAgain = outcome(batch, hiding);
                        Assert.assertNotEquals(sql, visible, hidden);
                        Assert.assertEquals(sql, hidden, hiddenAgain);
                        switch (i) {
                            case 4 -> {
                                TestUtils.assertEquals("sequencerTxn\n1\n", visible);
                                TestUtils.assertContains(hidden, "table does not exist: secret");
                            }
                            case 6, 16, 17 -> {
                                TestUtils.assertContains(hidden, "permission denied");
                                Assert.assertFalse(sql, visible.contains("permission denied"));
                            }
                            case 7, 8, 9, 10 -> {
                                TestUtils.assertContains(visible, "CREATE ");
                                TestUtils.assertContains(hidden, "does not exist");
                            }
                            case 14 -> {
                                TestUtils.assertContains(visible, "\ng\n");
                                Assert.assertFalse(sql, hidden.contains("\ng\n"));
                            }
                            default -> {
                                TestUtils.assertContains(sql, visible, "secret");
                                Assert.assertFalse(sql, hidden.contains("secret"));
                            }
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

            final String[] tPartitions = new String[1];
            assertBatchStable("SELECT * FROM table_partitions('t')", actual -> {
                Assert.assertEquals(4, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "0\tDAY\t2024-01-01\t");
                TestUtils.assertContains(actual, "1\tDAY\t2024-01-03\t");
                TestUtils.assertContains(actual, "null\tDAY\t2024-01-02.detached\t");
                tPartitions[0] = actual;
            });
            assertBatch("SHOW PARTITIONS FROM t", tPartitions[0], null);
            assertBatchStable("SELECT * FROM table_partitions('u')", actual -> TestUtils.assertContains(actual, "index\tpartitionBy\tname\t"));
            assertBatchStable("SELECT * FROM table_partitions('w')", actual -> {
                Assert.assertEquals(3, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "0\tHOUR\t2024-01-01T00\t");
                TestUtils.assertContains(actual, "1\tHOUR\t2024-01-01T05\t");
            });
            assertBatch("SELECT * FROM table_columns('t')", """
                    column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                    ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t
                    s\tSYMBOL\ttrue\t256\ttrue\t128\t4\tfalse\tfalse\tBITMAP\t
                    v\tVARCHAR\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                    d\tDOUBLE\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                    """, null);
            assertBatch("SELECT * FROM table_columns('w')", """
                    column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                    ts\tTIMESTAMP_NS\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t
                    x\tLONG\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                    """, null);
            assertBatch("SHOW COLUMNS FROM u", """
                    column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                    a\tINT\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                    b\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                    """, null);
            assertBatchStable("SELECT * FROM tables()", actual -> {
                Assert.assertEquals(4, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "\tt\t");
                TestUtils.assertContains(actual, "\tu\t");
                TestUtils.assertContains(actual, "\tw\t");
            });
            assertBatchStable("SELECT table_name, table_type, table_row_count, table_min_timestamp, table_write_amp_p50 FROM tables() WHERE walEnabled", actual -> {
                Assert.assertEquals(2, actual.split("\n", -1).length - 1);
                TestUtils.assertContains(actual, "\nw\tT\t2\t2024-01-01T00:00:00.000000Z\t");
            });
            assertBatchUnordered("SELECT * FROM all_tables()", "table_name\nt\nu\nw\n");
            assertBatchUnordered("SHOW TABLES", "table_name\nt\nu\nw\n");
            assertBatch("SELECT name, numRows FROM table_partitions('t') WHERE numRows > 2", "name\tnumRows\n2024-01-03\t3\n", null);
            assertBatch("SELECT p.name, c.\"column\" FROM table_partitions('t') p CROSS JOIN table_columns('u') c", """
                    name\tcolumn
                    2024-01-01\ta
                    2024-01-01\tb
                    2024-01-03\ta
                    2024-01-03\tb
                    2024-01-02.detached\ta
                    2024-01-02.detached\tb
                    """, null);
            assertBatchUnordered("SELECT table_name FROM all_tables() UNION ALL SELECT \"column\" FROM table_columns('t')", """
                    table_name
                    d
                    s
                    t
                    ts
                    u
                    v
                    w
                    """);

            // more rows than a batch
            execute("CREATE TABLE many AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, x FROM long_sequence(2_100)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertBatch("SELECT count() FROM table_partitions('many')", "count\n2100\n", null);
            final StringSink expectedMany = new StringSink();
            expectedMany.put("index\tname\tminTimestamp\tnumRows\n");
            final long startTs = MicrosTimestampDriver.floor("2024-01-01");
            for (int i = 0; i < 2_100; i++) {
                final long ts = startTs + i * 3_600_000_000L;
                expectedMany.put(i).put('\t');
                PartitionBy.setSinkForPartition(expectedMany, ColumnType.TIMESTAMP, PartitionBy.HOUR, ts);
                expectedMany.put('\t');
                MicrosTimestampDriver.INSTANCE.append(expectedMany, ts);
                expectedMany.put("\t1\n");
            }
            assertBatch("SELECT index, name, minTimestamp, numRows FROM table_partitions('many')", expectedMany.toString(), null);

            assertBatchFails("SELECT * FROM table_partitions('missing')", "[31] table does not exist [table=missing]");
            assertBatchFails("SELECT * FROM table_columns('missing')", "[28] table does not exist [table=missing]");
            assertBatchFails("SHOW COLUMNS FROM missing", "table does not exist [table=missing]");
            assertBatchFails("SHOW PARTITIONS FROM missing", "table does not exist [table=missing]");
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
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    batch.add(select(sql));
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
                assertReusedBatchFactoriesMatchFresh(queries, batch);
                for (int c = 0; c < changes.length; c++) {
                    execute(changes[c]);
                    assertReusedBatchFactoriesMatchFresh(queries, batch);
                    switch (c) {
                        case 0 -> TestUtils.assertContains(outcome(batch.getQuick(0)), "\nv\n");
                        case 1 -> TestUtils.assertContains(outcome(batch.getQuick(3)), "\nc\tSYMBOL\ttrue\t256\n");
                        case 2 ->
                                TestUtils.assertContains(outcome(batch.getQuick(5)), "\n2\t2024-01-03\t1\tfalse\tfalse\n");
                        case 3 -> TestUtils.assertContains(outcome(batch.getQuick(3)), "\naa\tINT\tfalse\t0\n");
                        case 4 -> Assert.assertFalse(outcome(batch.getQuick(3)).contains("\nc\t"));
                        case 5 -> TestUtils.assertContains(outcome(batch.getQuick(2)), "t\tDAY\t3\tDAY\t");
                        case 6 -> TestUtils.assertContains(outcome(batch.getQuick(2)), "t\tDAY\t3\tDAY\t7\n");
                        case 7 ->
                                TestUtils.assertContains(outcome(batch.getQuick(5)), "2024-01-01.detached\t1\ttrue\tfalse\n");
                        case 8 -> Assert.assertFalse(outcome(batch.getQuick(5)).contains("2024-01-02"));
                        case 9 -> Assert.assertFalse(outcome(batch.getQuick(5)).contains("2024-01-03"));
                        case 10 -> Assert.assertFalse(outcome(batch.getQuick(0)).contains("\nv\n"));
                        default -> {
                        }
                    }
                }
                // the table the functions read is gone
                TestUtils.assertContains(failureOf(batch.getQuick(3)), "table does not exist [table=t]");
                TestUtils.assertContains(failureOf(batch.getQuick(6)), "table does not exist [table=t]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                Misc.freeObjList(batch);
            }
        });
    }

    @Test
    public void testCatalogueStatementsAndPostgresCataloguesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            assertBatchStable("SELECT * FROM information_schema.tables()", actual -> {
                TestUtils.assertContains(actual, "\tbase\t");
                TestUtils.assertContains(actual, "\tplain\t");
                TestUtils.assertContains(actual, "\tmv\t");
                TestUtils.assertContains(actual, "\tv\t");
                TestUtils.assertContains(actual, "\tlv\t");
            });
            assertBatchStable("SELECT * FROM information_schema.columns()", actual -> {
                TestUtils.assertContains(actual, "\tbase\tsym\t");
                TestUtils.assertContains(actual, "\tplain\ta\t");
            });
            assertBatchStable("SELECT * FROM information_schema.questdb_columns()", actual -> {
                TestUtils.assertContains(actual, "\tbase\tsym\t");
                TestUtils.assertContains(actual, "\tplain\ta\t");
            });
            assertBatch("SELECT * FROM information_schema.character_sets()",
                    "character_set_catalog\tcharacter_set_schema\tcharacter_set_name\tcharacter_repertoire\tform_of_use\tdefault_collate_catalog\tdefault_collate_schema\tdefault_collate_name \n"
                            + "\t\tUTF8\tUCS\tUTF8\tpublic\tpublic\ten_US.utf8\n",
                    null);
            assertBatchStable("SELECT table_name, column_name FROM information_schema.columns() WHERE data_type = 'double precision'", actual -> {
                TestUtils.assertContains(actual, "base\tprice\n");
                TestUtils.assertContains(actual, "mv\tprice\n");
            });
            assertBatchStable("SELECT * FROM pg_attribute()", actual -> TestUtils.assertContains(actual, "\tsym\t"));
            assertBatchStable("SELECT * FROM pg_attrdef()", actual -> TestUtils.assertContains(actual, "adrelid\t"));
            assertBatchStable("SELECT * FROM pg_namespace()", actual -> {
                TestUtils.assertContains(actual, "pg_catalog");
                TestUtils.assertContains(actual, "public");
            });
            assertBatchStable("SELECT * FROM pg_catalog.pg_type()", actual -> TestUtils.assertContains(actual, "\tint4\t"));
            assertBatchStable("SELECT * FROM pg_proc()", actual -> TestUtils.assertContains(actual, "proname\t"));
            assertBatchStable("SELECT * FROM pg_database()", actual -> TestUtils.assertContains(actual, "qdb"));
            assertBatchStable("SELECT * FROM pg_extension()", actual -> TestUtils.assertContains(actual, "extname\t"));
            assertBatchStable("SELECT * FROM pg_get_keywords()", actual -> TestUtils.assertContains(actual, "select\t"));
            assertBatchStable("SELECT * FROM pg_locks()", actual -> TestUtils.assertContains(actual, "locktype\t"));
            assertBatchStable("SELECT * FROM pg_catalog.pg_index()", actual -> TestUtils.assertContains(actual, "indexrelid\t"));
            assertBatchStable("SELECT * FROM pg_roles()", actual -> TestUtils.assertContains(actual, "rolname\t"));
            assertBatchStable("SELECT * FROM pg_description()", actual -> TestUtils.assertContains(actual, "objoid\t"));
            assertBatchStable("SELECT * FROM information_schema.table_constraints()", actual -> TestUtils.assertContains(actual, "constraint_catalog\t"));
            assertBatchStable("SELECT c.relname, a.attname FROM pg_class() c JOIN pg_attribute() a ON c.oid = a.attrelid ORDER BY 1, 2", actual -> {
                TestUtils.assertContains(actual, "base\tprice\nbase\tsym\nbase\tts\n");
                TestUtils.assertContains(actual, "plain\ta\nplain\tb\n");
            });
            assertBatchStable("SELECT * FROM keywords()", actual -> TestUtils.assertContains(actual, "\nselect\n"));
            assertBatchStable("SELECT * FROM functions()", actual -> TestUtils.assertContains(actual, "abs\t"));
            assertBatchStable("SELECT count() FROM functions() WHERE type = 'GROUP_BY'", actual -> {
                final long groupByCount = Long.parseLong(actual.substring("count\n".length()).trim());
                Assert.assertTrue(actual, groupByCount > 20);
            });
            assertBatchStable("SELECT * FROM table_storage()", actual -> {
                TestUtils.assertContains(actual, "\nbase\t");
                TestUtils.assertContains(actual, "\nplain\t");
            });
            assertBatchStable("SELECT table_name FROM writer_pool() ORDER BY table_name", actual -> TestUtils.assertContains(actual, "table_name\n"));
            assertBatchStable("SELECT tableName, rowCount, diskSize FROM table_storage() WHERE walEnabled", actual -> {
                TestUtils.assertContains(actual, "\nbase\t3\t");
                TestUtils.assertContains(actual, "\nmv\t");
                TestUtils.assertContains(actual, "\nlv\t");
            });
            assertBatchStable("SELECT * FROM table_writer_metrics()", actual -> TestUtils.assertContains(actual, "name\tvalue\n"));
            assertBatchStable("SELECT count() FROM memory_metrics()", actual -> {
                final long metricCount = Long.parseLong(actual.substring("count\n".length()).trim());
                Assert.assertTrue(actual, metricCount > 0);
            });
            assertBatchStable("SELECT * FROM export_activity()", actual -> TestUtils.assertContains(actual, "export_id\t"));
            assertBatchStable("SELECT * FROM checkpoint_status()", actual -> TestUtils.assertContains(actual, "in_progress\t"));
            assertBatchUnordered("SELECT * FROM import_files()",
                    ("path\tdiskSize\tdiskSizeHuman\tmodifiedTime\n"
                            + "data/a.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/b.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/c.csv\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n"
                            + "data/nested/d.parquet\t0\t0.0 B\t2023-11-14T22:13:20.000Z\n").replace("/", File.separator));
            assertBatchStable("SELECT * FROM export_files()", actual -> TestUtils.assertContains(actual, "path\tdiskSize\t"));
            assertBatch("SHOW server_version", "server_version\n" + ShowServerVersionCursorFactory.SERVER_VERSION + "\n", null);
            assertBatch("SHOW server_version_num", "server_version_num\n" + Constants.PG_COMPATIBLE_VERSION_NUM + "\n", null);
            assertBatch("SHOW TIME ZONE", "TimeZone\nUTC\n", null);
            assertBatch("SHOW search_path", "search_path\n\"$user\", public\n", null);
            assertBatch("SHOW datestyle", "DateStyle\nISO,YMD\n", null);
            assertBatch("SHOW max_identifier_length", "max_identifier_length\n63\n", null);
            assertBatch("SHOW standard_conforming_strings", "standard_conforming_strings\non\n", null);
            assertBatch("SHOW TRANSACTION ISOLATION LEVEL", "transaction_isolation\nread committed\n", null);
            assertBatch("SHOW transaction_isolation", "transaction_isolation\nread committed\n", null);
            assertBatch("SHOW default_transaction_read_only", "default_transaction_read_only\noff\n", null);
            // each execution lists the running queries, and SHOW PARAMETERS iterates the server's configuration
            assertBatch("SELECT query FROM query_activity()", "query\nSELECT query FROM query_activity()\n", null);
            assertBatchStable("SHOW PARAMETERS", actual -> TestUtils.assertContains(actual, "\ncairo.commit.lag\t"));
            assertBatch("SELECT property_path, value FROM (SHOW PARAMETERS) WHERE property_path = 'cairo.commit.lag'",
                    "property_path\tvalue\ncairo.commit.lag\t" + configuration.getO3MaxLag() + "\n", null);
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
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        final String hidden = outcome(batch, hiding);
                        final String visible = outcome(batch, sqlExecutionContext);
                        final String hiddenAgain = outcome(batch, hiding);
                        Assert.assertFalse(sql, hidden.contains("secret\n"));
                        Assert.assertEquals(sql, hidden, hiddenAgain);
                        switch (i) {
                            case 0 -> {
                                TestUtils.assertEquals("table does not exist [table=secret]", hidden);
                                TestUtils.assertContains(visible, "index\tpartitionBy\tname\t");
                            }
                            case 1 -> {
                                TestUtils.assertEquals("table does not exist [table=secret]", hidden);
                                TestUtils.assertContains(visible, "\na\tINT\t");
                            }
                            case 2, 3 -> {
                                TestUtils.assertEquals("table_name\nopen\n", hidden);
                                TestUtils.assertEquals("table_name\nopen\nsecret\n", sortedRows(visible));
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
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
            assertBatchRowsBeforeError("SELECT v, b FROM " + waits, "1\tfalse\n2\tfalse\n3\tfalse\n", suspended);
            // a window, a sort over a union and a join keep every row and read each value they keep
            for (String sql : new String[]{
                    "SELECT v, b, row_number() OVER () rn FROM " + waits + " ORDER BY v DESC LIMIT 1",
                    "SELECT v, b FROM (SELECT * FROM " + waits + " UNION ALL SELECT 0 v, true b FROM long_sequence(1)) ORDER BY v DESC LIMIT 1",
                    "SELECT q.v, q.b FROM " + waits + " q JOIN j ON (v) ORDER BY q.v DESC LIMIT 1"
            }) {
                assertBatchFails(sql, suspended);
            }
            // a Top K over a scan computes the projection of the rows it emits only, so it never waits for v = 4
            final String top = "SELECT v, b FROM " + waits + " ORDER BY v DESC LIMIT 1";
            withQueryEngine(QueryEngine.BATCH, () -> {
                final StringSink batch = new StringSink();
                printSql(top, batch);
                TestUtils.assertEquals("v\tb\n10\tfalse\n", batch);
            });
            // the cursor raises the failure in place of the row, not where the row's value is read
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT v, b FROM " + waits); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int v = 1; v <= 3; v++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                    }
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), suspended);
                }
            });
            // by contrast a value of v = 4 that fails, a Cairo error or a cast, is an error of its cell, which the Top K
            // never reads; these run last, as the assertion clears the engine and with it the suspension
            assertBatch("SELECT v, b FROM (SELECT v, dim_length(ARRAY[1.0, 2.0], CASE WHEN v = 4 THEN 2 ELSE 1 END) b FROM w) ORDER BY v DESC LIMIT 1",
                    "v\tb\n10\t2\n", null);
            assertBatch("SELECT v, b FROM (SELECT v, CASE WHEN v = 4 THEN 'x' ELSE '1' END::INT b FROM w) ORDER BY v DESC LIMIT 1",
                    "v\tb\n10\t1\n", null);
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
            // {projection, header, bValue, cValue, dValue}
            final String[][] projections = {
                    // arithmetic and casts
                    {"s::VARCHAR t", "k\tt\n", "1.5000", "2.5000", "-1.0000"},
                    {"s::STRING t", "k\tt\n", "1.5000", "2.5000", "-1.0000"},
                    {"s::DOUBLE t", "k\tt\n", "1.5", "2.5", "-1.0"},
                    {"s::LONG t", "k\tt\n", "1", "2", "-1"},
                    {"s * 2 t", "k\tt\n", "3.0000", "5.0000", "-2.0000"},
                    {"s + 1 t", "k\tt\n", "2.5000", "3.5000", "0.0000"},
                    {"s - s t", "k\tt\n", "0.0000", "0.0000", "0.0000"},
                    {"s::DOUBLE * 2 t", "k\tt\n", "3.0", "5.0", "-2.0"},
                    {"-s t", "k\tt\n", "-1.5000", "-2.5000", "1.0000"},
                    // comparisons and function calls
                    {"s > 0 t", "k\tt\n", "true", "true", "false"},
                    {"s = 1.5m t", "k\tt\n", "true", "false", "false"},
                    {"s IS NULL t", "k\tt\n", "false", "false", "false"},
                    {"abs(s) t", "k\tt\n", "1.5000", "2.5000", "1.0000"},
                    {"round(s, 1) t", "k\tt\n", "1.5", "2.5", "-1.0"},
                    {"length(s::VARCHAR) t", "k\tt\n", "6", "6", "7"},
                    {"concat(s::VARCHAR, 'x') t", "k\tt\n", "1.5000x", "2.5000x", "-1.0000x"},
                    {"coalesce(s, 0) t", "k\tt\n", "1.5000", "2.5000", "-1.0000"},
                    // CASE: a condition that reads the cell fails the row's value, a branch it does not take reads nothing
                    {"CASE WHEN s > 0 THEN 1 ELSE 0 END t", "k\tt\n", "1", "1", "0"},
                    {"CASE WHEN k = 'a' THEN NULL ELSE s END t", "k\tt\n", "1.5000", "2.5000", "-1.0000"},
                    {"CASE WHEN k = 'a' THEN 0 ELSE s::DOUBLE END t", "k\tt\n", "1.5", "2.5", "-1.0"},
                    {"CASE WHEN k <> 'a' THEN s::VARCHAR END t", "k\tt\n", "1.5000", "2.5000", "-1.0000"},
                    // a bind variable, and a column that reads an earlier column
                    {"s * $1 t", "k\tt\n", "4.5000", "7.5000", "-3.0000"},
                    {"s::VARCHAR t, concat(t, 'y') u", "k\tt\tu\n", "1.5000\t1.5000y", "2.5000\t2.5000y", "-1.0000\t-1.0000y"},
                    // a value that fails in the projection itself
                    {"CASE WHEN k = 'a' THEN 'x' ELSE '1' END::INT t", "k\tt\n", "1", "1", "1"}
            };
            for (String[] entry : projections) {
                final String projection = entry[0];
                final String header = entry[1];
                final String rowB = "b\t" + entry[2] + "\n";
                final String rowC = "c\t" + entry[3] + "\n";
                final String rowD = "d\t" + entry[4] + "\n";
                bindVariableService.clear();
                bindVariableService.setInt(0, 3);
                assertBatch("SELECT k, " + projection + " FROM " + groups + " ORDER BY k DESC LIMIT 1", header + rowD, null);
                assertBatch("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1, 3", header + rowB + rowC, null);
                assertBatch("SELECT k, " + projection + " FROM " + groups + " ORDER BY n, k DESC LIMIT 3", header + rowD + rowC + rowB, null);
                // a CASE that does not read the failing cell of a returns every row
                if (projection.endsWith("::INT t")) {
                    assertBatchFails("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1", "inconvertible value: x [CHAR -> INT]");
                } else if (!projection.startsWith("CASE WHEN k")) {
                    assertBatchFails("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1", overflow);
                } else {
                    final String aVal = projection.contains("THEN 0") ? "0.0" : "";
                    assertBatch("SELECT k, " + projection + " FROM " + groups + " ORDER BY k LIMIT 1", header + "a\t" + aVal + "\n", null);
                }
            }
            // a kernel that cannot fail reads a column whose cell failed in a projection below a sort
            final String failedInt = "SELECT k, i + 1 u FROM (SELECT k, CASE WHEN k = 'a' THEN 'x' ELSE '1' END::INT i FROM " + groups + " ORDER BY k)";
            assertBatch(failedInt + " ORDER BY k DESC LIMIT 1", "k\tu\nd\t2\n", null);
            assertBatchFails(failedInt + " ORDER BY k LIMIT 1", "inconvertible value: x [CHAR -> INT]");
            assertBatchRowsBeforeError("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k DESC", "d\t-1.0000\nc\t2.5000\nb\t1.5000\n", overflow);
            assertBatch("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k LIMIT -3", "k\tt\nb\t1.5000\nc\t2.5000\nd\t-1.0000\n", null);
            assertBatchFails("SELECT k, s::VARCHAR t FROM " + groups + " ORDER BY k DESC LIMIT -1", overflow);
            // a filter raises the error of a cell it reads to decide, and only then
            assertBatchFails("SELECT k, s FROM " + groups + " WHERE s > 0", overflow);
            assertBatchFails("SELECT k, t FROM " + text + " WHERE t IS NOT NULL", overflow);
            assertBatch("SELECT k, s FROM " + groups + " WHERE k <> 'a' AND s > 0 ORDER BY k", "k\ts\nb\t1.5000\nc\t2.5000\n", null);
            assertBatch("SELECT * FROM " + text + " WHERE k <> 'a' ORDER BY k", "k\tt\tn\nb\t1.5000\t1\nc\t2.5000\t1\nd\t-1.0000\t1\n", null);
            assertBatch("SELECT * FROM " + text + " WHERE n < 3 ORDER BY k", "k\tt\tn\nb\t1.5000\t1\nc\t2.5000\t1\nd\t-1.0000\t1\n", null);
            // an aggregate raises the error of a cell it reads as a key or an argument
            assertBatch("SELECT n, count() c FROM " + text + " GROUP BY n ORDER BY n", "n\tc\n1\t3\n3\t1\n", null);
            assertBatch("SELECT k, max(t) m FROM " + text + " WHERE k <> 'a' GROUP BY k ORDER BY k", "k\tm\nb\t1.5000\nc\t2.5000\nd\t-1.0000\n", null);
            assertBatchFails("SELECT t, count() c FROM " + text + " GROUP BY t ORDER BY t", overflow);
            assertBatchFails("SELECT n, max(t) m FROM " + text + " GROUP BY n ORDER BY n", overflow);
            // a join keeps the error with the payload of either side and raises it when it reads a key
            assertBatch("SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON (k) WHERE j.w > 1 ORDER BY g.k", "k\tt\tw\nb\t1.5000\t2\nd\t-1.0000\t4\n", null);
            assertBatch("SELECT j.k, g.t, j.w FROM j JOIN " + text + " g ON (k) WHERE j.w > 1 ORDER BY j.k", "k\tt\tw\nb\t1.5000\t2\nd\t-1.0000\t4\n", null);
            assertBatch("SELECT j.k, g.t, j.w FROM j LEFT JOIN " + text + " g ON (k) WHERE j.w > 1 ORDER BY j.k", "k\tt\tw\nb\t1.5000\t2\nd\t-1.0000\t4\n", null);
            assertBatch("SELECT g.k, g.t FROM " + text + " g CROSS JOIN j WHERE j.w = 4 AND g.k = 'b'", "k\tt\nb\t1.5000\n", null);
            // a projection whose column reads an earlier column of it evaluates as a level of its own
            assertBatch("SELECT g.k, g.u, j.w FROM (SELECT k, s::VARCHAR t, concat(t, 'y') u FROM " + groups + ") g JOIN j ON (k) WHERE j.w > 1 ORDER BY g.k",
                    "k\tu\tw\nb\t1.5000y\t2\nd\t-1.0000y\t4\n", null);
            assertBatchFails("SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON g.t = j.w::VARCHAR ORDER BY g.k", overflow);
            // the batch sort reads the values of the rows it emits only, by the read-time rule
            for (String sql : new String[]{
                    "SELECT k, t FROM (SELECT k, t FROM " + text + " UNION ALL SELECT 'z' k, '1' t FROM long_sequence(1)) ORDER BY k DESC LIMIT 1",
                    // the projection that casts a branch's column to the type of the union keeps the failing cell
                    "SELECT k, t FROM (SELECT k, CAST(s AS FLOAT) t FROM " + groups + " UNION ALL SELECT 'z' k, 1.0 t FROM long_sequence(1)) ORDER BY k DESC LIMIT 1",
                    // an order-sensitive projection, which computes a value when an operation above it reads it, and its filter
                    "SELECT k, t FROM (SELECT * FROM (SELECT k, s::DOUBLE t, rnd_int(1, 2, 0) * 0 r FROM " + groups + ") WHERE r = 0"
                            + " UNION ALL SELECT 'z' k, 1.0 t, 0 r FROM long_sequence(1)) ORDER BY k DESC LIMIT 1"
            }) {
                final boolean isNumeric = sql.contains("DOUBLE") || sql.contains("FLOAT");
                assertBatch(sql, isNumeric ? "k\tt\nz\t1.0\n" : "k\tt\nz\t1\n", null);
                // a sort that emits a range copies the rows it keeps
                final String range = sql.replace("LIMIT 1", "LIMIT 1, 3");
                assertBatch(range, isNumeric ? "k\tt\nd\t-1.0\nc\t2.5\n" : "k\tt\nd\t-1.0000\nc\t2.5000\n", null);
                // emitting key 'a' raises the cell's error
                assertBatchFails(sql.replace("ORDER BY k DESC LIMIT 1", "ORDER BY k LIMIT 1"), overflow);
            }
            final String joined = "SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON (k) ORDER BY g.k DESC LIMIT 1";
            assertBatch(joined, "k\tt\tw\nd\t-1.0000\t4\n", null);
            assertBatchFails("SELECT g.k, g.t, j.w FROM " + text + " g JOIN j ON (k) ORDER BY g.k LIMIT 1", overflow);
            final String windowed = "SELECT k, t, row_number() OVER () rn FROM " + text + " ORDER BY k DESC LIMIT 1";
            assertBatch(windowed, "k\tt\trn\nd\t-1.0000\t4\n", null);
            assertBatchFails("SELECT k, t, row_number() OVER () rn FROM " + text + " ORDER BY k LIMIT 1", overflow);
            // a projection with a volatile value computes its rows one by one, each left to right
            final String volatileRows = "SELECT k, s::VARCHAR t, rnd_int(1, 2, 0) * 0 r FROM " + groups + " ORDER BY k DESC LIMIT 1";
            assertBatch(volatileRows, "k\tt\tr\nd\t-1.0000\t0\n", null);
            assertBatchFails("SELECT k, s::VARCHAR t, rnd_int(1, 2, 0) * 0 r FROM " + groups + " ORDER BY k LIMIT 1", overflow);
            // a time series join copies the slave rows it may match, and their values when it reads them: the value of
            // the slave row of time 2 fails, and no master row matches that row
            execute("CREATE TABLE am (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO am VALUES ('a', 1), ('a', 4), ('b', 5)");
            execute("CREATE TABLE asl (k SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO asl VALUES ('a', 1, 1), ('a', 2, 2), ('a', 3, 3), ('b', 2, 4)");
            final String slave = "(SELECT k, CASE WHEN x = 2 THEN 'x' ELSE '1' END::INT i, ts FROM asl)";
            assertBatch("SELECT am.k, am.ts, s.i FROM am ASOF JOIN " + slave + " s ON (k) WHERE am.k = 'a'",
                    "k\tts\ti\na\t1970-01-01T00:00:00.000001Z\t1\na\t1970-01-01T00:00:00.000004Z\t1\n", "ts");
            assertBatchFails("SELECT am.k, am.ts, s.i FROM am ASOF JOIN " + slave + " s ON (k)", "inconvertible value: x [CHAR -> INT]");
        });
        runParallel(4, (engine, compiler, context) -> {
            // a projection in the drivers: a value of the projection fails in one row, an input cell fails in another
            engine.execute("CREATE TABLE p (x LONG, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the sum of key 1 adds three of the large values and fails
            engine.execute("INSERT INTO p SELECT x, CASE WHEN x IN (1, 30_001, 60_001) THEN " + big + " ELSE x::DECIMAL(76, 4) END,"
                    + " (x * 1_000_000L)::TIMESTAMP FROM long_sequence(100_000)", context);
            final String values = "SELECT x, CASE WHEN x = 70_000 THEN 'x' ELSE '1' END::INT i, x::VARCHAR || 'v' t FROM p";
            final long[] sums = new long[30_000];
            for (long x = 1; x <= 100_000; x++) {
                final int k = (int) (x % 30_000);
                if (k != 1) {
                    sums[k] += x;
                }
            }
            final StringSink expectedDesc = new StringSink();
            expectedDesc.put("k\tt\tu\n");
            for (int k = 29_999; k >= 29_996; k--) {
                expectedDesc.put(k).put('\t').put(sums[k]).put(".0000\t").put(sums[k] * 2).put(".0000\n");
            }
            final StringSink expectedAsc = new StringSink();
            expectedAsc.put("k\tt\n");
            for (int k : new int[]{0, 2, 3}) {
                expectedAsc.put(k).put('\t').put(sums[k]).put(".0000\n");
            }
            final String[][] parallelCases = {
                    {values + " ORDER BY x DESC LIMIT 3",
                            "x\ti\tt\n100000\t1\t100000v\n99999\t1\t99999v\n99998\t1\t99998v\n"},
                    {values + " ORDER BY x LIMIT 69_996, 69_999",
                            "x\ti\tt\n69997\t1\t69997v\n69998\t1\t69998v\n69999\t1\t69999v\n"},
                    {"SELECT * FROM (" + values + ") WHERE x <> 70_000 AND i = 1 ORDER BY x LIMIT 69_997, 69_999",
                            "x\ti\tt\n69998\t1\t69998v\n69999\t1\t69999v\n"},
                    {"SELECT k, s::VARCHAR t, s * 2 u FROM (SELECT x % 30_000 k, sum(v) s FROM p GROUP BY k) ORDER BY k DESC LIMIT 4",
                            expectedDesc.toString()},
                    {"SELECT k, s::VARCHAR t FROM (SELECT x % 30_000 k, sum(v) s FROM p GROUP BY k) WHERE k <> 1 ORDER BY k LIMIT 3",
                            expectedAsc.toString()},
                    {"SELECT count() c, count(t) n FROM (SELECT x, i, t FROM (" + values + ") WHERE x <> 70_000)",
                            "c\tn\n99999\t99999\n"}
            };
            for (String[] test : parallelCases) {
                TestUtils.assertEquals(test[0], test[1], printRows(compiler, context, test[0], QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testComparisonKeepsOperandErrorOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bad_times (a TIMESTAMP, b TIMESTAMP)");
            execute("INSERT INTO bad_times VALUES ('2300-01-01', '2400-01-01')");
            final String expectedA = "inconvertible value: " + MicrosTimestampDriver.floor("2300-01-01") + " [TIMESTAMP -> TIMESTAMP_NS]";
            final String expectedB = "inconvertible value: " + MicrosTimestampDriver.floor("2400-01-01") + " [TIMESTAMP -> TIMESTAMP_NS]";
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String op : new String[]{"<", ">", "<=", ">="}) {
                    final String sql = "SELECT a FROM bad_times WHERE (a::timestamp_ns)::long " + op + " (b::timestamp_ns)::long";
                    // FunctionFactoryCache derives '>' and '<=' by swapping '<' operands, so b evaluates first for them.
                    final String expected = (">".equals(op) || "<=".equals(op)) ? expectedB : expectedA;
                    try (RecordCursorFactory batch = select(sql)) {
                        Assert.assertEquals(sql, expected, failureOf(batch));
                    }
                }
            });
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
            final byte[] bs = {-128, -127, 127, -5, 0};
            final short[] ss = {-32_768, -32_767, 32_767, -5, 0};
            final int[] is = {Numbers.INT_NULL, -2_147_483_647, 2_147_483_647, -5, 0};
            // +/-3.4028235E38 as DOUBLE literals exceed +/-Float.MAX_VALUE (3.4028234663852886E38), so CAST(... AS FLOAT) yields NaN
            final float[] fs = {Float.NaN, Float.NaN, Float.NaN, -5.5f, 0.0f};
            final int[] ips = {Numbers.IPv4_NULL, 0x0000_0001, 0xFFFF_FFFF, 0x0A00_0005, 0x8000_0000};
            final StringSink expected = new StringSink();
            for (String value : values) {
                for (String target : targets) {
                    // BOOLEAN and IPv4 have no cast to DECIMAL, nor does DECIMAL(18, 2) hold the largest FLOAT
                    if (target.startsWith("DECIMAL") && (value.equals("s > 0") || value.startsWith("ip") || value.equals("-f"))) {
                        continue;
                    }
                    expected.clear();
                    expected.put("v\n");
                    for (int x = 1; x <= 5_000; x++) {
                        final int mod5 = x % 5;
                        switch (value) {
                            case "-b" -> appendCastFromLong(expected, (byte) -bs[mod5], false, target);
                            case "abs(b)" ->
                                    appendCastFromLong(expected, (short) Math.abs((short) bs[mod5]), false, target);
                            case "-s" -> appendCastFromLong(expected, (short) -ss[mod5], false, target);
                            case "abs(s)" -> appendCastFromLong(expected, (short) Math.abs(ss[mod5]), false, target);
                            case "d::CHAR" -> appendCastFromLong(expected, x % 10, false, target);
                            case "s > 0" -> appendCastFromLong(expected, ss[mod5] > 0 ? 1 : 0, false, target);
                            case "abs(i)" -> {
                                final int v = Math.abs(is[mod5]);
                                appendCastFromLong(expected, v, v == Numbers.INT_NULL, target);
                            }
                            case "i + 1" -> {
                                final int iv = is[mod5];
                                final int v = iv == Numbers.INT_NULL ? Numbers.INT_NULL : iv + 1;
                                appendCastFromLong(expected, v, v == Numbers.INT_NULL, target);
                            }
                            case "-f" -> appendCastFromFloat(expected, -fs[mod5], target);
                            case "ip & '255.255.255.0'::IPv4" -> {
                                final int ip = ips[mod5] == Numbers.IPv4_NULL ? Numbers.IPv4_NULL : (ips[mod5] & 0xFFFF_FF00);
                                if (target.equals("INT")) {
                                    final int iv = ip == Numbers.IPv4_NULL ? Numbers.INT_NULL : ip;
                                    expected.put(iv == Numbers.INT_NULL ? "null" : Integer.toString(iv));
                                } else {
                                    // IPv4 widens through STRING for all other numeric/date targets; dotted quad fails parsing quietly
                                    switch (target) {
                                        case "BYTE", "SHORT" -> expected.put('0');
                                        case "LONG", "FLOAT", "DOUBLE" -> expected.put("null");
                                        case "DATE", "TIMESTAMP", "TIMESTAMP_NS" -> {
                                            // null date/timestamp prints empty
                                        }
                                        default -> throw new AssertionError(target);
                                    }
                                }
                            }
                            default -> throw new AssertionError(value);
                        }
                        expected.put('\n');
                    }
                    assertBatch("SELECT (" + value + ")::" + target + " v FROM nt", expected.toString(), null);
                }
            }
            // abs(s) for mod5 = 0..4 gives -32768 (1000), 32767 (2000 for mod5=1,2), 5 (1000), 0 (1000)
            assertBatch("SELECT k, count() c FROM (SELECT abs(s)::LONG k FROM nt) GROUP BY k ORDER BY k",
                    "k\tc\n-32768\t1000\n0\t1000\n5\t1000\n32767\t2000\n", null);
            // -b for mod5=1 (-127) is 127, occurring at x = 1, 6, 11, 16, 21, 26, 31
            final StringSink top7 = new StringSink();
            top7.put("v\tts\n");
            for (int k = 0; k < 7; k++) {
                final long x = 1 + k * 5L;
                top7.put("127\t");
                MicrosTimestampDriver.INSTANCE.append(top7, x);
                top7.put('\n');
            }
            assertBatch("SELECT (-b)::INT v, ts FROM nt ORDER BY v DESC, ts LIMIT 7", top7.toString(), null);
        });
    }

    @Test
    public void testConditionalBranchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE branches (i INT, b BOOLEAN, c CHAR, s SYMBOL)");
            execute("INSERT INTO branches VALUES (1,true,'1','cat'),(2,false,'2','猫'),(3,true,'Ａ',null)");
            final String[][] branchCases = {
                    {"boolean", "true\ttrue\ttrue\ntrue\ttrue\ttrue\ntrue\ttrue\ttrue\n"},
                    {"byte", "1\t1\t2\n3\t2\t2\n4\t3\t4\n"},
                    {"short", "1\t1\t2\n3\t2\t2\n4\t3\t4\n"},
                    {"char", "\u0001\t\u0001\t\u0002\n\u0003\t\u0002\t\u0002\n\u0004\t\u0003\t\u0004\n"},
                    {"int", "1\t1\t2\n3\t2\t2\n4\t3\t4\n"},
                    {"long", "1\t1\t2\n3\t2\t2\n4\t3\t4\n"},
                    {"float4", "1.0\t1.0\t2.0\n3.0\t2.0\t2.0\n4.0\t3.0\t4.0\n"},
                    {"double", "1.0\t1.0\t2.0\n3.0\t2.0\t2.0\n4.0\t3.0\t4.0\n"},
                    {"date", "1970-01-01T00:00:00.001Z\t1970-01-01T00:00:00.001Z\t1970-01-01T00:00:00.002Z\n"
                            + "1970-01-01T00:00:00.003Z\t1970-01-01T00:00:00.002Z\t1970-01-01T00:00:00.002Z\n"
                            + "1970-01-01T00:00:00.004Z\t1970-01-01T00:00:00.003Z\t1970-01-01T00:00:00.004Z\n"},
                    {"timestamp", "1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000002Z\n"
                            + "1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000002Z\t1970-01-01T00:00:00.000002Z\n"
                            + "1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000004Z\n"},
                    {"timestamp_ns", "1970-01-01T00:00:00.000000001Z\t1970-01-01T00:00:00.000000001Z\t1970-01-01T00:00:00.000000002Z\n"
                            + "1970-01-01T00:00:00.000000003Z\t1970-01-01T00:00:00.000000002Z\t1970-01-01T00:00:00.000000002Z\n"
                            + "1970-01-01T00:00:00.000000004Z\t1970-01-01T00:00:00.000000003Z\t1970-01-01T00:00:00.000000004Z\n"}
            };
            for (String[] test : branchCases) {
                final String a = "i::" + test[0];
                final String b = "(i+1)::" + test[0];
                assertBatch("SELECT case when i=1 then " + a + " else " + b + " end,"
                                + "coalesce(" + a + "," + b + "), case s when '猫' then " + a + " else " + b + " end FROM branches",
                        "switch\tcoalesce\tswitch1\n" + test[1], null);
            }
            assertBatch("SELECT case i::long when 13 then 100 when 2 then 200 end, "
                            + "case i::byte when 1000 then 20 when 1 then 10 end, case s when null then 20 when '猫' then 10 end FROM branches",
                    "switch\tswitch1\tswitch2\nnull\t10\tnull\n200\tnull\t10\nnull\tnull\t20\n", null);
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink expectedRnd = new StringSink();
            expectedRnd.put("switch\trnd_int\n");
            for (int row = 0; row < 3; row++) {
                final int key = nextRndIntRange(refRnd, 1, 3, 0);
                final int chosen = (key == 1 || key == 2) ? refRnd.nextInt() : 3;
                expectedRnd.put(chosen).put('\t').put(refRnd.nextInt()).put('\n');
            }
            assertBatchWithSeed("SELECT case rnd_int(1,3,0) when 1 then rnd_int() when 2 then rnd_int() else 3 end, rnd_int() FROM branches",
                    42, 7, expectedRnd.toString());
            final String negative = "SELECT case (i-2) when -1 then 7 else 8 end i, "
                    + "case (i-2)::long when -1 then 7 else 8 end l, case (i-2)::timestamp when -1 then 7 else 8 end t FROM branches";
            assertBatch(negative, "i\tl\tt\n7\t7\t7\n8\t8\t8\n8\t8\t8\n", null);
            assertBatchFails("SELECT case i when -1 then 7 when -1 then 8 end FROM branches", "duplicate branch");
            bindVariableService.setBoolean(0, false);
            final String query = "SELECT i, case when $1 and i=3 then c::int else i end v FROM branches";
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory batch = select(query)) {
                    Assert.assertEquals("i\tv\n1\t1\n2\t2\n3\t3\n", outcome(batch));
                    bindVariableService.setBoolean(0, true);
                    final StringSink actual = new StringSink();
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals("1\t1\n2\t2\nerror: inconvertible value: Ａ [CHAR -> INT]\n", actual);
                    bindVariableService.setBoolean(0, false);
                    Assert.assertEquals("i\tv\n1\t1\n2\t2\n3\t3\n", outcome(batch));
                }
            });
            bindVariableService.setChar(1, 'Ａ');
            final String[][] reopenCases = {
                    {"SELECT case when i=0 then $2::int else i end FROM branches", "switch\n1\n2\n3\n"},
                    {"SELECT coalesce(i, $2::int) FROM branches", "coalesce\n1\n2\n3\n"},
                    {"SELECT case b when true then i when false then 0 else $2::int end FROM branches", "switch\n1\n0\n3\n"}
            };
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String[] test : reopenCases) {
                    try (RecordCursorFactory batch = select(test[0])) {
                        // $2::int is on an untaken branch, so neither open nor execution evaluates the invalid char
                        Assert.assertNull(test[0], failureOf(batch));
                        Assert.assertEquals(test[0], test[1], outcome(batch));
                        bindVariableService.setChar(1, '1');
                        Assert.assertEquals(test[0], test[1], outcome(batch));
                        bindVariableService.setChar(1, 'Ａ');
                    }
                }
            });
        });
    }

    @Test
    public void testConditionalNullKeyWithWideValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table nullable_keys (a int, ts timestamp)");
            execute("insert into nullable_keys values (1, 60000000), (null, 120000000), (3, 180000000)");
            assertBatch("select a is null, case when a is null then 1 else 2 end, case a when null then 1 else 2 end from nullable_keys",
                    "column\tswitch\tswitch1\nfalse\t2\t2\ntrue\t1\t1\nfalse\t2\t2\n", null);
            assertBatch("select case when a is null then null else interval(ts,ts) end from nullable_keys",
                    "switch\n"
                            + "('1970-01-01T00:01:00.000Z', '1970-01-01T00:01:00.000Z')\n"
                            + "\n"
                            + "('1970-01-01T00:03:00.000Z', '1970-01-01T00:03:00.000Z')\n",
                    null);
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
            withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(failure("SELECT poisoned FROM gated WHERE :flag"), "poisoned.d"));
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

            final String allPoisoned = "poisoned\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n";
            final StringSink allPoisonedTs = new StringSink();
            allPoisonedTs.put("poisoned\tts\n");
            for (int x = 1; x <= 10; x++) {
                allPoisonedTs.put(x).put('\t');
                MicrosTimestampDriver.INSTANCE.append(allPoisonedTs, (x - 1) * 1_000_000L);
                allPoisonedTs.put('\n');
            }
            final Rnd refRnd = new Rnd(42, 7);
            final String expectedRndTrue = "k\tr\n1\t" + refRnd.nextInt() + "\n2\t" + refRnd.nextInt() + "\n";
            for (boolean flag : new boolean[]{false, true}) {
                bindVariableService.setBoolean("flag", flag);
                assertBatch("SELECT poisoned FROM gated WHERE :flag", flag ? allPoisoned : "poisoned\n", null);
                assertBatch("SELECT poisoned, ts FROM gated WHERE :flag AND now() > '2000-01-01'",
                        flag ? allPoisonedTs.toString() : "poisoned\tts\n", "ts");
                assertBatch("SELECT * FROM (SELECT k, k * 2 m FROM lp) WHERE :flag", flag ? "k\tm\n1\t2\n2\t4\n" : "k\tm\n", null);
                assertBatchWithSeed("SELECT * FROM (SELECT k, rnd_int() r FROM lp) WHERE :flag", 42, 7, flag ? expectedRndTrue : "k\tr\n");
                assertBatch("SELECT k FROM (SELECT k FROM lp LIMIT 10) WHERE :flag", flag ? "k\n1\n2\n" : "k\n", null);
                assertBatchUnordered("SELECT lp.k, lb.w FROM lp JOIN lb ON lp.k = lb.k WHERE :flag", flag ? "k\tw\n1\t10\n2\t20\n" : "k\tw\n");
                assertBatchUnordered("SELECT lp.k, lb.w FROM lp CROSS JOIN lb WHERE :flag", flag ? "k\tw\n1\t10\n1\t20\n2\t10\n2\t20\n" : "k\tw\n");
            }
            assertBatch("SELECT poisoned FROM gated WHERE (SELECT max(k) FROM lp) > 1", allPoisoned, null);
            assertBatch("SELECT poisoned FROM gated WHERE (SELECT max(k) FROM lp) > 2", "poisoned\n", null);

            // the gate evaluates once per opening, and a reused factory sees each binding
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT poisoned FROM gated WHERE :flag")) {
                    for (boolean flag : new boolean[]{false, true, false}) {
                        bindVariableService.setBoolean("flag", flag);
                        assertFactory(flag ? allPoisoned : "poisoned\n", factory);
                    }
                }
            });

            // the gate's own failure fails the query when it opens, before any row
            final String lateral = "SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t3 WHERE t3.k = t1.k ORDER BY v LIMIT :lim) l ORDER BY t1.k, l.v";
            bindVariableService.setLong("lim", -1);
            assertBatchFails(lateral, "negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
            bindVariableService.setLong("lim", 1);
            assertBatch(lateral, "k\tv\n1\t10\n2\t30\n", null);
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
            final byte[] bs = {0, -128, -1, 1, 127, 5};
            final short[] ss = {0, -32_768, -1, 1, 32_767, 300};
            final int[] is = {Numbers.INT_NULL, -2_147_483_647, -1, 1, 2_147_483_647, 16_777_217};
            final long[] ls = {Numbers.LONG_NULL, -9_223_372_036_854_775_807L, -1L, 1L, 9_223_372_036_854_775_807L, 9_007_199_254_740_993L};
            final float[] fs = {Float.NaN, -Float.MAX_VALUE, -0.0f, Float.MIN_VALUE, Float.MAX_VALUE, 1.5f};
            final double[] dds = {Double.NaN, Double.NEGATIVE_INFINITY, -0.0, 4.9E-324, Double.POSITIVE_INFINITY, 2.5};
            final long[] ds = {Numbers.LONG_NULL, -62_135_596_800_000L, -1L, 1L, 253_402_300_799_999L, 0L};
            final StringSink convExpected = new StringSink();
            convExpected.put("a\tb\tc\te\tg\th\tk\tm\tn\tp\tq\tr\tt\tu\tv\tw\tx\ty\n");
            for (int r = 0; r < bs.length; r++) {
                final byte b = bs[r];
                final short s = ss[r];
                final int i = is[r];
                final long l = ls[r];
                final float f = fs[r];
                final double dd = dds[r];
                final long d = ds[r];
                // a: i::long
                convExpected.put(i == Numbers.INT_NULL ? "null" : Long.toString(i)).put('\t');
                // b: CAST(i AS FLOAT)
                appendFloat(convExpected, i == Numbers.INT_NULL ? Float.NaN : (float) i);
                convExpected.put('\t');
                // c: i::double
                appendDouble(convExpected, i == Numbers.INT_NULL ? Double.NaN : (double) i);
                convExpected.put('\t');
                // e: CAST(l AS FLOAT)
                appendFloat(convExpected, l == Numbers.LONG_NULL ? Float.NaN : (float) l);
                convExpected.put('\t');
                // g: l::double
                appendDouble(convExpected, l == Numbers.LONG_NULL ? Double.NaN : (double) l);
                convExpected.put('\t');
                // h: f::double
                appendDouble(convExpected, (double) f);
                convExpected.put('\t');
                // k: s::char
                if ((char) s != 0) {
                    convExpected.put((char) s);
                }
                convExpected.put('\t');
                // m: CAST(b AS FLOAT)
                appendFloat(convExpected, (float) b);
                convExpected.put('\t');
                // n: s::double
                appendDouble(convExpected, (double) s);
                convExpected.put('\t');
                // p: d::timestamp
                MicrosTimestampDriver.INSTANCE.append(convExpected, MicrosTimestampDriver.INSTANCE.fromDate(d));
                convExpected.put('\t');
                // q: d::double
                appendDouble(convExpected, d == Numbers.LONG_NULL ? Double.NaN : (double) d);
                convExpected.put('\t');
                // r: i + 0L
                convExpected.put(i == Numbers.INT_NULL ? "null" : Long.toString(i)).put('\t');
                // t: i * 1.0
                appendDouble(convExpected, i == Numbers.INT_NULL ? Double.NaN : ((double) i) * 1.0);
                convExpected.put('\t');
                // u: l * 1.0
                appendDouble(convExpected, l == Numbers.LONG_NULL ? Double.NaN : ((double) l) * 1.0);
                convExpected.put('\t');
                // v: f * 1.0
                appendDouble(convExpected, ((double) f) * 1.0);
                convExpected.put('\t');
                // w: s + 0L
                convExpected.put((long) s).put('\t');
                // x: b * 1.0
                appendDouble(convExpected, ((double) b) * 1.0);
                convExpected.put('\t');
                // y: CAST(dd AS FLOAT)
                appendFloat(convExpected, Numbers.isNull(dd) || dd > Float.MAX_VALUE || dd < -Float.MAX_VALUE ? Float.NaN : (float) dd);
                convExpected.put('\n');
            }
            assertBatch("""
                    SELECT i::long a, CAST(i AS FLOAT) b, i::double c, CAST(l AS FLOAT) e, l::double g, f::double h, s::char k, CAST(b AS FLOAT) m, s::double n,
                    d::timestamp p, d::double q, i + 0L r, i * 1.0 t, l * 1.0 u, f * 1.0 v, s + 0L w, b * 1.0 x, CAST(dd AS FLOAT) y FROM conv
                    """, convExpected.toString(), null);
            final StringSink constConvExpected = new StringSink();
            constConvExpected.put("a\tb\tc\te\tg\th\tk\tm\tn\n2147483647\t");
            appendFloat(constConvExpected, (float) -2_147_483_647);
            constConvExpected.put('\t');
            appendDouble(constConvExpected, (double) 16_777_217);
            constConvExpected.put('\t');
            appendDouble(constConvExpected, (double) 9_007_199_254_740_993L);
            constConvExpected.put('\t');
            appendFloat(constConvExpected, (float) 9_007_199_254_740_993L);
            constConvExpected.put('\t');
            appendDouble(constConvExpected, (double) -0.0f);
            constConvExpected.put('\t').put((char) 300).put("\tnull\tnull\n");
            assertBatch("""
                            SELECT 2_147_483_647::long a, CAST(-2_147_483_647 AS FLOAT) b, 16_777_217::double c, 9_007_199_254_740_993L::double e,
                            CAST(9_007_199_254_740_993L AS FLOAT) g, CAST(-0.0 AS FLOAT)::double h, 300::short::char k, null::int::long m, null::int::double n
                            FROM long_sequence(1)
                            """,
                    constConvExpected.toString(),
                    null);
            assertBatch("SELECT i[1] a, i[i] b FROM conv", "a\tb\n0\t0\n0\t0\n0\t0\n0\t0\n0\t0\n0\t0\n", null);
            final String parameters = "SELECT $1::long a, CAST($1 AS FLOAT) b, $1::double c, $1 + 0L e, $1 * 1.0 g FROM long_sequence(1)";
            final StringSink paramExpected = new StringSink();
            for (int value : new int[]{Numbers.INT_NULL, Integer.MIN_VALUE + 1, -1, 0, 1, 16_777_217, Integer.MAX_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setInt(0, value);
                paramExpected.clear();
                paramExpected.put("a\tb\tc\te\tg\n");
                if (value == Numbers.INT_NULL) {
                    paramExpected.put("null\tnull\tnull\tnull\tnull\n");
                } else {
                    paramExpected.put((long) value).put('\t');
                    appendFloat(paramExpected, (float) value);
                    paramExpected.put('\t');
                    appendDouble(paramExpected, (double) value);
                    paramExpected.put('\t').put((long) value).put('\t');
                    appendDouble(paramExpected, ((double) value) * 1.0);
                    paramExpected.put('\n');
                }
                assertBatch(parameters, paramExpected.toString(), null);
            }
            for (long value : new long[]{Numbers.LONG_NULL, Long.MIN_VALUE + 1, -1, 0, 9_007_199_254_740_993L, Long.MAX_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setLong(0, value);
                paramExpected.clear();
                paramExpected.put("a\tb\tc\n");
                if (value == Numbers.LONG_NULL) {
                    paramExpected.put("null\tnull\tnull\n");
                } else {
                    appendFloat(paramExpected, (float) value);
                    paramExpected.put('\t');
                    appendDouble(paramExpected, (double) value);
                    paramExpected.put('\t');
                    appendDouble(paramExpected, ((double) value) * 1.0);
                    paramExpected.put('\n');
                }
                assertBatch("SELECT CAST($1 AS FLOAT) a, $1::double b, $1 * 1.0 c FROM long_sequence(1)", paramExpected.toString(), null);
            }
            for (float value : new float[]{Float.NaN, Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -0.0f, Float.MIN_VALUE, Float.MAX_VALUE, Float.POSITIVE_INFINITY}) {
                bindVariableService.clear();
                bindVariableService.setFloat(0, value);
                paramExpected.clear();
                paramExpected.put("a\tb\n");
                appendDouble(paramExpected, (double) value);
                paramExpected.put('\t');
                appendDouble(paramExpected, ((double) value) * 1.0);
                paramExpected.put('\n');
                assertBatch("SELECT $1::double a, $1 * 1.0 b FROM long_sequence(1)", paramExpected.toString(), null);
            }
        });
    }

    /**
     * The days of today() and its like are those of the statement, so any driver may compare with them.
     */
    @Test
    public void testDaysOfTheStatementFilterInDrivers() throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor("2024-01-03T10:00:00.000000Z"));
        try {
            runParallel(4, (engine, compiler, context) -> {
                context.initNow();
                engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 4_000_000) ts FROM long_sequence(120_000))", context);
                final long base = MicrosTimestampDriver.floor("2024-01-01");
                final long yestLo = MicrosTimestampDriver.floor("2024-01-02");
                final long todayLo = MicrosTimestampDriver.floor("2024-01-03");
                final long tomLo = MicrosTimestampDriver.floor("2024-01-04");
                final long tomHi = MicrosTimestampDriver.floor("2024-01-05") - 1;
                final String[] predicates = {
                        "ts IN today() OR ts IN tomorrow() OR ts IN yesterday()",
                        "ts IN yesterday() OR x % 11 = 3",
                        "NOT ts IN today() AND x % 3 = 0",
                };
                final StringSink expected = new StringSink();
                for (int p = 0; p < predicates.length; p++) {
                    final String query = "SELECT x FROM t WHERE " + predicates[p];
                    final StringSink plan = new StringSink();
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.printSql(compiler, context, "EXPLAIN " + query, plan);
                    assertRunsInDrivers(plan.toString(), 4, "Ordered Gather");
                    expected.clear();
                    expected.put("x\n");
                    for (long x = 1; x <= 120_000; x++) {
                        final long ts = base + (x - 1) * 4_000_000L;
                        final boolean isYesterday = ts >= yestLo && ts < todayLo;
                        final boolean isToday = ts >= todayLo && ts < tomLo;
                        final boolean isTomorrow = ts >= tomLo && ts <= tomHi;
                        final boolean matched = switch (p) {
                            case 0 -> isToday || isTomorrow || isYesterday;
                            case 1 -> isYesterday || x % 11 == 3;
                            default -> !isToday && x % 3 == 0;
                        };
                        if (matched) {
                            expected.put(x).put('\n');
                        }
                    }
                    TestUtils.assertEquals(query, expected.toString(), printRows(compiler, context, query, QueryEngine.BATCH));
                }
            });
        } finally {
            setCurrentMicros(-1);
        }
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] test : cases) {
                        try (RecordCursorFactory f = select(test[0])) {
                            assertFactory(test[1], f);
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
        final StringSink expectedSink = new StringSink();
        expectedSink.put("id\ts\n");
        for (int k = 0; k < 10; k++) {
            for (int id = k == 0 ? 10 : k; id <= 1_000; id += 10) {
                expectedSink.put(id).put("\ts").put(id).put('\n');
            }
        }
        final String expected = expectedSink.toString();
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
                try (CairoEngine other = new CairoEngine(configuration);
                     SqlCompiler compiler = other.getSqlCompiler();
                     SqlExecutionContext context = TestUtils.createSqlExecutionCtx(other)) {
                    other.execute(master, context);
                    other.execute(slave, context);
                    try {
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
                generations.set(0);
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
        // a cursor read row by row reads the rows before the filter's failing row, then fails,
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
                final StringSink expected = new StringSink();
                for (int q = 0; q < queries.length; q++) {
                    expected.clear();
                    expected.put("count_reads\n");
                    for (int i = 1; i <= 10_000; i++) {
                        switch (q) {
                            case 0 -> expected.put(i).put('\n');
                            case 1 -> expected.put(i + 1).put('\n');
                            case 2 -> expected.put((i + 1) * 2 - i).put('\n');
                            case 3 -> {
                                if (i % 2 == 1) {
                                    expected.put(i + 1).put('\n');
                                }
                            }
                            case 4 -> expected.put((i % 13 < 10 ? 2 : 3) + 1).put('\n');
                            default -> expected.put(42).put('\n');
                        }
                    }
                    final int queryIndex = q;
                    withQueryEngine(QueryEngine.BATCH, () -> {
                        try (RecordCursorFactory factory = select(queries[queryIndex])) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                                }
                                Assert.assertEquals(queries[queryIndex], reads[queryIndex], probe.reads.get());
                            }
                        }
                    });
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
            final StringSink expected = new StringSink();
            expected.put("x\ti\td\tstr\tvc\tsym\tu\tl\tdec\twide\tg\tarr\tnv\tb\ty\n");
            final StringSink long256 = new StringSink();
            Numbers.appendLong256(1, 0, 0, 0, long256);
            final String constCols = "\t7\t1.5\tabc\tv\tk\t11111111-1111-1111-1111-111111111111\t"
                    + long256 + "\t12.34\t12.34\tsp052w\t[1.0,2.0]\t\t42\t";
            for (int x = 1; x <= 5_000; x++) {
                expected.put(x).put(constCols).put(x + 1).put('\n');
            }
            assertBatch(sql, expected.toString(), null);
            withQueryEngine(QueryEngine.BATCH, () -> {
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
                }
            });
            final StringSink union1 = new StringSink();
            union1.put("x\ta\tb\n");
            final StringSink union2 = new StringSink();
            union2.put("x\ta\n");
            for (int x = 1; x <= 5_000; x++) {
                union1.put(x).put("\t\tnull\n");
                union1.put(x).put("\ts").put(x).put('\t').put((double) x).put('\n');
                union2.put(x).put("\t\n");
                union2.put(x).put("\tk\n");
            }
            assertBatchUnordered("SELECT x, NULL a, NULL b FROM hyg_constants UNION ALL SELECT x, s, x::DOUBLE FROM hyg_constants", union1.toString());
            assertBatchUnordered("SELECT x, NULL a FROM hyg_constants UNION ALL SELECT x, 'k'::SYMBOL FROM hyg_constants", union2.toString());
        });
    }

    @Test
    public void testExpressionPlumbDeclaredFailuresBecomeCellErrors() throws Exception {
        // row 3 of t fails each value below, which a family the compile declares fallible computes: a projection keeps
        // the failure in the cell of the row, which a consumer raises when it reads the cell, and only then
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
            // {value, a predicate over it, its values at rows 1 and 2, its values at rows 5 and 4, the error of row 3}
            final String[][] values = {
                    // conversions: a CHAR read as a digit, a microsecond timestamp read in nanoseconds, text read as a number
                    {"c + 1", "c + 1 > 0", "8\t8", "8\t8", "inconvertible value: x [CHAR -> INT]"},
                    {"c::INT", "c::INT > 0", "7\t7", "7\t7", "inconvertible value: x [CHAR -> INT]"},
                    {"tm::TIMESTAMP_NS", "tm::TIMESTAMP_NS > 0", "2000-01-01T00:00:00.000000000Z\t2000-01-01T00:00:00.000000000Z",
                            "2000-01-01T00:00:00.000000000Z\t2000-01-01T00:00:00.000000000Z",
                            "inconvertible value: 32503680000000000 [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"s + 1", "s + 1 > 0", "8\t8", "8\t8", "inconvertible value: `x` [VARCHAR -> INT]"},
                    // operations: a decimal cast, decimal arithmetic, a decimal rescaled to its operand's scale, an array product
                    {"i::DECIMAL(2, 0)", "i::DECIMAL(2, 0) > 0m", "1\t2", "5\t4", "inconvertible value: 100 [INT -> DECIMAL(2,0)]"},
                    {"d + d", "d + d > 0m", "2\t2", "2\t2", "'+' operation failed: Overflow in addition: result exceeds maximum precision"},
                    // a rounding that lets the exception of the decimal through, which is a flyweight
                    {"round(d, CASE WHEN i = 100 THEN -76 ELSE 0 END)", "round(d, CASE WHEN i = 100 THEN -76 ELSE 0 END) > 0m", "1\t1", "1\t1",
                            "Overflow in division: resulting scale would exceed maximum (76)"},
                    {"greatest(d, 0.5m)", "greatest(d, 0.5m) > 0m", "1.0\t1.0", "1.0\t1.0",
                            "inconvertible value: 9999999999999999999999999999999999999999999999999999999999999999999999999999 [DECIMAL(76,0) -> DECIMAL(76,1)]"},
                    {"dot_product(a, b)", "dot_product(a, b) > 0", "11.0\t11.0", "11.0\t11.0", "arrays have different shapes [leftShape=[1], rightShape=[2]]"},
            };
            for (String[] value : values) {
                final String[] ascRows = value[2].split("\t");
                final String[] descRows = value[3].split("\t");
                final String projection = "SELECT k, " + value[0] + " v FROM " + groups;
                // a sort that emits other rows reads no failed cell, and one that emits the row raises its error after the rows before it
                assertBatch(projection + " ORDER BY k LIMIT 2", "k\tv\n1\t" + ascRows[0] + "\n2\t" + ascRows[1] + "\n", null);
                assertBatch(projection + " ORDER BY k DESC LIMIT 2", "k\tv\n5\t" + descRows[0] + "\n4\t" + descRows[1] + "\n", null);
                assertBatchRowsBeforeError(projection + " ORDER BY k", "1\t" + ascRows[0] + "\n2\t" + ascRows[1] + "\n", value[4]);
                // a filter raises the error of a row it reads to decide
                assertBatchFails("SELECT k FROM t WHERE " + value[1], value[4]);
                // a sort by the value reads it for every row
                assertBatchFails("SELECT k FROM t ORDER BY " + value[0], value[4]);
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
        // a projection, a filter, an argument of a routed call and of an aggregate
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
                for (String sql : new String[]{
                        "SELECT x, route_unknown(x) d FROM long_sequence(3)",
                        "SELECT x FROM long_sequence(3) WHERE route_unknown(x) > 10",
                        "SELECT x, abs(route_unknown(x) - 25) d FROM long_sequence(3)",
                        "SELECT sum(route_unknown(x)) s FROM long_sequence(3)"
                }) {
                    assertExpressionRouteContractBroken(sql, "function declares no batch route: route_unknown(L)");
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("route_unknown");
            }
            // the engine still runs queries cleanly after removing the bad factory
            assertBatch("SELECT x, x * 10 d FROM long_sequence(3)", "x\td\n1\t10\n2\t20\n3\t30\n", null);
        });
    }

    @Test
    public void testExpressionRouteExplainPrintsNullConstantsAsLegacy() throws Exception {
        // a NULL constant of text, INT and CHAR prints distinctly in the batch plan, apart from an empty string
        assertMemoryLeak(() -> {
            execute("CREATE TABLE route_explain AS (SELECT x::INT i FROM long_sequence(2))");
            final String sql = "SELECT NULL::STRING t, NULL::VARCHAR v, NULL::SYMBOL k, NULL::INT n, NULL::CHAR c, '' e, 'x'::VARCHAR x,"
                    + " format_type(i, i) f, i FROM route_explain";
            withQueryEngine(QueryEngine.BATCH, () -> {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "columns: [null AS t, null AS v, null::symbol AS k, null AS n, '\\u0000' AS c, '' AS e, 'x' AS x, null AS f, i]");
            });
            assertBatch(sql, "t\tv\tk\tn\tc\te\tx\tf\ti\n\t\t\tnull\t\t\tx\t\t1\n\t\t\tnull\t\t\tx\t\t2\n", null);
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
                assertBatch(sql, expected, null);
            }
            final CharSequence version = Constants.PG_CATALOG_VERSION_CONSTANT.getStrA(null);
            final StringSink expectedVersions = new StringSink();
            expectedVersions.put("i\tv\ts\td\n");
            for (int x = 1; x <= 7; x++) {
                expectedVersions.put(x % 3 == 0 ? "null" : Integer.toString(x))
                        .put('\t').put(version).put("\tpublic\tqdb\n");
            }
            assertBatch("SELECT i, version() v, current_schema() s, current_database() d FROM route_folded WHERE pg_catalog.pg_table_is_visible(i) AND NOT pg_is_in_recovery()",
                    expectedVersions.toString(), null);
            assertBatch("SELECT pg_catalog.pg_get_userbyid(i) u, count() c, max(pg_catalog.age(l)) a FROM route_folded GROUP BY u",
                    "u\tc\ta\npublic\t7\t0\n", null);
            // non-null i values are 1, 2, 4, 5, 7 -> sum = 19
            assertBatch("SELECT format_type(i, i) t, sum(i) s FROM route_folded WHERE format_type(i, i) IS NULL GROUP BY t",
                    "t\ts\n\t19\n", null);
            final String versionNum = Constants.PG_COMPATIBLE_VERSION_NUM;
            assertBatch("SELECT i, pi() * i r, typeOf(s) k, current_setting('server_version_num') n FROM route_folded ORDER BY i DESC LIMIT -3",
                    "i\tr\tk\tn\n"
                            + "1\t" + Math.PI + "\tSTRING\t" + versionNum + "\n"
                            + "null\tnull\tSTRING\t" + versionNum + "\n"
                            + "null\tnull\tSTRING\t" + versionNum + "\n",
                    null);
            // the plan holds the constants, no call
            withQueryEngine(QueryEngine.BATCH, () -> {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN SELECT format_type(i, i) t, pg_catalog.pg_get_userbyid(i) u, pg_catalog.age(l) a FROM route_folded", plan);
                TestUtils.assertContains(plan, "columns: [null AS t, 'public' AS u, 0 AS a]");
                for (String call : new String[]{"format_type(", "pg_get_userbyid(", "age("}) {
                    Assert.assertFalse(plan.toString(), Chars.contains(plan, call));
                }
            });
            bindVariableService.clear();
        });
    }

    @Test
    public void testExpressionRoutePlanReturnsItsRowsOnAnyLaterDispatcher() throws Exception {
        // a plan prepared on four workers returns the expected rows when it executes after its workers left: on no dispatcher,
        // on one driver, and on the dispatcher of a later pool of two or four workers, a scalar filter and a plain one,
        // an execution alone and two at once, the second of which the plan builds while the first is open
        assertMemoryLeak(() -> {
            execute("CREATE TABLE route_later AS (SELECT x id, (x * 7_919) % 20_011 v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE route_later_u AS (SELECT (x * 10)::INT w FROM long_sequence(149))");
            final StringSink expectedSink = new StringSink();
            expectedSink.put("id\n");
            for (long x = 1; x <= 20_000; x++) {
                if ((x * 7_919L) % 20_011L > 1_490L) {
                    expectedSink.put(x).put('\n');
                }
            }
            final String expected = sortedRows(expectedSink);
            for (String sql : new String[]{
                    "SELECT id FROM route_later WHERE v > (SELECT max(w) FROM route_later_u)",
                    "SELECT id FROM route_later WHERE v > 1_490"
            }) {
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
            final StringSink expected = new StringSink();
            expected.put("a_int\tn\ta_symbol\ta_varchar\ta_string\ta_long256\tts\n");
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT a_int, a_symbol, a_varchar, a_string, a_long256, ts FROM all_types");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final int aInt = rec.getInt(0);
                        if (aInt == Numbers.INT_NULL || aInt <= 0) {
                            continue;
                        }
                        final CharSequence sym = rec.getSymA(1);
                        final Utf8Sequence vc = rec.getVarcharA(2);
                        final CharSequence str = rec.getStrA(3);
                        final int len = Utf8s.length(vc);
                        if (len > aInt % 40 && !Chars.equalsNullable(str, sym)) {
                            expected.put(aInt).put('\t').put(len).put('\t');
                            if (sym != null) {
                                expected.put(sym);
                            }
                            expected.put('\t');
                            if (vc != null) {
                                expected.put(vc);
                            }
                            expected.put('\t');
                            if (str != null) {
                                expected.put(str);
                            }
                            expected.put('\t');
                            rec.getLong256(4, expected);
                            expected.put('\t');
                            MicrosTimestampDriver.INSTANCE.append(expected, rec.getTimestamp(5));
                            expected.put('\n');
                        }
                    }
                }
            });
            assertBatch("""
                    SELECT * FROM (
                        SELECT a_int, length(a_varchar) n, a_symbol, a_varchar, a_string, a_long256, ts FROM all_types WHERE a_int > 0
                    ) WHERE n > a_int % 40 AND a_varchar = a_varchar AND a_string = a_string AND a_long256 = a_long256 AND a_string <> a_symbol
                    """, expected.toString(), "ts");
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
            final StringSink mod37Asc = new StringSink();
            mod37Asc.put("v\n");
            for (int k = 16_384 / 37 - 10; k <= 16_384 / 37 - 3; k++) {
                mod37Asc.put(k * 37L).put('\n');
            }
            final StringSink mod37Desc = new StringSink();
            mod37Desc.put("v\n");
            for (int k = 11; k >= 4; k--) {
                mod37Desc.put(k * 37L).put('\n');
            }
            final StringSink joinSmall = new StringSink();
            joinSmall.put("v\tk\n");
            for (int i = 0; i < 8; i++) {
                joinSmall.put("16384\t4\n");
            }
            // total matching rows of m (v % 5 == 4, 1..16384): v = 4 + 5 * idx, idx = 0..3276, each repeated 29 times
            final int totalJoinRows = (16_384 / 5 + 1) * 29;
            final StringSink joinWide = new StringSink();
            joinWide.put("v\tk\n");
            for (int pos = totalJoinRows - 400; pos < totalJoinRows - 6; pos++) {
                final long v = 4L + 5L * (pos / 29);
                joinWide.put(v).put("\t4\n");
            }
            final String[][] cases = {
                    {"select v from m where v % 37 = 0 limit -11,-3", mod37Asc.toString()},
                    {"select v from m where v % 37 = 0 order by ts desc limit -11,-3", mod37Desc.toString()},
                    // the 29 rows of d that a row of m matches have no order
                    {"select m.v,d.k from m join d on m.k=d.k limit -11,-3", joinSmall.toString()},
                    {"select m.v,d.k from m join d on m.k=d.k limit -400,-6", joinWide.toString()}
            };
            for (String[] test : cases) {
                final String sql = test[0];
                final String expected = test[1];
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
            final String[] values = {"3", "-3", "0", null};
            // QuestDB decimal equality treats NULL = x as false, so NULL <> -0.2143 is true
            final boolean[][] expectedMatches = {
                    {true, true, true, false},
                    {true, false, false, false},
                    {true, true, true, false},
                    {true, false, true, false},
                    {true, true, true, true}
            };
            for (int s = 0; s < shapes.length; s++) {
                for (int v = 0; v < values.length; v++) {
                    bindVariableService.clear();
                    bindVariableService.setStr("b0", values[v]);
                    assertBatch(shapes[s], expectedMatches[s][v] ? "c2\n1\n2\n3\n" : "c2\n", null);
                }
            }
            // the cast reports the position of the value it cannot convert
            bindVariableService.clear();
            bindVariableService.setStr("b0", "324833");
            for (String sql : new String[]{shapes[0], shapes[1], shapes[0].replace(":b0::LONG", "324833L")}) {
                final int value = sql.contains(":b0") ? sql.indexOf("::LONG") : sql.indexOf("324833L");
                assertBatchCastFails(sql, "[" + value + "] inconvertible value: 324833 [LONG -> DECIMAL(9,6)]");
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
            // LONG series
            assertLongSeries("generate_series(-5, 5)", -5, 5, 1);
            assertLongSeries("generate_series(5, -5)", 5, -5, 1);
            assertLongSeries("generate_series(-5, 5, 3)", -5, 5, 3);
            assertLongSeries("generate_series(-5, 5, -3)", -5, 5, -3);
            assertLongSeries("generate_series(7, 7, -1)", 7, 7, -1);
            assertLongSeries("generate_series(1, 2_048)", 1, 2_048, 1);
            assertLongSeries("generate_series(4_097, 1, -1)", 4_097, 1, -1);
            assertLongSeries("generate_series(9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1L)", 9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1L);
            assertLongSeries("generate_series(9_223_372_036_854_775_805L, 9_223_372_036_854_775_801L, -3L)", 9_223_372_036_854_775_805L, 9_223_372_036_854_775_801L, -3L);
            assertLongSeries("generate_series((-9_223_372_036_854_775_807L), 9_223_372_036_854_775_807L, 9_223_372_036_854_775_807L)",
                    -9_223_372_036_854_775_807L, 9_223_372_036_854_775_807L, 9_223_372_036_854_775_807L);
            assertLongSeries("generate_series((-9_000_000_000_000_000_000L), 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L)",
                    -9_000_000_000_000_000_000L, 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L);
            // DOUBLE series
            assertDoubleSeries("generate_series(-5.0, 5.0)", -5.0, 5.0, 1.0);
            assertDoubleSeries("generate_series(5.0, -5.0)", 5.0, -5.0, 1.0);
            assertDoubleSeries("generate_series(-5.2, 5.8, 1.3)", -5.2, 5.8, 1.3);
            assertDoubleSeries("generate_series(-5.2, 5.8, -1.3)", -5.2, 5.8, -1.3);
            assertDoubleSeries("generate_series(5.8, -5.2, -1.3)", 5.8, -5.2, -1.3);
            assertDoubleSeries("generate_series(0.0, 1.0, 0.1)", 0.0, 1.0, 0.1);
            assertDoubleSeries("generate_series(0.0, 0.0, 1.0)", 0.0, 0.0, 1.0);
            assertDoubleSeries("generate_series(0.0, 3000.0, 0.5)", 0.0, 3000.0, 0.5);
            assertDoubleSeries("generate_series(-1e308, 1e308, 1e307)", -1e308, 1e308, 1e307);
            // TIMESTAMP / TIMESTAMP_NS numeric step series
            assertTimestampLongSeries("generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, 3_600_000_000)",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-02"), 3_600_000_000L);
            assertTimestampLongSeries("generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, -3_600_000_000)",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-02"), -3_600_000_000L);
            assertTimestampLongSeries("generate_series('2024-01-01'::timestamp_ns, '2024-01-01T00:00:01'::timestamp_ns, 1_000_000)",
                    NanosTimestampDriver.INSTANCE, NanosTimestampDriver.floor("2024-01-01"), NanosTimestampDriver.floor("2024-01-01T00:00:01"), 1_000_000L);
            assertTimestampLongSeries("generate_series('1969-12-31'::timestamp, '1970-01-01'::timestamp, 999_999_999)",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("1969-12-31"), MicrosTimestampDriver.floor("1970-01-01"), 999_999_999L);
            assertTimestampLongSeries("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, 1L)",
                    MicrosTimestampDriver.INSTANCE, 9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1L);
            assertTimestampLongSeries("generate_series((-9_000_000_000_000_000_000)::timestamp, 8_000_000_000_000_000_000::timestamp, 3_000_000_000_000_000_000L)",
                    MicrosTimestampDriver.INSTANCE, -9_000_000_000_000_000_000L, 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L);
            // TIMESTAMP / TIMESTAMP_NS period step series
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-03-01', '1d')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-03-01"), 1, 'd');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-03-01', '-1d')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-03-01"), -1, 'd');
            assertTimestampPeriodSeries("generate_series('2024-03-01', '2024-01-01', '1w')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-03-01"), MicrosTimestampDriver.floor("2024-01-01"), 1, 'w');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-01-01T00:00:01', '1T')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-01T00:00:01"), 1, 'T');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-01-01T00:00:00.003', '1U')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-01T00:00:00.003"), 1, 'U');
            assertTimestampPeriodSeries("generate_series('2024-01-01'::timestamp_ns, '2024-01-01T00:00:00.000003'::timestamp_ns, '1n')",
                    NanosTimestampDriver.INSTANCE, NanosTimestampDriver.floor("2024-01-01"), NanosTimestampDriver.floor("2024-01-01T00:00:00.000003"), 1, 'n');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-01-02', '3h')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-02"), 3, 'h');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-01-02', '-90m')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-02"), -90, 'm');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2024-01-01T00:10', '7s')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2024-01-01T00:10"), 7, 's');
            assertTimestampPeriodSeries("generate_series('2024-01-31', '2025-01-31', '1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-31"), MicrosTimestampDriver.floor("2025-01-31"), 1, 'M');
            assertTimestampPeriodSeries("generate_series('2024-01-31', '2025-01-31', '-1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-31"), MicrosTimestampDriver.floor("2025-01-31"), -1, 'M');
            assertTimestampPeriodSeries("generate_series('2024-03-31', '2024-06-30', '1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-03-31"), MicrosTimestampDriver.floor("2024-06-30"), 1, 'M');
            assertTimestampPeriodSeries("generate_series('2025-01-31', '2024-01-31', '-1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2025-01-31"), MicrosTimestampDriver.floor("2024-01-31"), -1, 'M');
            assertTimestampPeriodSeries("generate_series('2025-01-31', '2024-01-31', '1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2025-01-31"), MicrosTimestampDriver.floor("2024-01-31"), 1, 'M');
            assertTimestampPeriodSeries("generate_series('2024-01-31', '2024-01-31', '1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-31"), MicrosTimestampDriver.floor("2024-01-31"), 1, 'M');
            assertTimestampPeriodSeries("generate_series('1904-02-29', '2100-02-28', '4y')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("1904-02-29"), MicrosTimestampDriver.floor("2100-02-28"), 4, 'y');
            assertTimestampPeriodSeries("generate_series('2024-02-29', '1824-02-29', '-y')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-02-29"), MicrosTimestampDriver.floor("1824-02-29"), -1, 'y');
            assertTimestampPeriodSeries("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1U')",
                    MicrosTimestampDriver.INSTANCE, 9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1, 'U');
            assertTimestampPeriodSeries("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1M')",
                    MicrosTimestampDriver.INSTANCE, 9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1, 'M');
            assertTimestampPeriodSeries("generate_series((-9_000_000_000_000_000_000)::timestamp_ns, 8_000_000_000_000_000_000::timestamp_ns, '50_000_000m')",
                    NanosTimestampDriver.INSTANCE, -9_000_000_000_000_000_000L, 8_000_000_000_000_000_000L, 50_000_000, 'm');
            assertTimestampPeriodSeries("generate_series('2024-01-01', '2224-01-01', '1M')",
                    MicrosTimestampDriver.INSTANCE, MicrosTimestampDriver.floor("2024-01-01"), MicrosTimestampDriver.floor("2224-01-01"), 1, 'M');
            assertTimestampPeriodSeries("generate_series((-9_223_372_036_854_775_806)::timestamp, (-9_223_372_036_854_775_807)::timestamp, '-1M')",
                    MicrosTimestampDriver.INSTANCE, -9_223_372_036_854_775_806L, -9_223_372_036_854_775_807L, -1, 'M');

            final long[] mod7Counts = new long[7];
            final long[] mod7Sums = new long[7];
            for (long x = 1; x <= 10_000; x++) {
                final int k = (int) (x % 7);
                mod7Counts[k]++;
                mod7Sums[k] += x;
            }
            final StringSink expectedMod7 = new StringSink();
            expectedMod7.put("k\tc\ts\n");
            for (int k = 0; k < 7; k++) {
                expectedMod7.put(k).put('\t').put(mod7Counts[k]).put('\t').put(mod7Sums[k]).put('\n');
            }
            assertBatch("SELECT generate_series % 7 k, count() c, sum(generate_series) s FROM generate_series(1, 10_000) GROUP BY k ORDER BY k",
                    expectedMod7.toString(), null);
            final StringSink expectedMod3 = new StringSink();
            expectedMod3.put("generate_series\n");
            for (long x = 3; x <= 5_000; x += 3) {
                expectedMod3.put(x).put('\n');
            }
            assertBatch("SELECT generate_series FROM generate_series(1, 5_000) WHERE generate_series % 3 = 0", expectedMod3.toString(), null);
            assertBatch("SELECT generate_series FROM generate_series(1, 100) ORDER BY generate_series DESC LIMIT 3", "generate_series\n100\n99\n98\n", null);
            assertBatch("SELECT generate_series FROM generate_series(1, 100) LIMIT -3", "generate_series\n98\n99\n100\n", null);
            // series of more rows than a long counts
            assertBatch("SELECT * FROM generate_series(0, 9_223_372_036_854_775_807L) LIMIT 3", "generate_series\n0\n1\n2\n", null);
            assertBatch("SELECT * FROM generate_series((-9_223_372_036_854_775_807L), 9_223_372_036_854_775_807L) LIMIT 3",
                    "generate_series\n-9223372036854775807\n-9223372036854775806\n-9223372036854775805\n", null);
            // a NULL end reached through a bind variable gives no rows, an infinite one stops at NaN
            bindVariableService.clear();
            bindVariableService.setDouble(0, Double.NaN);
            assertBatch("SELECT * FROM generate_series($1, 5.0)", "generate_series\n", null);
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            assertBatch("SELECT * FROM generate_series(0.0, $1, 1e308)", "generate_series\n0.0\n1.0E308\n", null);
            assertBatch("WITH s AS (SELECT * FROM generate_series(1.0, 5.0)) SELECT generate_series * 2 d FROM s", "d\n2.0\n4.0\n6.0\n8.0\n10.0\n", null);
            assertBatch("SELECT * FROM generate_series(1, 3) UNION ALL SELECT * FROM generate_series(10, 12)", "generate_series\n1\n2\n3\n10\n11\n12\n", null);
            final StringSink expectedJoin = new StringSink();
            expectedJoin.put("a\tb\n");
            for (int v = 2_000; v <= 3_000; v++) {
                expectedJoin.put(v).put('\t').put(v).put('\n');
            }
            assertBatchUnordered("""
                    SELECT a.generate_series a, b.generate_series b
                    FROM generate_series(1, 3_000) a JOIN generate_series(2_000, 5_000) b ON a.generate_series = b.generate_series
                    """, expectedJoin.toString());
            assertBatch("SELECT generate_series ts, count() c FROM generate_series('2024-01-01', '2024-01-03', '1h') SAMPLE BY 1d",
                    """
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t24
                            2024-01-02T00:00:00.000000Z\t24
                            2024-01-03T00:00:00.000000Z\t1
                            """,
                    "ts");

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
                assertBatchFails("SELECT * FROM " + failure[0], failure[1]);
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
            final StringSink proj = new StringSink();
            proj.put("column");
            for (int col = 1; col < 24; col++) {
                proj.put("\tcolumn").put(col);
            }
            proj.put('\n');
            final StringSink f1 = new StringSink();
            f1.put("x\n");
            final StringSink f2 = new StringSink();
            f2.put("x\n");
            final StringSink f3 = new StringSink();
            f3.put("x\n");
            final StringSink f4 = new StringSink();
            f4.put("x\n");
            final long d2 = 2_500L * 86_400_000L;
            final long ts2 = 2_600L * 1_000_000L;
            final int ip2 = (10 << 24) | (100 << 8) | 1;
            for (int x = 1; x <= 5_000; x++) {
                final byte b = (byte) (x % 5);
                final byte b2 = (byte) (x % 3);
                final short s = (short) (x % 7 - 3);
                final short s2 = (short) (x % 5 - 2);
                final char c = x % 13 == 0 ? 0 : (char) (97 + x % 4);
                final char c2 = (char) (97 + x % 3);
                final boolean bo = x % 3 == 0;
                final boolean bo2 = x % 4 == 0;
                final long d = x % 17 == 0 ? Numbers.LONG_NULL : x * 86_400_000L;
                final long ts = x % 19 == 0 ? Numbers.LONG_NULL : x * 1_000_000L;
                final int ip = x % 23 == 0 ? Numbers.IPv4_NULL : (10 << 24) | ((x % 200) << 8) | 1;
                final boolean cLt = c != 0 && c < c2;
                final boolean cGe = c != 0 && c >= c2;
                final boolean cGt = c != 0 && c > c2;
                final boolean dLt = Numbers.lessThan(d, d2, false);
                final boolean dGe = Numbers.lessThan(d, d2, true);
                final boolean dLe = Numbers.lessThan(d2, d, true);
                final boolean tsLt = Numbers.lessThan(ts, ts2, false);
                final boolean tsGt = Numbers.lessThan(ts2, ts, false);
                final boolean ipLt = Numbers.lessThanIPv4(ip, ip2, false);
                final boolean ipGe = Numbers.lessThanIPv4(ip, ip2, true);
                final boolean ipGt = Numbers.lessThanIPv4(ip2, ip, false);
                proj.put(b == b2).put('\t').put(b != b2).put('\t').put(s == s2).put('\t').put(s != s2).put('\t')
                        .put(c == c2).put('\t').put(cLt).put('\t').put(cGe).put('\t').put(cGt).put('\t')
                        .put(bo == bo2).put('\t').put(bo != bo2).put('\t')
                        .put(d == d2).put('\t').put(dLt).put('\t').put(dGe).put('\t').put(dLe).put('\t')
                        .put(ts == ts2).put('\t').put(tsLt).put('\t').put(tsGt).put('\t')
                        .put(ip == ip2).put('\t').put(ipLt).put('\t').put(ipGe).put('\t').put(ipGt).put('\t')
                        .put(bo && bo2).put('\t').put(bo || bo2).put('\t').put(!bo).put('\n');
                if (bo && tsLt) {
                    f1.put(x).put('\n');
                }
                if ((cLt && dGe) || !(ipLt && bo)) {
                    f2.put(x).put('\n');
                }
                if (!bo || (b == b2 && s != s2)) {
                    f3.put(x).put('\n');
                }
                if (bo && (cGe || ipGt) && !bo2) {
                    f4.put(x).put('\n');
                }
            }
            assertBatch("""
                    SELECT b = b2, b != b2, s = s2, s <> s2, c = c2, c < c2, c >= c2, c > c2, bo = bo2, bo != bo2, d = d2, d < d2, d >= d2,
                    d <= d2, ts = ts2, ts < ts2, ts > ts2, ip = ip2, ip < ip2, ip >= ip2, ip > ip2, bo AND bo2, bo OR bo2, NOT bo FROM cmp
                    """, proj.toString(), null);
            assertBatch("SELECT x FROM cmp WHERE bo AND ts < ts2", f1.toString(), null);
            assertBatch("SELECT x FROM cmp WHERE (c < c2 AND d >= d2) OR NOT (ip < ip2 AND bo)", f2.toString(), null);
            assertBatch("SELECT x FROM cmp WHERE NOT bo OR b = b2 AND s <> s2", f3.toString(), null);
            assertBatch("SELECT x FROM cmp WHERE bo AND (c >= c2 OR ip > ip2) AND NOT bo2", f4.toString(), null);
        });
    }

    @Test
    public void testGuardedMathKernelOperands() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (i int, l long, d double, s string)");
            execute("insert into t values (null,0,null,'bad'),(11,4,1.25,'3')");
            assertBatch("select i % cast(s as int), cast(s as long) % l, round(d,cast(s as int)), "
                            + "round_down(d,cast(s as int)), round_half_even(d,cast(s as int)), round_up(d,cast(s as int)) from t",
                    """
                            column\tcolumn1\tround\tround_down\tround_half_even\tround_up
                            null\tnull\tnull\tnull\tnull\tnull
                            2\t3\t1.25\t1.25\t1.25\t1.2510000000000001
                            """,
                    null);
            final Rnd refRnd = new Rnd(42, 7);
            // row 1: i is null, l is 0, d is null so all three guarded right/left random operands are skipped
            final int row1Rnd = refRnd.nextInt();
            // row 2: i = 11, l = 4, d = 1.25
            final int divI = refRnd.nextInt();
            final String c0 = divI == 0 || divI == Numbers.INT_NULL ? "null" : Integer.toString(11 % divI);
            final long numL = refRnd.nextLong();
            final String c1 = numL == Numbers.LONG_NULL ? "null" : Long.toString(numL % 4L);
            final int scale = nextRndIntRange(refRnd, 0, 3, 0);
            final double rounded = Numbers.roundHalfUp(1.25, scale);
            final int row2Rnd = refRnd.nextInt();
            assertBatchWithSeed("select i % rnd_int(), rnd_long() % l, round(d,rnd_int(0,3,0)), rnd_int() from t", 42, 7,
                    "column\tcolumn1\tround\trnd_int\n"
                            + "null\tnull\tnull\t" + row1Rnd + "\n"
                            + c0 + "\t" + c1 + "\t" + rounded + "\t" + row2Rnd + "\n");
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
            final StringSink exp0 = new StringSink();
            exp0.put("id\tv\tc\n");
            final int[][] groupCounts = new int[500][300];
            for (int id = 1; id <= 40_000; id++) {
                final int k = id % 500;
                final int j = id % 300;
                groupCounts[k][j]++;
                if (k != 0) {
                    exp0.put(id).put('\t').put(k * 10L).put('\t').put(j == 0 ? "null" : Long.toString(j * 100L)).put('\n');
                }
            }
            final StringSink exp1 = new StringSink();
            exp1.put("id\tv\tc\n");
            for (int uk = 1; uk <= 600; uk++) {
                final long uv = uk * 10L;
                if (uk < 500) {
                    for (int id = uk; id <= 40_000; id += 500) {
                        final int j = id % 300;
                        if (j != 0) {
                            exp1.put(id).put('\t').put(uv).put('\t').put(j * 100L).put('\n');
                        }
                    }
                } else {
                    exp1.put("null\t").put(uv).put("\tnull\n");
                }
            }
            final StringSink exp2 = new StringSink();
            exp2.put("k\tj\tn\tv\tc\n");
            for (int rk = 10; rk <= 490; rk += 10) {
                final long rv = rk / 10;
                for (int wj = 1; wj <= 299; wj++) {
                    if (groupCounts[rk][wj] > 0) {
                        exp2.put(rk).put('\t').put(wj).put('\t').put(groupCounts[rk][wj]).put('\t').put(rv).put('\t').put(wj * 100L).put('\n');
                    }
                }
            }
            try {
                final Object[][] cases = {
                        // the builds of u and w, which their scans' drivers collect, probed in the drivers of t's scan
                        {"SELECT t.id, u.v, w.c FROM t JOIN " + u + " ON t.k = u.k LEFT JOIN " + w + " ON t.j = w.j", 600, sortedRows(exp0), true},
                        // the rows of u nothing matched, 500 to 600, which readers of their own read from the build
                        {"SELECT t.id, u.v, w.c FROM t JOIN " + w + " ON t.j = w.j RIGHT JOIN " + u + " ON t.k = u.k ORDER BY u.k, t.id", 600, exp1.toString(), false},
                        // the step over the serial groups of t owns them, and the probes of the drivers after it read its
                        // build of r, the smaller input
                        {"SELECT g.k, g.j, g.n, r.v, w.c FROM (SELECT k, j, count() n FROM t GROUP BY k, j) g JOIN (SELECT * FROM r WHERE see_first(v) > 0) r"
                                + " ON g.k = r.k JOIN " + w + " ON g.j = w.j ORDER BY g.k, g.j", 50, exp2.toString(), false}
                };
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final String expected = (String) c[2];
                    final boolean isUnordered = (boolean) c[3];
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
                            TestUtils.assertEquals(sql, expected, isUnordered ? sortedRows(rows) : rows.toString());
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
            // Reference outputs derived directly from hashSplitTables definitions
            final StringSink exp0 = new StringSink();
            exp0.put("id\tv\tc\n");
            for (int id = 6; id <= 2_000; id++) {
                final int k = id % 6;
                for (int ux = 1; ux <= 10; ux++) {
                    if (ux % 5 != k) {
                        continue;
                    }
                    for (int wx = 1; wx <= 700; wx++) {
                        if ((wx / 2) * 7 - 300 == id) {
                            exp0.put(id).put('\t').put(ux * 10).put('\t').put(wx * 100L).put('\n');
                        }
                    }
                }
            }
            final StringSink exp1 = new StringSink();
            exp1.put("id\tc\tv\n");
            for (int ux = 1; ux <= 10; ux++) {
                final int uv = ux * 10;
                boolean hasMatch = false;
                for (int wx = 1; wx <= 700; wx++) {
                    if ((wx / 2) * 7 - 300 == uv) {
                        exp1.put(uv).put('\t').put(wx * 100L).put('\t').put(uv).put('\n');
                        hasMatch = true;
                    }
                }
                if (!hasMatch) {
                    exp1.put("null\tnull\t").put(uv).put('\n');
                }
            }
            // SPLICE JOIN of (t WHERE id > 5) [id = 6..2000, ts = (id - 1) * 60s] and (s WHERE v > 2) [v = 3..300, ts = (v - 1) * 90s],
            // then inner JOIN w ON t.id = w.lo JOIN u ON t.k = u.k
            final StringSink exp2 = new StringSink();
            exp2.put("id\tv\tc\tv1\n");
            int tid = 6;
            int sv = 3;
            int prevTid = -1;
            int prevSv = -1;
            while (tid <= 2_000 || sv <= 300) {
                final long tTs = tid <= 2_000 ? (tid - 1L) * 60_000_000L : Long.MAX_VALUE;
                final long sTs = sv <= 300 ? (sv - 1L) * 90_000_000L : Long.MAX_VALUE;
                if (tTs < sTs) {
                    prevTid = tid++;
                } else if (sTs < tTs) {
                    prevSv = sv++;
                } else {
                    prevTid = tid++;
                    prevSv = sv++;
                }
                if (prevTid > 0) {
                    final int k = prevTid % 6;
                    for (int wx = 1; wx <= 700; wx++) {
                        if ((wx / 2) * 7 - 300 != prevTid) {
                            continue;
                        }
                        for (int ux = 1; ux <= 10; ux++) {
                            if (ux % 5 == k) {
                                exp2.put(prevTid).put('\t')
                                        .put(prevSv > 0 ? Integer.toString(prevSv) : "null").put('\t')
                                        .put(wx * 100L).put('\t')
                                        .put(ux * 10).put('\n');
                            }
                        }
                    }
                }
            }
            final String exp3 = "ax\tbx\tcx\n1\t3\t1\n2\t1\t2\n2\t3\t2\n";
            assertOpenFailuresReleaseSharedObjects(engine, compiler, context,
                    new String[][]{
                            {"SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.id = w.lo WHERE t.id > 5", sortedRows(exp0), "unordered"},
                            // of the rows of u, only the one of v 50 matches, the two rows of w of lo 50
                            {"SELECT t.id, w.c, u.v FROM t JOIN w ON t.id = w.lo RIGHT JOIN u ON t.id = u.v ORDER BY u.v, t.id, w.c", exp1.toString(), "ordered"},
                            {"SELECT t.id, s.v, w.c, u.v FROM (t WHERE id > 5) t SPLICE JOIN (s WHERE v > 2) s JOIN w ON t.id = w.lo JOIN u ON t.k = u.k", sortedRows(exp2), "unordered"},
                            {"SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x WHERE c.x + b.x > 2 ORDER BY cx, ax, bx", exp3, "ordered"}
                    }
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
            // '255.1.2.3' = 0xFF010203 (4278256131), '127.0.0.1' = 0x7F000001 (2130706433), '128.0.0.1' = 0x80000001 (2147483649)
            final long diff1 = 0xFF01_0203L - 0x7F00_0001L;
            final long diff2 = 0x8000_0001L - 0xFF01_0203L;
            final long diff3 = 1L - 0x7F00_0001L;
            final long diff4 = 0x8000_0001L - 1L;
            assertBatch("select ip&'255.0.0.0', '0.0.0.1'&ip, ip|'0.0.1.1', '128.0.0.1'|ip, "
                            + "ip-'127.0.0.1', '128.0.0.1'-ip, ip&$1, netmask(s), netmask(v) from network",
                    "column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tnetmask\tnetmask1\n"
                            + "255.0.0.0\t0.0.0.1\t255.1.3.3\t255.1.2.3\t" + diff1 + "\t" + diff2 + "\t255.1.0.0\t255.0.0.0\t255.255.255.0\n"
                            + "\t0.0.0.1\t0.0.1.1\t128.0.0.1\t" + diff3 + "\t" + diff4 + "\t\t\t\n"
                            + "\t\t\t\tnull\tnull\t\t\t\n",
                    null);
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
            final StringSink expected = new StringSink();
            expected.put("id\tv\n");
            for (int x = 1; x <= 100_000; x++) {
                final String s = Integer.toString(x);
                expected.put(x).put('\t').put(s);
                for (int p = s.length(); p < 64; p++) {
                    expected.put('v');
                }
                expected.put('\n');
            }
            expected.put("100001\tlast\n");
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
            final String[] countExprs = {"0", "-3", "NULL::long", "2_047", "2_048", "2_049", "4_097"};
            final int[] countRows = {0, 0, 0, 2_047, 2_048, 2_049, 4_097};
            final StringSink seqExpected = new StringSink();
            for (int c = 0; c < countExprs.length; c++) {
                seqExpected.clear();
                seqExpected.put("x\n");
                for (int x = 1; x <= countRows[c]; x++) {
                    seqExpected.put(x).put('\n');
                }
                assertBatch("SELECT x FROM long_sequence(" + countExprs[c] + ")", seqExpected.toString(), null);
            }
            final Rnd rnd42 = new Rnd(42, 7);
            final Utf8StringSink vcSink = new Utf8StringSink();
            final StringSink expectedSeeded = new StringSink();
            expectedSeeded.put("x\ta\tb\tc\n");
            for (int x = 1; x <= 5_000; x++) {
                expectedSeeded.put(x).put('\t').put(rnd42.nextInt()).put('\t').put(rnd42.nextDouble()).put('\t');
                if (nextRndVarchar(rnd42, 1, 8, 1, vcSink)) {
                    expectedSeeded.put(vcSink);
                }
                expectedSeeded.put('\n');
            }
            assertBatch("SELECT x, rnd_int() a, rnd_double() b, rnd_varchar(1, 8, 1) c FROM long_sequence(5_000, 42, 7)",
                    expectedSeeded.toString(), null);
            final long[] mod7Counts = new long[7];
            final long[] mod7Sums = new long[7];
            for (long x = 3; x <= 10_000; x += 3) {
                final int k = (int) (x % 7);
                mod7Counts[k]++;
                mod7Sums[k] += x;
            }
            final StringSink expectedMod7 = new StringSink();
            expectedMod7.put("k\tc\ts\n");
            for (int k = 0; k < 7; k++) {
                expectedMod7.put(k).put('\t').put(mod7Counts[k]).put('\t').put(mod7Sums[k]).put('\n');
            }
            assertBatch("SELECT x % 7 k, count() c, sum(x) s FROM long_sequence(10_000) WHERE x % 3 = 0 ORDER BY k",
                    expectedMod7.toString(), null);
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

            withQueryEngine(QueryEngine.BATCH, () -> {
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
            });
            assertBatch("SELECT x, x::symbol s FROM long_sequence(3)", "x\ts\n1\t1\n2\t2\n3\t3\n", null);

            withQueryEngine(QueryEngine.BATCH, () ->
                    execute("CREATE TABLE from_batch AS (SELECT x, rnd_int() r, rnd_str(1, 4, 1) s FROM long_sequence(3_000, 1, 2))"));
            final Rnd rnd12 = new Rnd(1, 2);
            final StringSink expectedTable = new StringSink();
            expectedTable.put("x\tr\ts\n");
            for (int x = 1; x <= 3_000; x++) {
                expectedTable.put(x).put('\t').put(rnd12.nextInt()).put('\t');
                final CharSequence s = nextRndStr(rnd12, 1, 4, 1);
                if (s != null) {
                    expectedTable.put(s);
                }
                expectedTable.put('\n');
            }
            assertBatch("from_batch", expectedTable.toString(), null);
        });
    }

    @Test
    public void testLoweringConstructsNoLegacyFunctionForLoweredCalls() throws Exception {
        assertMemoryLeak(() -> {
            createLoweringTables();
            final String[][] cases = {
                    {"SELECT test_constructions(x) FROM t", "test_constructions\n1\n2\n3\n4\n5\n"},
                    {"SELECT x FROM t WHERE test_constructions(x) > 2", "x\n3\n4\n5\n"},
                    {"SELECT test_constructions(x) % 2 k, count() FROM t GROUP BY k", "k\tcount\n0\t2\n1\t3\n"},
                    {"SELECT s, sum(test_constructions(x)), max(test_constructions(y) + x) FROM t GROUP BY s", "s\tsum\tmax\nk0\t6\t12\nk1\t9\t15\n"},
                    {"SELECT x, sum(test_constructions(x)) OVER (PARTITION BY s ORDER BY ts) FROM t", "x\tsum\n1\t1.0\n2\t2.0\n3\t4.0\n4\t6.0\n5\t9.0\n"},
                    {"SELECT t.x, u.y FROM t JOIN u ON test_constructions(t.x) = u.y", "x\ty\n2\t2\n3\t3\n4\t4\n5\t5\n"},
                    {"SELECT t.x, u.y FROM t JOIN u ON t.x = u.x AND test_constructions(t.y) > u.y", "x\ty\n2\t3\n3\t4\n4\t5\n5\t6\n"},
                    {"SELECT t.x, u.y FROM t LEFT JOIN u ON t.x = u.x AND test_constructions(t.y) > u.y", "x\ty\n1\tnull\n2\t3\n3\t4\n4\t5\n5\t6\n"},
                    {"SELECT x FROM t WHERE ts IN interval('1970-01-01T02:00:00'::TIMESTAMP, '1970-01-01T04:00:00'::TIMESTAMP) AND test_constructions(x) > 2", "x\n3\n4\n"},
                    {"SELECT x FROM t WHERE ts IN interval(ts, ts + test_constructions(x))", "x\n1\n2\n3\n4\n5\n"},
                    {"SELECT x FROM t WHERE (ts + test_constructions(x) * 3_600_000_000) IN interval('1970-01-01T04:00:00'::TIMESTAMP, '1970-01-01T08:00:00'::TIMESTAMP)", "x\n2\n3\n4\n"},
                    {"SELECT x FROM t WHERE test_constructions(x) = (SELECT max(x) FROM u)", "x\n5\n"},
                    {"SELECT x FROM t WHERE test_constructions(x) < (SELECT max(x) - 2 FROM u)", "x\n1\n2\n"},
                    {"SELECT test_constructions(x) + $1 FROM t", "column\n3\n4\n5\n6\n7\n"},
                    {"SELECT x FROM t WHERE test_constructions(x) > $1", "x\n3\n4\n5\n"},
                    // audited calls over bind variables are left unconstructed too, so the call over them is
                    {"SELECT test_constructions(x + $1) FROM t", "test_constructions\n3\n4\n5\n6\n7\n"},
                    {"SELECT x FROM t WHERE test_constructions($1 * y - x) > 2", "x\n1\n2\n3\n4\n5\n"},
                    {"SELECT test_constructions(x - $1) % 2 k, count() FROM t GROUP BY k", "k\tcount\n-1\t1\n0\t2\n1\t2\n"},
                    {"SELECT s, sum(test_constructions(y + $1)) FROM t GROUP BY s", "s\tsum\nk0\t16\nk1\t24\n"},
                    {"SELECT t.x, u.y FROM t JOIN u ON test_constructions(t.x + $1) = u.y", "x\ty\n1\t3\n2\t4\n3\t5\n4\t6\n"},
            };
            for (String[] test : cases) {
                assertBatchLoweredWithoutConstruction(test[0], test[1]);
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
            withQueryEngine(QueryEngine.BATCH, () -> {
                printSql("SELECT view_name, invalidation_reason FROM materialized_views() WHERE view_name IN ('mv_join', 'mv_lateral') ORDER BY view_name", sink);
                TestUtils.assertEquals("view_name\tinvalidation_reason\nmv_join\t\nmv_lateral\t\n", sink);
            });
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
                refreshContext.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + selfJoin + ") ORDER BY ts, sym", plan);
                TestUtils.assertEquals("""
                        ts\tsym\ttotal
                        2024-01-02T05:00:00.000000Z\ta\t5.0
                        2024-01-02T05:00:00.000000Z\tb\t4.0
                        """, plan);
                TestUtils.printSql(engine, refreshContext, "SELECT * FROM (" + lateral + ") ORDER BY ts", plan);
                TestUtils.assertEquals("""
                        ts\ts
                        2024-01-02T05:00:00.000000Z\t7
                        """, plan);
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
            final long overflowTs = MicrosTimestampDriver.floor("2300-01-01");
            final String expectedError = "inconvertible value: " + overflowTs + " [TIMESTAMP -> TIMESTAMP_NS]";
            bindVariableService.setTimestamp(0, 0);
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String operand : new String[]{"$1", "dateadd('d',0,$1)"}) {
                    final String sql = "SELECT i + (" + operand + "::timestamp_ns)::long FROM empty_input";
                    try (RecordCursorFactory batch = select(sql)) {
                        bindVariableService.setTimestamp(0, overflowTs);
                        // RuntimeConstFunction defers non-critical runtime errors until a row evaluates the operand.
                        Assert.assertEquals("column\n", outcome(batch));
                        execute("INSERT INTO empty_input VALUES (1)");
                        final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> print(batch));
                        TestUtils.assertContains(actual.getFlyweightMessage(), expectedError);
                        bindVariableService.setTimestamp(0, 0);
                        Assert.assertEquals("column\n1\n", outcome(batch));
                        execute("TRUNCATE TABLE empty_input");
                    }
                }
            });
        });
    }

    @Test
    public void testMixedSwitchKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table switch_keys as (select x, x::decimal(12,2) d, "
                    + "to_long128(x,x+1) w, x::double f from long_sequence(4))");
            assertBatch("select case x when 1.25 then 9 when 2.0 then 7 when 3 then 5 else 4 end, "
                            + "case d when 2.00m then d when 3 then 9m end, "
                            + "case x when '2' then d when 3.0 then d end, case f when 2 then 1 when 2.000000001 then 9 else 7 end from switch_keys",
                    """
                            switch\tswitch1\tswitch2\tswitch3
                            4\t\t\t7
                            7\t2.00\t2.00\t1
                            5\t9.00\t3.00\t7
                            4\t\t\t7
                            """,
                    null);
            assertBatchFails("select case f when 2 then 1 when 2.000000000001 then 9 else 7 end from switch_keys", "duplicate branch");
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink expectedRnd = new StringSink();
            expectedRnd.put("switch\trnd_int\n");
            for (int row = 0; row < 4; row++) {
                final int key = nextRndIntRange(refRnd, 1, 4, 0);
                final long chosen = key == 1 ? refRnd.nextLong() : (key == 3 ? 8L : 2L);
                expectedRnd.put(chosen).put('\t').put(refRnd.nextInt()).put('\n');
            }
            assertBatchWithSeed("select case rnd_int(1,4,0) when 2.25 then rnd_long() when 1 then rnd_long() "
                    + "when 3.0 then 8 else 2 end, rnd_int() from switch_keys", 42, 7, expectedRnd.toString());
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
            assertBatch("select k='X', v='x', 'x'=s, s='x', 'x'=v, s!=cast(null as char), "
                            + "k=cast(null as char), s=cast('x' as char), k='β', v=cast('β' as char) from eq_input",
                    """
                            column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tcolumn7\tcolumn8\tcolumn9
                            false\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse
                            true\tfalse\ttrue\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse\tfalse
                            """,
                    null);
            bindVariableService.setChar(0, 'X');
            assertBatch("select k=$1, v=$1, s=$1, $1=v from eq_input",
                    """
                            column\tcolumn1\tcolumn2\tcolumn3
                            false\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse
                            true\tfalse\tfalse\tfalse
                            """,
                    null);
            bindVariableService.setChar(0, (char) 0);
            assertBatch("select k=$1, v=$1, s=$1, $1=v from eq_input",
                    """
                            column\tcolumn1\tcolumn2\tcolumn3
                            false\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\tfalse
                            true\ttrue\ttrue\ttrue
                            false\ttrue\tfalse\ttrue
                            """,
                    null);
            final String[] vs = {"β😀", "", null, null};
            final Rnd refRnd = new Rnd(42, 7);
            final StringSink expectedRnd = new StringSink();
            expectedRnd.put("column\tcolumn1\trnd_long\n");
            for (String v : vs) {
                final char c1 = refRnd.nextChar();
                final char c2 = refRnd.nextChar();
                final boolean eq1 = v == null ? c1 == 0 : (v.length() == 1 && v.charAt(0) == c1);
                final boolean eq2 = v == null ? c2 == 0 : (v.length() == 1 && v.charAt(0) == c2);
                expectedRnd.put(eq1).put('\t').put(eq2).put('\t').put(refRnd.nextLong()).put('\n');
            }
            assertBatchWithSeed("select v=rnd_char(), rnd_char()=v, rnd_long() from eq_input", 42, 7, expectedRnd.toString());
            final boolean[][] eqRows = {
                    {true, true, true, true, false, true},
                    {true, true, false, false, false, true},
                    {true, true, true, true, true, true},
                    {false, false, false, false, false, false}
            };
            for (String op : new String[]{"=", "!=", "<>"}) {
                final boolean negate = !op.equals("=");
                final StringSink expectedOp = new StringSink();
                expectedOp.put("column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\n");
                for (boolean[] row : eqRows) {
                    for (int c = 0; c < row.length; c++) {
                        if (c > 0) {
                            expectedOp.put('\t');
                        }
                        expectedOp.put(negate != row[c]);
                    }
                    expectedOp.put('\n');
                }
                assertBatch("select v" + op + "s, s" + op + "v, s" + op + "t, a" + op + "b, "
                        + "a" + op + "null, lower(s)" + op + "k from eq_input", expectedOp.toString(), null);
            }
        });
    }

    @Test
    public void testNarrowIntegerComparedToCharacterLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE digits (b BYTE, h SHORT, i INT, l LONG)");
            execute("INSERT INTO digits VALUES (0,0,0,0),(1,1,1,1),(49,49,49,49),(-1,-1,-1,-1)");
            final int[] vals = {0, 1, 49, -1};
            final StringSink expected = new StringSink();
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                expected.clear();
                expected.put("column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tcolumn7\n");
                final boolean isOrdering = op.equals("<") || op.equals("<=") || op.equals(">") || op.equals(">=");
                for (int v : vals) {
                    // BYTE, INT, LONG compare against numeric value 1 ('1' - '0'); SHORT equality also binds to =(EE) (value 1),
                    // while SHORT ordering (<, <=, >, >=) binds to <(AA) comparing (char) h against '1' (49), with (char) 0 as CHAR_NULL
                    final boolean intL = evalIntOp(v, 1, op);
                    final boolean intR = evalIntOp(1, v, op);
                    final boolean shortL = isOrdering ? evalCharOp((char) (short) v, '1', op) : intL;
                    final boolean shortR = isOrdering ? evalCharOp('1', (char) (short) v, op) : intR;
                    expected.put(intL).put('\t').put(intR).put('\t')
                            .put(shortL).put('\t').put(shortR).put('\t')
                            .put(intL).put('\t').put(intR).put('\t')
                            .put(intL).put('\t').put(intR).put('\n');
                }
                assertBatch("SELECT b" + op + "'1','1'" + op + "b,h" + op + "'1','1'" + op + "h,"
                        + "i" + op + "'1','1'" + op + "i,l" + op + "'1','1'" + op + "l FROM digits", expected.toString(), null);
            }
        });
    }

    @Test
    public void testNegatedNullLiteral() throws Exception {
        // -(NULL) is the intrinsic minus of every other operand type, so the batch engine lowers it as a number
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::DOUBLE d FROM long_sequence(3))");
            assertBatch("SELECT -NULL n, x - NULL m, -(d + NULL) p, x FROM t",
                    "n\tm\tp\tx\nnull\tnull\tnull\t1\nnull\tnull\tnull\t2\nnull\tnull\tnull\t3\n", null);
            assertBatch("SELECT x FROM t WHERE x > -NULL OR -NULL IS NULL", "x\n1\n2\n3\n", null);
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
                // one pass over at most the table's rows: no counting pass that a negative-limit cap would choose
                Assert.assertTrue(String.valueOf(TestLatchedCounterFunctionFactory.getCount()), TestLatchedCounterFunctionFactory.getCount() <= 10_000);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // x % 3 == 0 in 1..10_000 has 3_333 rows: 3*1 .. 3*3_333
            final StringSink mod3Tail = new StringSink();
            mod3Tail.put("x\n");
            for (int k = 3_333 - 2_500 + 1; k <= 3_333; k++) {
                mod3Tail.put(k * 3).put('\n');
            }
            final StringSink mod3Slice = new StringSink();
            mod3Slice.put("x\n");
            for (int k = 3_333 - 2_500 + 1; k <= 3_333 - 2; k++) {
                mod3Slice.put(k * 3).put('\n');
            }
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink mod7All = new StringSink();
            mod7All.put("x\tts\n");
            for (int x = 1; x <= 10_000; x += 7) {
                mod7All.put(x).put('\t');
                MicrosTimestampDriver.INSTANCE.append(mod7All, baseTs + (x - 1L) * 1_000_000L);
                mod7All.put('\n');
            }
            for (long limit : new long[]{0, 1024 * 1024}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try {
                    assertBatch("SELECT x FROM t WHERE x % 3 = 0 LIMIT -2_500", mod3Tail.toString(), null);
                    assertBatch("SELECT x FROM t WHERE x % 3 = 0 LIMIT -2_500, -2", mod3Slice.toString(), null);
                    assertBatch("SELECT x, ts FROM t WHERE x % 7 = 1 LIMIT -12_000", mod7All.toString(), "ts");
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
            final String[][] cases = {
                    // an untyped NULL is the NULL interval of the other side
                    {"SELECT x, iv = NULL a, iv != NULL b, NULL = iv c, iv IS NULL d, iv IS NOT NULL e FROM (SELECT x, interval(lo, hi) iv FROM t)",
                            "x\ta\tb\tc\td\te\n1\tfalse\ttrue\tfalse\tfalse\ttrue\n2\ttrue\tfalse\ttrue\ttrue\tfalse\n3\tfalse\ttrue\tfalse\tfalse\ttrue\n"},
                    {"SELECT x FROM t WHERE interval(lo, hi) IS NULL", "x\n2\n"},
                    // nothing is between NULL and an instant
                    {"SELECT x, lo BETWEEN (SELECT NULL) AND (SELECT max(hi) FROM t) a, lo BETWEEN (SELECT max(hi) FROM t) AND (SELECT NULL) b, "
                            + "lo NOT BETWEEN (SELECT NULL) AND (SELECT NULL) c FROM t",
                            "x\ta\tb\tc\n1\tfalse\tfalse\ttrue\n2\tfalse\tfalse\ttrue\n3\tfalse\tfalse\ttrue\n"},
                    {"SELECT x FROM t WHERE lo BETWEEN (SELECT NULL) AND (SELECT max(hi) FROM t)", "x\n"},
                    // ARRAY[] is empty in every dimension of its type
                    {"SELECT x, ARRAY[]::DOUBLE[][] e, a = ARRAY[]::DOUBLE[][] b, dim_length(ARRAY[]::DOUBLE[][][], 3) l FROM t",
                            "x\te\tb\tl\n1\t[]\tfalse\t0\n2\t[]\ttrue\t0\n3\t[]\tfalse\t0\n"},
                    {"SELECT x FROM t WHERE a = ARRAY[]::DOUBLE[][]", "x\n2\n"},
                    // 1.234 is no DECIMAL(10, 2): its arm is out of reach, and so is its sub-query of two rows
                    {"SELECT x, CASE d WHEN 1.234m THEN x = (SELECT x::INT FROM long_sequence(2)) ELSE x = 1 END k FROM t",
                            "x\tk\n1\ttrue\n2\tfalse\n3\tfalse\n"},
                    {"SELECT x, CASE d WHEN 1.234m THEN x + 1 END k FROM t",
                            "x\tk\n1\tnull\n2\tnull\n3\tnull\n"},
                    {"SELECT x, CASE d WHEN 1.234m THEN x + 1 ELSE 7::BYTE END k FROM t",
                            "x\tk\n1\t7\n2\t7\n3\t7\n"},
                    {"SELECT x, CASE d WHEN 1.234m THEN 10 WHEN 2.00m THEN 20 END k, sum(CASE d WHEN 1.234m THEN x END) s FROM t",
                            "x\tk\ts\n1\tnull\tnull\n2\t20\tnull\n3\tnull\tnull\n"}
            };
            for (String[] test : cases) {
                assertBatchUnordered(test[0], test[1]);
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
            final int[] li = {1, Numbers.INT_NULL, 3};
            final long[] ll = {9_007_199_254_740_993L, Numbers.LONG_NULL, 4L};
            final double[] ld = {1.5, Double.NaN, 3.5};
            final StringSink expected = new StringSink();
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("INSERT INTO scalar_right VALUES (2,9007199254740992L,1.5)");
                }
                final int ri = pass == 0 ? Numbers.INT_NULL : 2;
                final long rl = pass == 0 ? Numbers.LONG_NULL : 9_007_199_254_740_992L;
                final double rd = pass == 0 ? Double.NaN : 1.5;
                for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                    for (String left : new String[]{"i", "l", "d"}) {
                        for (String right : new String[]{"i", "l", "d"}) {
                            expected.clear();
                            expected.put("column\tcolumn1\n");
                            for (int row = 0; row < 3; row++) {
                                final boolean fwd = evalNumericCursorOp(left, li[row], ll[row], ld[row], right, ri, rl, rd, op);
                                final boolean rev = evalNumericCursorOp(right, ri, rl, rd, left, li[row], ll[row], ld[row], op);
                                expected.put(fwd).put('\t').put(rev).put('\n');
                            }
                            final String value = "(SELECT " + right + " FROM scalar_right)";
                            assertBatch("SELECT " + left + op + value + ", " + value + op + left + " FROM scalar_left", expected.toString(), null);
                        }
                    }
                }
            }
            assertBatch("SELECT l = (SELECT l FROM scalar_right), (SELECT l FROM scalar_right) < l, "
                            + "i < (SELECT d FROM scalar_right), d >= (SELECT i FROM scalar_right) FROM scalar_left",
                    """
                            column\tcolumn1\tcolumn2\tcolumn3
                            false\ttrue\ttrue\tfalse
                            false\tfalse\tfalse\tfalse
                            false\tfalse\tfalse\ttrue
                            """,
                    null);
            execute("INSERT INTO scalar_right VALUES (null,null,null)");
            assertBatchFails("SELECT i = (SELECT l FROM scalar_right) FROM scalar_left", "scalar sub-query returned more than one row");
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
            // Expected match matrix [mod7][patternIdx] for LIKE (index 0) and ILIKE (index 1);
            // empty pattern p0 matches nothing; constant Unicode prefix 'é%' / 'É%' folds via Character.toLowerCase in ILIKE
            final boolean[][] likeMatches = {
                    // null
                    {false, false, false, false, false, false, false, false, false, false, false, false, false, false, false},
                    // 'abc'
                    {false, true, true, true, true, true, true, true, false, true, true, false, false, false, false},
                    // 'xabcx'
                    {false, true, true, false, false, true, false, false, false, true, false, false, false, false, true},
                    // 'ÉCOLE'
                    {false, true, true, false, false, false, false, false, false, false, false, false, false, true, false},
                    // 'a_c'
                    {false, true, true, true, true, false, false, true, true, true, true, false, false, false, false},
                    // '%lit'
                    {false, true, true, false, false, false, false, false, false, false, false, true, false, false, false},
                    // ''
                    {false, true, true, false, false, false, false, false, false, false, false, false, false, false, false}
            };
            final StringSink expected = new StringSink();
            for (String column : new String[]{"s", "s::VARCHAR", "s::SYMBOL"}) {
                for (String operation : new String[]{"LIKE", "ILIKE"}) {
                    final boolean isIlike = operation.equals("ILIKE");
                    final StringSink sql = new StringSink();
                    sql.put("SELECT x");
                    for (String pattern : patterns.split(", ")) {
                        final int alias = pattern.lastIndexOf(' ');
                        sql.put(", v ").put(operation).put(' ').put(pattern, 0, alias).put(pattern, alias, pattern.length());
                    }
                    sql.put(" FROM (SELECT x, ").put(column).put(" v FROM operand_text_like)");
                    expected.clear();
                    expected.put("x\tp0\tp1\tp2\tp3\tp4\tp5\tp6\tp7\tp8\tp9\tp10\tp11\tp12\tp13\tp14\n");
                    for (int x = 1; x <= 14; x++) {
                        final int mod7 = x % 7;
                        expected.put(x);
                        for (int p = 0; p < 15; p++) {
                            final boolean match = (isIlike && mod7 == 3 && p == 12) || likeMatches[mod7][p];
                            expected.put('\t').put(match);
                        }
                        expected.put('\n');
                    }
                    assertBatch(sql.toString(), expected.toString(), null);
                }
            }
            // Bind-variable LIKE/ILIKE uses regex with ASCII-only Pattern.CASE_INSENSITIVE, so 'é%' does not match 'ÉCOLE'
            final String[] bindPatterns = {"%c", "a_c%", "", "é%"};
            final String[] bindExpected = {"x\n1\n4\n8\n11\n", "x\n1\n4\n8\n11\n", "x\n", "x\n"};
            for (String sql : new String[]{"SELECT x FROM operand_text_like WHERE s LIKE $1", "SELECT x FROM operand_text_like WHERE s::VARCHAR ILIKE $1"}) {
                withQueryEngine(QueryEngine.BATCH, () -> {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bindPatterns[0]);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < bindPatterns.length; i++) {
                            bindVariableService.setStr(0, bindPatterns[i]);
                            assertFactory(bindExpected[i], factory);
                        }
                    }
                });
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
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final BigDecimal[] d8s = new BigDecimal[13];
            final BigDecimal[] d16s = new BigDecimal[13];
            final BigDecimal[] d32s = new BigDecimal[13];
            final BigDecimal[] d64s = new BigDecimal[13];
            final BigDecimal[] d128s = new BigDecimal[13];
            final BigDecimal[] d256s = new BigDecimal[13];
            final long[] g1s = new long[13];
            final long[] g3s = new long[13];
            final long[] g6s = new long[13];
            final long[] g12s = new long[13];
            for (int x = 1; x <= 12; x++) {
                d8s[x] = x % 3 == 0 ? null : BigDecimal.valueOf(x % 9, 1);
                d16s[x] = x % 3 == 1 ? null : BigDecimal.valueOf(x * 125L, 2);
                d32s[x] = x % 3 == 2 ? null : BigDecimal.valueOf(x * 1125L, 3);
                d64s[x] = x % 4 == 0 ? null : BigDecimal.valueOf(x * 10_000_625L, 4);
                d128s[x] = x % 4 == 1 ? null : BigDecimal.valueOf(x * 1_500_000L, 6);
                d256s[x] = x % 4 == 2 ? null : BigDecimal.valueOf(x * 22_500_000_000L, 10);
                g1s[x] = x % 4 == 3 ? GeoHashes.NULL : GeoHashes.fromCoordinatesDegUnsafe(x * 3.0, x * 7.0, 5);
                g3s[x] = x % 5 == 0 ? GeoHashes.NULL : GeoHashes.fromCoordinatesDegUnsafe(x * 3.0, x * 7.0, 15);
                g6s[x] = x % 5 == 1 ? GeoHashes.NULL : GeoHashes.fromCoordinatesDegUnsafe(x * 3.0, x * 7.0, 30);
                g12s[x] = x % 5 == 2 ? GeoHashes.NULL : GeoHashes.fromCoordinatesDegUnsafe(x * 3.0, x * 7.0, 60);
            }
            // Query 1: UUID comparisons and string cast
            final StringSink q1 = new StringSink();
            q1.put("x\te\tc\tt\tn\ti\ts\n");
            for (int x = 1; x <= 12; x++) {
                final boolean isNull = x % 4 == 0;
                q1.put(x).put('\t').put(!isNull).put('\t').put(x == 2).put("\ttrue\t").put(isNull).put('\t').put(x == 3 || x == 5).put('\t');
                if (!isNull) {
                    new Uuid(x, -x).toSink(q1);
                }
                q1.put('\n');
            }
            assertBatch("SELECT x, u = to_uuid(x, -x) e, u = to_uuid(2, -2) c, u != 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' t, u = NULL n,"
                    + " u IN (to_uuid(3, -3), to_uuid(5, -5)) i, u::STRING s FROM operand_wide", q1.toString(), null);
            // Query 2: UUID & LONG128 conditionals
            final StringSink q2 = new StringSink();
            q2.put("x\tc\tk\tm\te\n");
            for (int x = 1; x <= 12; x++) {
                final boolean uNull = x % 4 == 0;
                final boolean lNull = x % 4 == 1;
                q2.put(x).put('\t');
                new Uuid(uNull ? 0 : x, uNull ? 0 : -x).toSink(q2);
                q2.put('\t');
                if (x % 2 == 0) {
                    if (!uNull) {
                        new Uuid(x, -x).toSink(q2);
                    }
                } else {
                    new Uuid(x, x).toSink(q2);
                }
                q2.put('\t');
                if (x > 3 && !lNull) {
                    new Uuid(x * 3L, x).toSink(q2);
                }
                q2.put('\t').put(!lNull).put('\n');
            }
            assertBatch("SELECT x, COALESCE(u, to_uuid(0, 0)) c, CASE WHEN x % 2 = 0 THEN u ELSE to_uuid(x, x) END k,"
                    + " CASE WHEN x > 3 THEN l END m, l = to_long128(x * 3, x) e FROM operand_wide", q2.toString(), null);
            // Query 3: LONG256 ops
            final Long256Impl l256 = new Long256Impl();
            final Long256Impl l256Sum = new Long256Impl();
            final StringSink q3 = new StringSink();
            q3.put("x\te\tt\ts\td\tc\tn\ti\tr\n");
            for (int x = 1; x <= 12; x++) {
                final boolean wNull = x % 4 == 2;
                q3.put(x).put('\t').put(!wNull).put("\tfalse\t");
                if (wNull) {
                    q3.put("\tnull\t");
                    Numbers.appendLong256(0, 0, 0, 0, q3);
                    q3.put("\t\ttrue\t\n");
                } else {
                    l256.setAll(x, 2L * x, 3L * x, -x);
                    Long256Impl.add(l256Sum, l256, l256);
                    l256Sum.toSink(q3);
                    q3.put('\t');
                    appendDouble(q3, Long256Util.toDouble(l256));
                    q3.put('\t');
                    l256.toSink(q3);
                    q3.put('\t');
                    if (x != 3) {
                        l256.toSink(q3);
                    }
                    q3.put('\t').put(x == 1).put('\t');
                    l256.toSink(q3);
                    q3.put('\n');
                }
            }
            assertBatch("SELECT x, w = to_long256(x, 2 * x, 3 * x, -x) e, w < to_long256(5, 0, 0, 0) t, w + w s, w::DOUBLE d,"
                    + " COALESCE(w, to_long256(0, 0, 0, 0)) c, NULLIF(w, to_long256(3, 6, 9, -3)) n, w IN (to_long256(1, 2, 3, -1), NULL) i,"
                    + " w::STRING r FROM operand_wide", q3.toString(), null);
            // Query 4: GEOHASH ops
            final long g3Fallback = GeoHashes.fromCoordinatesDegUnsafe(1.0, 1.0, 15);
            final StringSink q4 = new StringSink();
            q4.put("x\te\tc\ts\tk\tn\tz\n");
            for (int x = 1; x <= 12; x++) {
                q4.put(x).put('\t').put(g1s[x] != GeoHashes.NULL).put('\t');
                GeoHashes.appendCharsUnsafe(g3s[x] == GeoHashes.NULL ? g3Fallback : g3s[x], 3, q4);
                q4.put('\t');
                if (g6s[x] != GeoHashes.NULL) {
                    GeoHashes.appendCharsUnsafe(g6s[x], 6, q4);
                }
                q4.put('\t');
                if (x > 2 && g12s[x] != GeoHashes.NULL) {
                    GeoHashes.appendCharsUnsafe(g12s[x], 12, q4);
                }
                q4.put('\t');
                if (g12s[x] != GeoHashes.NULL) {
                    GeoHashes.appendCharsUnsafe(g12s[x] >>> 40, 4, q4);
                }
                q4.put('\t').put(g6s[x] == GeoHashes.NULL).put('\n');
            }
            assertBatch("SELECT x, g1 = make_geohash(x * 7.0, x * 3.0, 5) e, COALESCE(g3, make_geohash(1.0, 1.0, 15)) c, g6::STRING s,"
                    + " CASE WHEN x > 2 THEN g12 END k, g12::GEOHASH(4c) n, g6 = NULL z FROM operand_wide", q4.toString(), null);
            // Query 5: GEOHASH WITHIN
            final long pS = GeoHashes.fromString("s");
            final long pT = GeoHashes.fromString("t");
            final long pW = GeoHashes.fromString("w");
            final long pK = GeoHashes.fromString("k");
            final StringSink q5 = new StringSink();
            q5.put("x\tg6\n");
            for (int x = 1; x <= 12; x++) {
                final boolean match6 = g6s[x] != GeoHashes.NULL && ((g6s[x] >>> 25) == pS || (g6s[x] >>> 25) == pT || (g6s[x] >>> 25) == pW);
                final boolean match12 = g12s[x] != GeoHashes.NULL && (g12s[x] >>> 55) == pK;
                if (match6 || match12) {
                    q5.put(x).put('\t');
                    if (g6s[x] != GeoHashes.NULL) {
                        GeoHashes.appendCharsUnsafe(g6s[x], 6, q5);
                    }
                    q5.put('\n');
                }
            }
            assertBatch("SELECT x, g6 FROM operand_wide WHERE g6 WITHIN (#s, #t, #w) OR g12 WITHIN (#k)", q5.toString(), null);
            // Query 6: SWITCH over every wide type
            final long g6At2 = GeoHashes.fromCoordinatesDegUnsafe(6.0, 14.0, 30);
            final StringSink q6 = new StringSink();
            q6.put("x\tsu\tsw\tsd\tsx\tsg\tsb\n");
            for (int x = 1; x <= 12; x++) {
                final int su = x == 2 ? 1 : (x % 4 == 0 ? 2 : 0);
                final int sw = x == 3 ? 1 : 0;
                final int sd = x == 1 ? 1 : (x % 4 == 0 ? 2 : 0);
                final int sx = x == 2 ? 1 : 0;
                final int sg = g6s[x] != GeoHashes.NULL && g6s[x] == g6At2 ? 1 : 0;
                final int sb = x % 3 == 0 ? 1 : 0;
                q6.put(x).put('\t').put(su).put('\t').put(sw).put('\t').put(sd).put('\t').put(sx).put('\t').put(sg).put('\t').put(sb).put('\n');
            }
            assertBatch("SELECT x, CASE u WHEN to_uuid(2, -2) THEN 1 WHEN NULL THEN 2 ELSE 0 END su, CASE w WHEN to_long256(3, 6, 9, -3) THEN 1 ELSE 0 END sw,"
                    + " CASE d64 WHEN 1000.0625m THEN 1 WHEN NULL THEN 2 ELSE 0 END sd, CASE d128 WHEN 3.000000m THEN 1 ELSE 0 END sx,"
                    + " CASE g6 WHEN make_geohash(14.0, 6.0, 30) THEN 1 ELSE 0 END sg,"
                    + " CASE bin WHEN NULL THEN 1 ELSE 0 END sb FROM operand_wide", q6.toString(), null);
            // Query 7: decimal arithmetic, round, greatest, least
            final StringSink q7 = new StringSink();
            q7.put("x\ta\tm\ts\tq\tp\tr\tg\tl\n");
            for (int x = 1; x <= 12; x++) {
                q7.put(x).put('\t');
                if (d8s[x] != null) {
                    q7.put(d8s[x].add(d8s[x]).toPlainString());
                }
                q7.put('\t');
                if (d16s[x] != null) {
                    q7.put(d16s[x].multiply(BigDecimal.valueOf(2)).toPlainString());
                }
                q7.put('\t');
                if (d32s[x] != null && d64s[x] != null) {
                    q7.put(d32s[x].subtract(d64s[x]).setScale(4, RoundingMode.UNNECESSARY).toPlainString());
                }
                q7.put('\t');
                if (d128s[x] != null) {
                    q7.put(d128s[x].divide(BigDecimal.valueOf(3), 6, RoundingMode.HALF_EVEN).toPlainString());
                }
                q7.put('\t');
                if (d256s[x] != null && d128s[x] != null) {
                    q7.put(d256s[x].add(d128s[x]).setScale(10, RoundingMode.UNNECESSARY).toPlainString());
                }
                q7.put('\t');
                if (d64s[x] != null) {
                    q7.put(d64s[x].setScale(1, RoundingMode.HALF_UP).toPlainString());
                }
                q7.put('\t');
                final BigDecimal gr = maxDecimal(d32s[x], d64s[x], 4);
                if (gr != null) {
                    q7.put(gr.toPlainString());
                }
                q7.put('\t');
                final BigDecimal ls = minDecimal(d8s[x], d16s[x], 2);
                if (ls != null) {
                    q7.put(ls.toPlainString());
                }
                q7.put('\n');
            }
            assertBatch("SELECT x, d8 + d8 a, d16 * 2 m, d32 - d64 s, d128 / 3 q, d256 + d128 p, round(d64, 1) r, greatest(d32, d64) g,"
                    + " least(d8, d16) l FROM operand_wide", q7.toString(), null);
            // Query 8: decimal conditionals, comparisons, casts
            final StringSink q8 = new StringSink();
            q8.put("x\tc\te\tn\tm\tg\tq\tf\to\tw\tk\n");
            for (int x = 1; x <= 12; x++) {
                q8.put(x).put('\t');
                q8.put((d128s[x] != null ? d128s[x] : BigDecimal.valueOf(0, 6)).toPlainString()).put('\t');
                if (d8s[x] != null) {
                    q8.put(d8s[x].toPlainString());
                }
                q8.put('\t');
                // 3 * 1000.0625 = 3000.1875 != 3001.8750, so NULLIF never matches any row
                if (d64s[x] != null) {
                    q8.put(d64s[x].toPlainString());
                }
                q8.put("\t\t");
                final boolean d128GtD64 = d128s[x] != null && d64s[x] != null && d128s[x].compareTo(d64s[x]) > 0;
                q8.put(d128GtD64).put("\ttrue\t");
                appendDouble(q8, d32s[x] == null ? Double.NaN : d32s[x].doubleValue());
                q8.put('\t');
                q8.put(d64s[x] == null ? "null" : Long.toString(d64s[x].longValue())).put('\t');
                if (d16s[x] != null) {
                    q8.put(d16s[x].setScale(3, RoundingMode.UNNECESSARY).toPlainString());
                }
                q8.put('\t');
                if (x > 3 && d32s[x] != null) {
                    q8.put(d32s[x].toPlainString());
                }
                q8.put('\n');
            }
            assertBatch("SELECT x, COALESCE(d128, 0::DECIMAL(38, 6)) c, COALESCE(d8, d8) e, NULLIF(d64, 3001.8750m) n, NULLIF(d16, d16) m,"
                            + " d128 > d64 g, d256 = d256 q, d32::DOUBLE f, d64::LONG o, d16::DECIMAL(10, 3) w, CASE WHEN x > 3 THEN d32 END k FROM operand_wide",
                    q8.toString(), null);
            // Query 9: intervals
            final StringSink q9 = new StringSink();
            q9.put("x\ts\te\tq\ti\n");
            for (int x = 1; x <= 12; x++) {
                final long ts = baseTs + (x - 1L) * 3_600_000_000L;
                q9.put(x).put('\t');
                MicrosTimestampDriver.INSTANCE.append(q9, ts);
                q9.put('\t');
                MicrosTimestampDriver.INSTANCE.append(q9, ts + x * 1_000_000L);
                q9.put("\ttrue\ttrue\n");
            }
            assertBatch("SELECT x, interval_start(interval(ts, dateadd('s', x::INT, ts))) s, interval_end(interval(ts, dateadd('s', x::INT, ts))) e,"
                            + " interval(ts, dateadd('h', 1, ts)) = interval(ts, dateadd('m', 60, ts)) q, ts IN interval(ts, ts) i FROM operand_wide",
                    q9.toString(), null);
            // Query 10: arrays
            final StringSink q10 = new StringSink();
            q10.put("x\te\ts\tt\tm\tn\tk\tr\n");
            for (int x = 1; x <= 12; x++) {
                final boolean aNull = x % 4 == 3;
                q10.put(x).put('\t');
                if (aNull) {
                    q10.put("null\tnull\tnull\tnull\t0\tnull\tnull\n");
                } else {
                    final double dx = x;
                    final String arr = "[" + dx + "," + (-dx) + "," + (dx * 0.5) + "]";
                    final String arr2 = "[" + (2.0 * dx) + "," + (-2.0 * dx) + "," + dx + "]";
                    q10.put(-dx).put("\t[").put(dx).put("]\t").put(dx * 0.5).put('\t').put(arr2).put("\t3\t")
                            .put(x > 2 ? arr : "null").put('\t').put(dx).put('\n');
                }
            }
            assertBatch("SELECT x, a[2] e, a[1:2] s, array_sum(a) t, a * 2 m, array_count(a) n, CASE WHEN x > 2 THEN a END k,"
                    + " array_sum(a * 2) r FROM operand_wide", q10.toString(), null);
            // Query 11: projection columns referencing earlier columns, filtered above
            final StringSink q11 = new StringSink();
            q11.put("x\tuu\tu2\tww\tw2\te\te2\taa\ta2\tgg\tg2\n");
            final BigDecimal ten = BigDecimal.TEN;
            for (int x = 1; x <= 12; x++) {
                final BigDecimal e = d128s[x] == null ? null : d128s[x].add(BigDecimal.ONE).setScale(6, RoundingMode.UNNECESSARY);
                final boolean aNull = x % 4 == 3;
                final boolean match = x == 3 || x == 2 || (e != null && e.compareTo(ten) > 0) || (!aNull && 2.0 * x > 20.0) || x == 1;
                if (!match) {
                    continue;
                }
                q11.put(x).put('\t');
                final StringSink uSink = new StringSink();
                new Uuid(x, x).toSink(uSink);
                q11.put(uSink).put('\t').put(uSink).put('\t');
                final StringSink wSink = new StringSink();
                Numbers.appendLong256(x, x, x, x, wSink);
                q11.put(wSink).put('\t').put(wSink).put('\t');
                final String eStr = e == null ? "" : e.toPlainString();
                q11.put(eStr).put('\t').put(eStr).put('\t');
                final String aStr = aNull ? "null" : "[" + (2.0 * x) + "," + (-2.0 * x) + "," + ((double) x) + "]";
                q11.put(aStr).put('\t').put(aStr).put('\t');
                final StringSink gSink = new StringSink();
                GeoHashes.appendCharsUnsafe(GeoHashes.fromCoordinatesDegUnsafe(x * 3.0, x * 7.0, 30), 6, gSink);
                q11.put(gSink).put('\t').put(gSink).put('\n');
            }
            assertBatch("SELECT * FROM (SELECT x, to_uuid(x, x) uu, uu u2, to_long256(x, x, x, x) ww, ww w2, d128 + 1 e, e e2, a * 2 aa, aa a2,"
                            + " make_geohash(x * 7.0, x * 3.0, 30) gg, gg g2 FROM operand_wide)"
                            + " WHERE u2 = to_uuid(3, 3) OR w2 = to_long256(2, 2, 2, 2) OR e2 > 10 OR a2[1] > 20 OR g2 = make_geohash(7.0, 3.0, 30)",
                    q11.toString(), null);
            // Query 12: window functions over decimal expressions
            final StringSink q12 = new StringSink();
            q12.put("x\ts\tf\n");
            BigDecimal runningSum = null;
            final BigDecimal[] firstByMod3 = new BigDecimal[3];
            for (int x = 1; x <= 12; x++) {
                if (x <= 3) {
                    firstByMod3[x % 3] = d128s[x] == null ? null : d128s[x].add(d128s[x]);
                }
                if (d64s[x] != null) {
                    final BigDecimal doubled = d64s[x].multiply(BigDecimal.valueOf(2));
                    runningSum = runningSum == null ? doubled : runningSum.add(doubled);
                }
                q12.put(x).put('\t');
                if (runningSum != null) {
                    q12.put(runningSum.setScale(4, RoundingMode.UNNECESSARY).toPlainString());
                }
                q12.put('\t');
                final BigDecimal f = firstByMod3[x % 3];
                if (f != null) {
                    q12.put(f.setScale(6, RoundingMode.UNNECESSARY).toPlainString());
                }
                q12.put('\n');
            }
            assertBatchUnordered("SELECT x, sum(d64 * 2) OVER (ORDER BY ts) s, first_value(d128 + d128) OVER (PARTITION BY x % 3 ORDER BY ts) f FROM operand_wide",
                    q12.toString());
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
            final StringSink expected = new StringSink();
            for (char column : "byscilfdmun".toCharArray()) {
                final StringBuilder sql = new StringBuilder("SELECT ");
                expected.clear();
                for (int t = 0; t < types.length; t++) {
                    if (t > 0) {
                        sql.append(',');
                        expected.put('\t');
                    }
                    sql.append(column).append("::").append(types[t]).append(" v").append(t);
                    expected.put('v').put(t);
                }
                expected.put('\n');
                for (int row = 0; row < fp.length; row++) {
                    final long v = ints[row % ints.length];
                    final long time = row == 0 ? Numbers.LONG_NULL : (row - 7L) * 1_001;
                    for (int t = 0; t < types.length; t++) {
                        if (t > 0) {
                            expected.put('\t');
                        }
                        appendPrimitiveCast(expected, column, types[t], row % 2 == 0, (byte) v, (short) v, (char) ('0' + row % 2), (int) v, v, (float) fp[row], fp[row], time);
                    }
                    expected.put('\n');
                }
                assertBatch(sql.append(" FROM pc").toString(), expected.toString(), null);
            }
            expected.clear();
            expected.put("cast\tcast1\n");
            for (int row = 0; row < fp.length; row++) {
                final long lv = ints[row % ints.length];
                final long c0 = MicrosTimestampDriver.INSTANCE.fromDate(lv);
                final long c1 = MicrosTimestampDriver.INSTANCE.from(lv, ColumnType.TIMESTAMP_NANO);
                expected.put(c0).put('\t').put(c1).put('\n');
            }
            assertBatch("SELECT l::date::timestamp::long, l::timestamp_ns::timestamp::long FROM pc", expected.toString(), null);
        });
    }

    @Test
    public void testPrimitiveCastsPreserveRequiredRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc_err (i INT, c CHAR, u TIMESTAMP, m DATE)");
            execute("INSERT INTO pc_err VALUES (1,'1',-1001,-1001),(2,'0',null,null),(3,'Ａ','2300-01-01','2300-01-01')");
            assertBatch("SELECT c::int, c::boolean, u::timestamp_ns, m::timestamp_ns FROM pc_err WHERE i < 3", """
                    cast\tcast1\tcast2\tcast3
                    1\ttrue\t1969-12-31T23:59:59.998999000Z\t1969-12-31T23:59:58.999000000Z
                    0\tfalse\t\t
                    """, null);
            assertBatch("SELECT i FROM pc_err WHERE i=3 OR c::boolean", "i\n1\n3\n", null);
            assertBatch("SELECT i FROM pc_err WHERE i<3 AND c::boolean", "i\n1\n", null);
            final long ts2300Micros = MicrosTimestampDriver.floor("2300-01-01");
            final long date2300Millis = MillisTimestampDriver.floor("2300-01-01");
            final String[][] cases = {
                    {"c::boolean", "1\ttrue\n2\tfalse\n", "inconvertible value: Ａ [CHAR -> BOOLEAN]"},
                    {"c::byte", "1\t1\n2\t0\n", "inconvertible value: Ａ [CHAR -> BYTE]"},
                    {"c::short", "1\t1\n2\t0\n", "inconvertible value: Ａ [CHAR -> SHORT]"},
                    {"c::int", "1\t1\n2\t0\n", "inconvertible value: Ａ [CHAR -> INT]"},
                    {"c::long", "1\t1\n2\t0\n", "inconvertible value: Ａ [CHAR -> LONG]"},
                    {"c::float4", "1\t1.0\n2\t0.0\n", "inconvertible value: Ａ [CHAR -> FLOAT]"},
                    {"c::double", "1\t1.0\n2\t0.0\n", "inconvertible value: Ａ [CHAR -> DOUBLE]"},
                    {"c::date", "1\t1970-01-01T00:00:00.001Z\n2\t1970-01-01T00:00:00.000Z\n", "inconvertible value: Ａ [CHAR -> DATE]"},
                    {"c::timestamp", "1\t1970-01-01T00:00:00.000001Z\n2\t1970-01-01T00:00:00.000000Z\n", "inconvertible value: Ａ [CHAR -> TIMESTAMP]"},
                    {"c::timestamp_ns", "1\t1970-01-01T00:00:00.000000001Z\n2\t1970-01-01T00:00:00.000000000Z\n", "inconvertible value: Ａ [CHAR -> TIMESTAMP_NS]"},
                    {"u::timestamp_ns", "1\t1969-12-31T23:59:59.998999000Z\n2\t\n", "inconvertible value: " + ts2300Micros + " [TIMESTAMP -> TIMESTAMP_NS]"},
                    {"m::timestamp_ns", "1\t1969-12-31T23:59:58.999000000Z\n2\t\n", "inconvertible value: " + date2300Millis + " [DATE -> TIMESTAMP_NS]"},
            };
            final StringSink actual = new StringSink();
            for (String[] c : cases) {
                final String expr = c[0];
                final String prefix = c[1];
                final String err = c[2];
                final String sql = "SELECT i, " + expr + " v FROM pc_err";
                assertBatch(sql + " LIMIT 2", "i\tv\n" + prefix, null);
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(sql)) {
                        printRowsBeforeError(factory, actual);
                        TestUtils.assertEquals(expr, prefix + "error: " + err + "\n", actual);
                    }
                });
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
            assertBatch("SELECT y=text, digits=y, s=digits, l=digits, u=c, n=c, c=d, s<c, name<c FROM pc_cmp", """
                    column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tcolumn7\tcolumn8
                    false\tfalse\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse\tfalse
                    false\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue
                    false\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse
                    true\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\tfalse
                    """, null);
            final boolean[] bCol = {true, false, true, false};
            final boolean[] tCol = {false, true, true, false};
            final byte[] yCol = {-1, 127, 0, 0};
            final byte[] zCol = {127, -1, 0, 0};
            final short[] sCol = {-32000, 1, 2, 0};
            final short[] hCol = {1, -32000, 2, 0};
            final char[] cCol = {'1', 'Ａ', '0', 0};
            final char[] aCol = {'Ａ', '0', '0', 0};
            final long[] lCol = {1, 9, 0, Numbers.LONG_NULL};
            final int[] iCol = {10, 12, Numbers.INT_NULL, Numbers.INT_NULL};
            final long[] dCol = {-1, 0, 1, Numbers.LONG_NULL};
            final long[] mCol = {0, 1, 1, Numbers.LONG_NULL};
            final long[] uCol = {-1, 0, 1, Numbers.LONG_NULL};
            final long[] nCol = {-1001, -1, 1000, Numbers.LONG_NULL};
            final int ip128 = Numbers.parseIPv4("128.0.0.1");
            final int[] xCol = {Numbers.parseIPv4("255.255.255.255"), Numbers.parseIPv4("127.0.0.1"), ip128, Numbers.IPv4_NULL};
            final int[] vCol = {Numbers.parseIPv4("127.0.0.1"), Numbers.parseIPv4("255.255.255.255"), ip128, Numbers.IPv4_NULL};
            bindVariableService.setStr("ip", "128.0.0.1");
            bindVariableService.setStr("tm", "1969-12-31T23:59:59.999999999Z");
            final StringSink expected = new StringSink();
            for (String op : new String[]{"=", "!=", "<>", "<", ">", "<=", ">="}) {
                final String[] pairs = {"y z", "s h", "c a", "d m", "u n", "n u", "d n", "x v", "v :ip",
                        ":ip x", "u :tm", ":tm u", "n :tm", "x '128.0.0.1'", "'128.0.0.1' x"};
                final StringBuilder sql = new StringBuilder("SELECT ");
                expected.clear();
                for (int j = 0; j < pairs.length; j++) {
                    final String[] cols = pairs[j].split(" ");
                    if (j > 0) {
                        sql.append(',');
                        expected.put('\t');
                    }
                    sql.append(cols[0]).append(op).append(cols[1]).append(" v").append(j);
                    expected.put('v').put(j);
                }
                expected.put('\n');
                for (int r = 0; r < 4; r++) {
                    final long uNs = uCol[r] == Numbers.LONG_NULL ? Numbers.LONG_NULL : uCol[r] * 1_000L;
                    final long dNs = dCol[r] == Numbers.LONG_NULL ? Numbers.LONG_NULL : dCol[r] * 1_000_000L;
                    final boolean[] rowVals = {
                            evalLongOp(yCol[r], zCol[r], op),
                            evalLongOp(sCol[r], hCol[r], op),
                            evalCharOp(cCol[r], aCol[r], op),
                            evalLongOp(dCol[r], mCol[r], op),
                            evalLongOp(uNs, nCol[r], op),
                            evalLongOp(nCol[r], uNs, op),
                            evalLongOp(dNs, nCol[r], op),
                            evalIPv4Op(xCol[r], vCol[r], op),
                            evalIPv4Op(vCol[r], ip128, op),
                            evalIPv4Op(ip128, xCol[r], op),
                            evalLongOp(uNs, -1L, op),
                            evalLongOp(-1L, uNs, op),
                            evalLongOp(nCol[r], -1L, op),
                            evalIPv4Op(xCol[r], ip128, op),
                            evalIPv4Op(ip128, xCol[r], op),
                    };
                    for (int j = 0; j < rowVals.length; j++) {
                        if (j > 0) {
                            expected.put('\t');
                        }
                        expected.put(rowVals[j]);
                    }
                    expected.put('\n');
                }
                assertBatch(sql.append(" FROM pc_cmp").toString(), expected.toString(), null);
            }
            for (String op : new String[]{"=", "!=", "<>"}) {
                final boolean ne = !"=".equals(op);
                expected.clear();
                expected.put("column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tcolumn7\tcolumn8\tcolumn9\tcolumn10\tcolumn11\n");
                for (int r = 0; r < 4; r++) {
                    final long cDigit = Math.min(9, Math.max(0, cCol[r] - '0'));
                    final boolean[] rowVals = {
                            ne != (bCol[r] == tCol[r]),
                            ne != bCol[r],
                            ne != (lCol[r] == cDigit),
                            ne != (iCol[r] == 10),
                            ne,
                            ne,
                            ne,
                            ne != (cCol[r] == 0),
                            ne != (xCol[r] == Numbers.IPv4_NULL),
                            ne != bCol[r],
                            ne != (lCol[r] == cDigit),
                            ne != (iCol[r] == 10),
                    };
                    for (int j = 0; j < rowVals.length; j++) {
                        if (j > 0) {
                            expected.put('\t');
                        }
                        expected.put(rowVals[j]);
                    }
                    expected.put('\n');
                }
                assertBatch("SELECT b" + op + "t, b" + op + "'T', l" + op + "c, i" + op + "'10', y" + op + "NULL, s" + op + "NULL, "
                                + "b" + op + "NULL, c" + op + "NULL, x" + op + "NULL, 'T'" + op + "b, c" + op + "l, '10'" + op + "i FROM pc_cmp",
                        expected.toString(), null);
            }
            assertBatch("SELECT x='128.0.0.1'::symbol, :ip::symbol>=x, x!=:ip::symbol FROM pc_cmp", """
                    column\tcolumn1\tcolumn2
                    false\tfalse\ttrue
                    false\ttrue\ttrue
                    true\ttrue\tfalse
                    false\tfalse\ttrue
                    """, null);
            assertBatch("SELECT x FROM pc_cmp WHERE NOT(x < v) AND (c >= a OR n = u)", "x\n128.0.0.1\n\n", null);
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
            final long[] tCol = {-1, 0, Numbers.LONG_NULL};
            final long[] nCol = {-1001, 0, Numbers.LONG_NULL};
            final long[] dCol = {-1, 0, Numbers.LONG_NULL};
            final int[] xCol = {Numbers.parseIPv4("255.255.255.255"), Numbers.IPv4_NULL, Numbers.parseIPv4("127.0.0.1")};
            final long ts1971Ns = NanosTimestampDriver.floor("1971");
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory batch = select(sql)) {
                    final StringSink expected = new StringSink();
                    for (String time : new String[]{null, "1969-12-31T23:59:59.999999999Z", "1970-01-01", "bad", "1971"}) {
                        bindVariableService.setStr(0, time);
                        for (String addr : new String[]{null, "128.0.0.1", "bad", "255.255.255.255"}) {
                            bindVariableService.setVarchar(1, addr == null ? null : new Utf8String(addr));
                            if ("bad".equals(time)) {
                                Assert.assertEquals("inconvertible value: `bad` [STRING -> TIMESTAMP]", failureOf(batch));
                            } else if ("bad".equals(addr)) {
                                Assert.assertEquals("invalid IPv4 format: bad", failureOf(batch));
                            } else {
                                final long targetNs = time == null ? Numbers.LONG_NULL
                                        : "1969-12-31T23:59:59.999999999Z".equals(time) ? -1L
                                          : "1970-01-01".equals(time) ? 0L : ts1971Ns;
                                final int targetIp = addr == null ? Numbers.IPv4_NULL : Numbers.parseIPv4(addr);
                                expected.clear();
                                expected.put("i\tcolumn\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\tcolumn6\tcolumn7\n");
                                for (int r = 0; r < 3; r++) {
                                    final long tNs = tCol[r] == Numbers.LONG_NULL ? Numbers.LONG_NULL : tCol[r] * 1_000L;
                                    final long dNs = dCol[r] == Numbers.LONG_NULL ? Numbers.LONG_NULL : dCol[r] * 1_000_000L;
                                    expected.put(r + 1)
                                            .put('\t').put(evalLongOp(tNs, targetNs, "="))
                                            .put('\t').put(evalLongOp(tNs, targetNs, "<="))
                                            .put('\t').put(evalLongOp(targetNs, tNs, ">="))
                                            .put('\t').put(evalLongOp(tNs, targetNs, ">"))
                                            .put('\t').put(evalLongOp(targetNs, tNs, "<"))
                                            .put('\t').put(evalLongOp(nCol[r], targetNs, "="))
                                            .put('\t').put(evalIPv4Op(xCol[r], targetIp, ">="))
                                            .put('\t').put(evalLongOp(dNs, targetNs, "="))
                                            .put('\n');
                                }
                                TestUtils.assertEquals(time + " / " + addr, expected, outcome(batch));
                            }
                        }
                    }
                }
            });
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 0);
            execute("CREATE TABLE pc_empty (n TIMESTAMP_NS)");
            final long ts2300 = MicrosTimestampDriver.floor("2300-01-01");
            final String overflowErr = "inconvertible value: " + ts2300 + " [TIMESTAMP -> TIMESTAMP_NS]";
            for (String op : new String[]{"=", "<"}) {
                for (String operand : new String[]{"$1", "dateadd('d',0,$1)"}) {
                    final String query = "SELECT n" + op + operand + " FROM pc_empty";
                    withQueryEngine(QueryEngine.BATCH, () -> {
                        try (RecordCursorFactory batch = select(query)) {
                            bindVariableService.setTimestamp(0, ts2300);
                            if ("=".equals(op)) {
                                Assert.assertEquals(query, overflowErr, failureOf(batch));
                            } else {
                                Assert.assertNull(query, failureOf(batch));
                            }
                            bindVariableService.setTimestamp(0, 0);
                            Assert.assertEquals("column\n", outcome(batch));
                        }
                    });
                }
            }
            execute("INSERT INTO pc_time VALUES (4,'2300-01-01',0,0,null)");
            final String[][] rowErrCases = {
                    {"t=n", "1\tfalse\n2\ttrue\n3\ttrue\n"},
                    {"n=t", "1\tfalse\n2\ttrue\n3\ttrue\n"},
                    {"n>=t", "1\tfalse\n2\ttrue\n3\ttrue\n"},
                    {"t>n", "1\ttrue\n2\tfalse\n3\tfalse\n"},
            };
            final StringSink actual = new StringSink();
            for (String[] c : rowErrCases) {
                final String expr = c[0];
                final String prefix = c[1];
                final String query = "SELECT i, " + expr + " v FROM pc_time";
                assertBatch(query + " LIMIT 3", "i\tv\n" + prefix, null);
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(query)) {
                        printRowsBeforeError(factory, actual);
                        TestUtils.assertEquals(expr, prefix + "error: " + overflowErr + "\n", actual);
                    }
                });
            }
        });
    }

    @Test
    public void testPrimitiveConditionalKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cond (i INT, l LONG, d DOUBLE, c CHAR, b BOOLEAN, t TIMESTAMP, n TIMESTAMP_NS, x IPV4, s VARCHAR)");
            execute("INSERT INTO cond VALUES (1,-2,1.25,'1',true,-1,-1001,'128.0.0.1','128.0.0.1'),"
                    + "(null,1,null,'2',false,null,1001,null,'255.255.255.255'),(3,null,2.5,null,true,1,null,'1.0.0.1',null)");
            assertBatch("SELECT nullif(i,1),nullif(l,i),nullif(d,l),nullif(c,'1'),nullif(x,s),"
                    + "coalesce(i,l,8),coalesce(d,i),coalesce(t,n),coalesce(x,s),"
                    + "case when b then t else n end,case when b then x else s end,case when i=1 then d when b then i else l end,"
                    + "case i when 1 then d when 3 then l else i end,case s when '128.0.0.1' then 7 else 8 end FROM cond", """
                    nullif\tnullif1\tnullif2\tnullif3\tnullif4\tcoalesce\tcoalesce1\tcoalesce2\tcoalesce3\tcase\tcase1\tcase2\tswitch\tswitch1
                    null\t-2\t1.25\t\t\t1\t1.25\t1969-12-31T23:59:59.999999000Z\t128.0.0.1\t1969-12-31T23:59:59.999999000Z\t128.0.0.1\t1.25\t1.25\t7
                    null\t1\tnull\t2\t\t1\tnull\t1970-01-01T00:00:00.000001001Z\t255.255.255.255\t1970-01-01T00:00:00.000001001Z\t255.255.255.255\t1.0\tnull\t8
                    3\tnull\t2.5\t\t1.0.0.1\t3\t2.5\t1970-01-01T00:00:00.000001000Z\t1.0.0.1\t1970-01-01T00:00:00.000001000Z\t1.0.0.1\t3.0\tnull\t8
                    """, null);
            assertBatch("SELECT case x when '1.0.0.1'::ipv4 then x else null end, "
                    + "case when b then s else 'missing' end, coalesce(s,'missing'), "
                    + "case s when '1.0.0.1' then 'matched' else s end FROM cond", """
                    switch\tcase\tcoalesce\tswitch1
                    \t128.0.0.1\t128.0.0.1\t128.0.0.1
                    \tmissing\t255.255.255.255\t255.255.255.255
                    1.0.0.1\t\tmissing\t
                    """, null);
            assertBatch("SELECT i FROM cond WHERE case when b then i in (1,3) else false end", "i\n1\n3\n", null);
            assertBatch("SELECT case when b then i else c::int end, coalesce(i,c::int),"
                    + "case i when 1 then 10 when 3 then 18 else c::int end FROM cond", """
                    case\tcoalesce\tswitch
                    1\t1\t10
                    2\t2\t2
                    3\t3\t18
                    """, null);
            final int[] iVals = {1, Numbers.INT_NULL, 3};
            final long[] lVals = {-2, 1, Numbers.LONG_NULL};
            final Rnd rnd = new Rnd(42, 7);
            final StringSink expectedRnd = new StringSink();
            expectedRnd.put("case\tnullif\trnd_long\n");
            for (int r = 0; r < 3; r++) {
                final int c0 = rnd.nextBoolean() ? rnd.nextInt() : iVals[r];
                final long r1 = rnd.nextLong();
                final long c1 = r1 == lVals[r] ? Numbers.LONG_NULL : r1;
                final long c2 = rnd.nextLong();
                expectedRnd.put(c0).put('\t').put(c1).put('\t').put(c2).put('\n');
            }
            assertBatchWithSeed("SELECT case when rnd_boolean() then rnd_int() else i end, nullif(rnd_long(),l), rnd_long() FROM cond",
                    42, 7, expectedRnd.toString());
        });
    }

    @Test
    public void testProjectedDecimalsOfFewerDigitsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::DECIMAL(2, 0) d8, (x / 8.0)::DECIMAL(9, 3) d32 FROM long_sequence(9))");
            // the engine computes the values with fewer digits than their type has
            final String[] exprs = {
                    "9::DECIMAL(2)", "9::DECIMAL(18, 4)", "1.5m::DECIMAL(38, 10)", "x::DECIMAL(4)", "d8 * d8", "d8 * d32", "(d8 * d32)::DECIMAL(18, 4)",
                    "d32::DECIMAL(18, 4)", "-d8", "CASE WHEN x > 2 THEN d8 ELSE 1m END"
            };
            final int[] scales = {0, 4, 10, 0, 0, 3, 4, 4, 0, 0};
            final BigDecimal[] d8 = new BigDecimal[9];
            final BigDecimal[] d32 = new BigDecimal[9];
            for (int i = 0; i < 9; i++) {
                final int x = i + 1;
                d8[i] = BigDecimal.valueOf(x);
                d32[i] = BigDecimal.valueOf(x * 125L, 3);
            }
            final StringSink expected = new StringSink();
            for (int e = 0; e < exprs.length; e++) {
                final String value = exprs[e];
                final int scale = scales[e];
                final BigDecimal[] vs = new BigDecimal[9];
                for (int i = 0; i < 9; i++) {
                    final int x = i + 1;
                    vs[i] = switch (e) {
                        case 0 -> BigDecimal.valueOf(9);
                        case 1 -> BigDecimal.valueOf(9).setScale(4);
                        case 2 -> new BigDecimal("1.5000000000");
                        case 3 -> BigDecimal.valueOf(x);
                        case 4 -> BigDecimal.valueOf((long) x * x);
                        case 5 -> d8[i].multiply(d32[i]).setScale(3);
                        case 6 -> d8[i].multiply(d32[i]).setScale(4);
                        case 7 -> d32[i].setScale(4);
                        case 8 -> d8[i].negate();
                        default -> x > 2 ? d8[i] : BigDecimal.ONE;
                    };
                }
                final String from = " FROM (SELECT x, " + value + " v FROM t)";
                // 0: SELECT v
                expected.clear();
                expected.put("v\n");
                for (BigDecimal v : vs) {
                    expected.put(v.toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT v" + from, expected.toString());
                // 1: SELECT v + 1m w
                expected.clear();
                expected.put("w\n");
                for (BigDecimal v : vs) {
                    expected.put(v.add(BigDecimal.ONE).setScale(scale).toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT v + 1m w" + from, expected.toString());
                // 2: SELECT v::DECIMAL(30, 10) w
                expected.clear();
                expected.put("w\n");
                for (BigDecimal v : vs) {
                    expected.put(v.setScale(10).toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT v::DECIMAL(30, 10) w" + from, expected.toString());
                // 3: SELECT v::STRING w
                expected.clear();
                expected.put("w\n");
                for (BigDecimal v : vs) {
                    expected.put(v.toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT v::STRING w" + from, expected.toString());
                // 4: SELECT x WHERE v > 1m
                expected.clear();
                expected.put("x\n");
                for (int i = 0; i < 9; i++) {
                    if (vs[i].compareTo(BigDecimal.ONE) > 0) {
                        expected.put(i + 1).put('\n');
                    }
                }
                assertBatchUnordered("SELECT x" + from + " WHERE v > 1m", expected.toString());
                // 5: SELECT v, sum(v) s, max(v) m
                final Map<BigDecimal, BigDecimal> sums = new LinkedHashMap<>();
                for (BigDecimal v : vs) {
                    sums.merge(v, v, BigDecimal::add);
                }
                expected.clear();
                expected.put("v\ts\tm\n");
                for (var entry : sums.entrySet()) {
                    final String ks = entry.getKey().toPlainString();
                    expected.put(ks).put('\t').put(entry.getValue().setScale(scale).toPlainString()).put('\t').put(ks).put('\n');
                }
                assertBatchUnordered("SELECT v, sum(v) s, max(v) m" + from, expected.toString());
                // 6: SELECT v UNION SELECT d32 FROM t
                final int unionScale = Math.max(scale, 3);
                final Set<BigDecimal> unionSet = new LinkedHashSet<>();
                for (BigDecimal v : vs) {
                    unionSet.add(v.setScale(unionScale));
                }
                for (BigDecimal d : d32) {
                    unionSet.add(d.setScale(unionScale));
                }
                expected.clear();
                expected.put("v\n");
                for (BigDecimal u : unionSet) {
                    expected.put(u.toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT v" + from + " UNION SELECT d32 FROM t", expected.toString());
                // 7: SELECT d8 FROM t UNION ALL SELECT v
                expected.clear();
                expected.put("d8\n");
                for (BigDecimal d : d8) {
                    expected.put(d.setScale(scale).toPlainString()).put('\n');
                }
                for (BigDecimal v : vs) {
                    expected.put(v.setScale(scale).toPlainString()).put('\n');
                }
                assertBatchUnordered("SELECT d8 FROM t UNION ALL SELECT v" + from, expected.toString());
                // 8: self-JOIN on l.v = z.v
                expected.clear();
                expected.put("x\tz\n");
                for (int i = 0; i < 9; i++) {
                    for (int j = 0; j < 9; j++) {
                        if (vs[i].compareTo(vs[j]) == 0) {
                            expected.put(i + 1).put('\t').put(j + 1).put('\n');
                        }
                    }
                }
                assertBatchUnordered("SELECT l.x, z.x z FROM (SELECT x, v" + from + ") l JOIN (SELECT x, v" + from + ") z ON l.v = z.v", expected.toString());
                // 9: SELECT v, x ORDER BY v DESC, x
                final Integer[] ord = {0, 1, 2, 3, 4, 5, 6, 7, 8};
                Arrays.sort(ord, (a, b) -> {
                    int cmp = vs[b].compareTo(vs[a]);
                    return cmp != 0 ? cmp : Integer.compare(a, b);
                });
                expected.clear();
                expected.put("v\tx\n");
                for (int idx : ord) {
                    expected.put(vs[idx].toPlainString()).put('\t').put(idx + 1).put('\n');
                }
                assertBatch("SELECT v, x" + from + " ORDER BY v DESC, x", expected.toString(), null);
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
            final int n = 5_000;
            final int[] aCol = new int[n];
            final String[] vCol = new String[n];
            final String[] sCol = new String[n];
            final String[] arrStr = new String[n];
            final double[] arrFirst = new double[n];
            final long[] tsCol = new long[n];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory f = select("SELECT a, v, s, arr, ts FROM t"); RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    final int arrType = f.getMetadata().getColumnType(3);
                    final StringSink arrSink = new StringSink();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        aCol[idx] = rec.getInt(0);
                        final Utf8Sequence v = rec.getVarcharA(1);
                        vCol[idx] = v != null ? v.toString() : null;
                        final CharSequence sym = rec.getSymA(2);
                        sCol[idx] = sym != null ? sym.toString() : null;
                        final ArrayView arr = rec.getArray(3, arrType);
                        arrSink.clear();
                        ArrayTypeDriver.arrayToJson(arr, arrSink, NoopArrayWriteState.INSTANCE);
                        arrStr[idx] = arrSink.toString();
                        arrFirst[idx] = !arr.isNull() && arr.getDimLen(0) > 0 ? arr.getDouble(0) : Double.NaN;
                        tsCol[idx] = rec.getTimestamp(4);
                        idx++;
                    }
                    Assert.assertEquals(n, idx);
                }
            });
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                final StringSink expected = new StringSink();
                final StringSink tmp = new StringSink();
                // 0: SELECT a + 1 AS b, b * 2 AS c, ts FROM t
                expected.put("b\tc\tts\n");
                for (int i = 0; i < n; i++) {
                    final int b = aCol[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aCol[i] + 1;
                    final int c = b == Numbers.INT_NULL ? Numbers.INT_NULL : b * 2;
                    expected.put(b).put('\t').put(c).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                    expected.put('\n');
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS c, ts FROM t", expected.toString(), "ts");
                // 1: SELECT a, a + 1 AS b, b + 2 AS c, c + 4 AS d FROM t
                expected.clear();
                expected.put("a\tb\tc\td\n");
                for (int i = 0; i < n; i++) {
                    final int a = aCol[i];
                    final int b = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                    final int c = b == Numbers.INT_NULL ? Numbers.INT_NULL : b + 2;
                    final int d = c == Numbers.INT_NULL ? Numbers.INT_NULL : c + 4;
                    expected.put(a).put('\t').put(b).put('\t').put(c).put('\t').put(d).put('\n');
                }
                assertBatch("SELECT a, a + 1 AS b, b + 2 AS c, c + 4 AS d FROM t", expected.toString(), null);
                // 2: SELECT a + 1 AS x, a + 2 AS y, x + y AS z FROM t
                expected.clear();
                expected.put("x\ty\tz\n");
                for (int i = 0; i < n; i++) {
                    final int a = aCol[i];
                    final int x = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                    final int y = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 2;
                    final int z = a == Numbers.INT_NULL ? Numbers.INT_NULL : x + y;
                    expected.put(x).put('\t').put(y).put('\t').put(z).put('\n');
                }
                assertBatch("SELECT a + 1 AS x, a + 2 AS y, x + y AS z FROM t", expected.toString(), null);
                // 3: SELECT a * 2 AS k, k FROM t
                expected.clear();
                expected.put("k\tk1\n");
                for (int i = 0; i < n; i++) {
                    final int k = aCol[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aCol[i] * 2;
                    expected.put(k).put('\t').put(k).put('\n');
                }
                assertBatch("SELECT a * 2 AS k, k FROM t", expected.toString(), null);
                // 4: SELECT a + 1 AS b, b * 2 AS a FROM t
                expected.clear();
                expected.put("b\ta\n");
                for (int i = 0; i < n; i++) {
                    final int b = aCol[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aCol[i] + 1;
                    final int c = b == Numbers.INT_NULL ? Numbers.INT_NULL : b * 2;
                    expected.put(b).put('\t').put(c).put('\n');
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS a FROM t", expected.toString(), null);
                // 5: SELECT upper(v) AS u, u || '_' || u AS w FROM t
                expected.clear();
                expected.put("u\tw\n");
                for (int i = 0; i < n; i++) {
                    if (vCol[i] == null) {
                        expected.put("\t_\n");
                    } else {
                        tmp.clear();
                        Chars.toUpperCase(vCol[i], tmp);
                        expected.put(tmp).put('\t').put(tmp).put('_').put(tmp).put('\n');
                    }
                }
                assertBatch("SELECT upper(v) AS u, u || '_' || u AS w FROM t", expected.toString(), null);
                // 6: SELECT concat(s, '!')::SYMBOL AS u, u || '?' AS w, s FROM t
                expected.clear();
                expected.put("u\tw\ts\n");
                for (int i = 0; i < n; i++) {
                    final String u = (sCol[i] == null ? "" : sCol[i]) + "!";
                    expected.put(u).put('\t').put(u).put("?\t").put(sCol[i] == null ? "" : sCol[i]).put('\n');
                }
                assertBatch("SELECT concat(s, '!')::SYMBOL AS u, u || '?' AS w, s FROM t", expected.toString(), null);
                // 7: SELECT arr, arr[1] AS f, f * 2 AS d FROM t
                expected.clear();
                expected.put("arr\tf\td\n");
                for (int i = 0; i < n; i++) {
                    expected.put(arrStr[i]).put('\t');
                    appendDouble(expected, arrFirst[i]);
                    expected.put('\t');
                    appendDouble(expected, arrFirst[i] * 2.0);
                    expected.put('\n');
                }
                assertBatch("SELECT arr, arr[1] AS f, f * 2 AS d FROM t", expected.toString(), null);
                // 8: SELECT dc * 2 AS d2, d2 + dc AS d3 FROM t
                expected.clear();
                expected.put("d2\td3\n");
                for (int i = 1; i <= n; i++) {
                    final BigDecimal dc = BigDecimal.valueOf(i * 150L, 2);
                    final BigDecimal d2 = dc.multiply(BigDecimal.valueOf(2));
                    final BigDecimal d3 = d2.add(dc);
                    expected.put(d2.toPlainString()).put('\t').put(d3.toPlainString()).put('\n');
                }
                assertBatch("SELECT dc * 2 AS d2, d2 + dc AS d3 FROM t", expected.toString(), null);
                // 9: SELECT sum(c) s, count() n FROM (SELECT a + 1 AS b, b * 2 AS c FROM t)
                long sumC = 0;
                for (int i = 0; i < n; i++) {
                    if (aCol[i] != Numbers.INT_NULL) {
                        sumC += (aCol[i] + 1L) * 2L;
                    }
                }
                assertBatch("SELECT sum(c) s, count() n FROM (SELECT a + 1 AS b, b * 2 AS c FROM t)", "s\tn\n" + sumC + "\t5000\n", null);
                // 10: SELECT * FROM (SELECT a + 1 AS b, b * 2 AS c, ts FROM t) WHERE c > 100
                expected.clear();
                expected.put("b\tc\tts\n");
                for (int i = 0; i < n; i++) {
                    if (aCol[i] != Numbers.INT_NULL) {
                        final int b = aCol[i] + 1;
                        final int c = b * 2;
                        if (c > 100) {
                            expected.put(b).put('\t').put(c).put('\t');
                            MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                            expected.put('\n');
                        }
                    }
                }
                assertBatch("SELECT * FROM (SELECT a + 1 AS b, b * 2 AS c, ts FROM t) WHERE c > 100", expected.toString(), "ts");
                // 11: SELECT a + 1 AS b, b * 2 AS c FROM t ORDER BY c DESC, b LIMIT 5
                expected.clear();
                expected.put("b\tc\n");
                int taken = 0;
                for (int i = n - 1; i >= 0 && taken < 5; i--) {
                    if (aCol[i] != Numbers.INT_NULL) {
                        final int b = aCol[i] + 1;
                        expected.put(b).put('\t').put(b * 2).put('\n');
                        taken++;
                    }
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t ORDER BY c DESC, b LIMIT 5", expected.toString(), null);
                // 12: SELECT a + 1 AS b, b * 2 AS c FROM t LIMIT -3
                expected.clear();
                expected.put("b\tc\n");
                for (int i = n - 3; i < n; i++) {
                    final int b = aCol[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aCol[i] + 1;
                    final int c = b == Numbers.INT_NULL ? Numbers.INT_NULL : b * 2;
                    expected.put(b).put('\t').put(c).put('\n');
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t LIMIT -3", expected.toString(), null);
                // 13: SELECT a + 1 AS b, b * 2 AS c FROM t WHERE s = 'p' AND a > 4_000
                expected.clear();
                expected.put("b\tc\n");
                for (int i = 0; i < n; i++) {
                    if ("p".equals(sCol[i]) && aCol[i] != Numbers.INT_NULL && aCol[i] > 4_000) {
                        final int b = aCol[i] + 1;
                        expected.put(b).put('\t').put(b * 2).put('\n');
                    }
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t WHERE s = 'p' AND a > 4_000", expected.toString(), null);
                // 14: WHERE a = 1
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t WHERE a = 1", "b\tc\n2\t4\n", null);
                // 15: WHERE a < 0
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t WHERE a < 0", "b\tc\n", null);
                // 16: UNION ALL
                expected.clear();
                expected.put("b\tc\n");
                for (int i = 0; i < n; i++) {
                    final int b = aCol[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aCol[i] + 1;
                    final int c = b == Numbers.INT_NULL ? Numbers.INT_NULL : b * 2;
                    expected.put(b).put('\t').put(c).put('\n');
                }
                for (int i = 0; i < n; i++) {
                    if (aCol[i] != Numbers.INT_NULL && aCol[i] < 10) {
                        expected.put(aCol[i]).put('\t').put(aCol[i]).put('\n');
                    }
                }
                assertBatch("SELECT a + 1 AS b, b * 2 AS c FROM t UNION ALL SELECT a, a FROM t WHERE a < 10", expected.toString(), null);
                // 17: JOIN
                expected.clear();
                expected.put("b\tc\n");
                for (int i = 0; i < n; i++) {
                    if (aCol[i] != Numbers.INT_NULL && aCol[i] < 100) {
                        final int b = aCol[i] + 1;
                        expected.put(b).put('\t').put(b * 2).put('\n');
                    }
                }
                assertBatch("SELECT l.b, r.c FROM (SELECT a + 1 AS b FROM t WHERE a < 100) l JOIN (SELECT a AS k, k + 1 AS b2, b2 * 2 AS c FROM t) r ON l.b = r.b2",
                        expected.toString(), null);
                // 18: GROUP BY b ORDER BY b
                final int[] bCounts = new int[4];
                for (int i = 0; i < n; i++) {
                    if (aCol[i] == Numbers.INT_NULL) {
                        bCounts[0]++;
                    } else {
                        bCounts[(aCol[i] % 3) + 1]++;
                    }
                }
                assertBatch("SELECT b, count() n FROM (SELECT a % 3 AS m, m + 1 AS b FROM t) ORDER BY b",
                        "b\tn\nnull\t" + bCounts[0] + "\n1\t" + bCounts[1] + "\n2\t" + bCounts[2] + "\n3\t" + bCounts[3] + "\n", null);
                // 19: WINDOW
                expected.clear();
                expected.put("b\trn\n");
                final long[] rn = new long[4];
                for (int i = 0; i < n; i++) {
                    if (aCol[i] == Numbers.INT_NULL) {
                        expected.put("null\t").put(++rn[0]).put('\n');
                    } else {
                        final int b = (aCol[i] % 3) + 1;
                        expected.put(b).put('\t').put(++rn[b]).put('\n');
                    }
                }
                assertBatch("SELECT b, row_number() OVER (PARTITION BY b ORDER BY ts) rn FROM (SELECT a % 3 AS m, m + 1 AS b, ts FROM t)",
                        expected.toString(), null);
                // 20: CTE
                expected.clear();
                expected.put("c\n");
                for (int i = 0; i < n; i++) {
                    if (aCol[i] != Numbers.INT_NULL && aCol[i] + 1 < 20) {
                        expected.put((aCol[i] + 1) * 2).put('\n');
                    }
                }
                assertBatch("WITH r AS (SELECT a + 1 AS b, b * 2 AS c FROM t) SELECT c FROM r WHERE b < 20", expected.toString(), null);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            final long[][] bindPairs = {{1, 2}, {-5, 3}, {Numbers.LONG_NULL, 1}};
            bindVariableService.clear();
            bindVariableService.setLong(0, bindPairs[0][0]);
            bindVariableService.setLong(1, bindPairs[0][1]);
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT $1 + a AS b, b * $2 AS c FROM t")) {
                    final StringSink expected = new StringSink();
                    for (long[] pair : bindPairs) {
                        bindVariableService.setLong(0, pair[0]);
                        bindVariableService.setLong(1, pair[1]);
                        expected.clear();
                        expected.put("b\tc\n");
                        for (int i = 0; i < n; i++) {
                            final long b = pair[0] == Numbers.LONG_NULL || aCol[i] == Numbers.INT_NULL ? Numbers.LONG_NULL : pair[0] + aCol[i];
                            final long c = b == Numbers.LONG_NULL || pair[1] == Numbers.LONG_NULL ? Numbers.LONG_NULL : b * pair[1];
                            expected.put(b).put('\t').put(c).put('\n');
                        }
                        assertFactory(expected, factory);
                    }
                }
            });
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
            final StringSink expected = new StringSink();
            expected.put("b\tc\tw\tww\n");
            for (long x = 1; x <= 300_000; x++) {
                if (x % 7 != 0) {
                    final long b = x + 1;
                    expected.put(b).put('\t').put(b * 2).put('\t').put(x).put("!\t").put(x).put('!').put(x).put("!\n");
                }
            }
            final String sql1 = "SELECT x + 1 AS b, b * 2 AS c, v || '!' AS w, w || w AS ww FROM big WHERE x % 7 <> 0";
            TestUtils.assertEquals(sortedRows(expected), sortedRows(printRows(compiler, context, sql1, QueryEngine.BATCH)));
            expected.clear();
            expected.put("i\tb\n");
            for (long x = 1; x <= 300_000; x++) {
                if (x % 3 != 0) {
                    expected.put("('1970-01-01T00:00:00.000Z', '");
                    expected.put(MicrosTimestampDriver.INSTANCE.toMSecString(x));
                    expected.put("')\t").put(x != 7).put('\n');
                }
            }
            final String sql2 = "SELECT interval(0, x) i, i <> interval(0, 7) b FROM big WHERE x % 3 <> 0";
            TestUtils.assertEquals(sortedRows(expected), sortedRows(printRows(compiler, context, sql2, QueryEngine.BATCH)));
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
            final int[] lKeys = {-4, 2, 3, 4_096, 4_097, 4_098, 9_999, 10_000, 20_000, 39_998, 40_000, 40_002, 7, 8, 1, 0};
            final Set<Integer> lKeySet = new HashSet<>();
            for (int k : lKeys) {
                lKeySet.add(k);
            }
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
            final String rAll = printRows(compiler, context, "SELECT * FROM r", QueryEngine.BATCH);
            final String[] rLines = rAll.split("\n");
            final String rHeader = rLines[0];
            final String[] rRows = new String[20_000];
            for (int i = 0; i < 20_000; i++) {
                rRows[i] = rLines[i + 1];
            }
            // 23 columns of r when NULL-extended: id(null), bo(false), bt(0), sh(0), ch(""), lg(null), f(null), d(null),
            // 13 empty columns (dt..dc2), arr(null), ts("")
            final String nullR = "null\tfalse\t0\t0\t\tnull\tnull\tnull" + "\t".repeat(14) + "null\t";
            final String on = " ON c.id >= l.k AND c.id < l.k + 1";
            final String[] copies = {"r", "(SELECT * FROM r WHERE id % 3 <> 1)", "(SELECT * FROM r LIMIT 19_000)"};
            final StringSink expected = new StringSink();
            // the frames of the table, those a filter selects, and a copy of a pipeline
            for (int ci = 0; ci < copies.length; ci++) {
                final String copy = copies[ci];
                final Map<Integer, String> copyById = new HashMap<>();
                final ObjList<String> copyRows = new ObjList<>();
                final int limit = ci == 2 ? 19_000 : 20_000;
                for (int i = 0; i < limit; i++) {
                    final int id = (i + 1) * 2;
                    if (ci == 1 && id % 3 == 1) {
                        continue;
                    }
                    copyById.put(id, rRows[i]);
                    copyRows.add(rRows[i]);
                }
                final String[] sqls = {
                        "SELECT l.k, c.* FROM l LEFT JOIN " + copy + " c" + on,
                        "SELECT l.k, c.* FROM l FULL JOIN " + copy + " c" + on,
                        "SELECT c.*, l.k FROM " + copy + " c RIGHT JOIN l" + on
                };
                for (int ji = 0; ji < sqls.length; ji++) {
                    final String sql = sqls[ji];
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertRowAccessBlockJoin(compiler, context, sql);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    expected.clear();
                    if (ji == 2) {
                        expected.put(rHeader).put("\tk\n");
                        for (int k : lKeys) {
                            expected.put(copyById.getOrDefault(k, nullR)).put('\t').put(k).put('\n');
                        }
                    } else {
                        expected.put("k\t").put(rHeader).put('\n');
                        for (int k : lKeys) {
                            expected.put(k).put('\t').put(copyById.getOrDefault(k, nullR)).put('\n');
                        }
                        if (ji == 1) {
                            for (int i = 0, sz = copyRows.size(); i < sz; i++) {
                                final String row = copyRows.getQuick(i);
                                final int id = Integer.parseInt(row.substring(0, row.indexOf('\t')));
                                if (!lKeySet.contains(id)) {
                                    expected.put("null\t").put(row).put('\n');
                                }
                            }
                        }
                    }
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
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
        // an operator that fails on a row first delivers the rows before it, so LIMIT that stops before the row succeeds
        assertMemoryLeak(() -> {
            final String castAt = "(CASE WHEN x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::TIMESTAMP::TIMESTAMP_NS";
            final String dateCastAt = "(CASE WHEN x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::DATE::TIMESTAMP_NS";
            // reads the order-sensitive r, which is always true, so the filter cannot move below it
            final String rCastAt = "(CASE WHEN r AND x = %d THEN '2300-01-01' ELSE '2024-01-01' END)::TIMESTAMP::TIMESTAMP_NS";
            final String ts2024 = "2024-01-01T00:00:00.000000000Z";
            final StringSink dblSink = new StringSink();
            dblSink.put((double) NanosTimestampDriver.floor("2024-01-01"));
            final String ts2024Double = dblSink.toString();
            final String tsErr = "error: inconvertible value: " + MicrosTimestampDriver.floor("2300-01-01") + " [TIMESTAMP -> TIMESTAMP_NS]\n";
            final String dateErr = "error: inconvertible value: " + MillisTimestampDriver.floor("2300-01-01") + " [DATE -> TIMESTAMP_NS]\n";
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
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                expected.clear();
                switch (q) {
                    case 0 -> {
                        for (int x = 1; x < 70; x++) expected.put(x).put('\t').put(ts2024).put('\n');
                        expected.put(tsErr);
                    }
                    case 1 -> {
                        for (int x = 1; x < 2_100; x++) expected.put(x).put('\t').put(ts2024).put('\n');
                        expected.put(tsErr);
                    }
                    case 2, 4, 10, 12, 18 -> expected.put(tsErr);
                    case 3 -> {
                        for (int x = 1; x < 130; x++) expected.put(x).put('\n');
                        expected.put(tsErr);
                    }
                    case 5 -> {
                        for (int x = 121; x < 130; x++) expected.put(x).put('\n');
                        expected.put(tsErr);
                    }
                    case 6 -> {
                        for (int x = 1; x < 5; x++) expected.put(ts2024).put('\t').put(ts2024).put('\n');
                        expected.put(dateErr);
                    }
                    case 7, 8, 14 -> {
                        for (int x = 1; x < 5; x++) expected.put(ts2024).put('\t').put(ts2024).put('\n');
                        expected.put(tsErr);
                    }
                    case 9 -> {
                        for (int x = 1; x < 70; x++) expected.put(x).put("\ttrue\t").put(ts2024).put('\n');
                        expected.put(tsErr);
                    }
                    case 11 -> {
                        for (int x = 1; x < 7; x++) expected.put(x).put("\ttrue\n");
                        expected.put(tsErr);
                    }
                    case 13 -> {
                        for (int x = 1; x < 70; x++)
                            expected.put(x).put('\t').put(ts2024).put('\t').put(ts2024).put('\n');
                        expected.put(tsErr);
                    }
                    case 15 -> {
                        for (int x = 1; x < 70; x++) expected.put(x).put('\t').put(ts2024).put('\n');
                    }
                    case 16 -> {
                        for (int x = 1; x < 130; x++) expected.put(x).put('\n');
                    }
                    case 17 -> {
                        for (int x = 1; x < 70; x++) expected.put(ts2024Double).put('\n');
                        expected.put(tsErr);
                    }
                    case 19 -> {
                        for (int x = 1; x < 70; x++) expected.put(ts2024Double).put('\n');
                    }
                    default -> throw new AssertionError();
                }
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(sql)) {
                        printRowsBeforeError(factory, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                        // the operator raises the error once, and a new execution runs again
                        printRowsBeforeError(factory, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                });
            }
        });
    }

    @Test
    public void testRuntimeIntervals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expected = new StringSink();
            bindVariableService.clear();
            for (String bound : new String[]{"2024-01-02T05:30:00.000000Z", "2024-01-05", "2030-01-01", "1970-01-01"}) {
                final long b = MicrosTimestampDriver.floor(bound);
                bindVariableService.setTimestamp(0, b);
                expected.clear();
                expected.put("a\tts\n");
                for (int a = 1; a <= 200; a++) {
                    final long ts = baseTs + (a - 1L) * 3_600_000_000L;
                    if (ts > b) {
                        expected.put(a).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expected, ts);
                        expected.put('\n');
                    }
                }
                assertBatch("SELECT a, ts FROM t WHERE ts > $1", expected.toString(), "ts");
                expected.clear();
                expected.put("a\tts\n");
                int count = 0;
                for (int a = 1; a <= 200 && count < 5; a++) {
                    final long ts = baseTs + (a - 1L) * 3_600_000_000L;
                    if (ts > b && a % 3 == 0) {
                        expected.put(a).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expected, ts);
                        expected.put('\n');
                        count++;
                    }
                }
                assertBatch("SELECT a, ts FROM t WHERE ts > $1 AND a % 3 = 0 LIMIT 5", expected.toString(), "ts");
                final long bHi = b + 2 * Micros.DAY_MICROS;
                expected.clear();
                expected.put("a\tts\n");
                for (int a = 1; a <= 200; a++) {
                    final long ts = baseTs + (a - 1L) * 3_600_000_000L;
                    if (ts >= b && ts <= bHi) {
                        expected.put(a).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expected, ts);
                        expected.put('\n');
                    }
                }
                assertBatch("SELECT a, ts FROM t WHERE ts BETWEEN $1 AND dateadd('d', 2, $1)", expected.toString(), "ts");
            }
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            assertBatch("SELECT a, ts FROM t WHERE ts > $1", "a\tts\n", "ts");
            final long nowTs = MicrosTimestampDriver.floor("2024-01-06T12:00:00.000000Z");
            setCurrentMicros(nowTs);
            final long twoDaysAgo = nowTs - 2 * Micros.DAY_MICROS;
            expected.clear();
            expected.put("a\tts\n");
            for (int a = 1; a <= 200; a++) {
                final long ts = baseTs + (a - 1L) * 3_600_000_000L;
                if (ts > twoDaysAgo) {
                    expected.put(a).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(expected, ts);
                    expected.put('\n');
                }
            }
            assertBatch("SELECT a, ts FROM t WHERE ts > dateadd('d', -2, now())", expected.toString(), "ts");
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
            withQueryEngine(QueryEngine.BATCH, () -> {
                execute("INSERT INTO u SELECT ts, a * 10, s FROM t WHERE a > 1");
                execute("CREATE TABLE w AS (SELECT ts, a, s FROM t WHERE s = 'x') TIMESTAMP(ts) PARTITION BY DAY");
            });
            assertBatch("SELECT * FROM u UNION ALL SELECT * FROM w", """
                    ts\ta\ts
                    2024-01-02T00:00:00.000000Z\t20\ty
                    2024-01-01T00:00:00.000000Z\t1\tx
                    """, null);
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
            withQueryEngine(QueryEngine.BATCH, () -> {
                for (String sql : new String[]{"SHOW CREATE DATABASE", "SHOW CREATE DATABASE INCLUDE (MATERIALIZED_VIEWS)"}) {
                    final StringSink batch = new StringSink();
                    printSql(sql, batch);
                    final String text = batch.toString();
                    final int posABase = text.indexOf("CREATE TABLE 'a_base'");
                    final int posBase = text.indexOf("CREATE TABLE 'base'");
                    final int posZJoin = text.indexOf("CREATE TABLE 'z_join'");
                    final int posBMv = text.indexOf("CREATE MATERIALIZED VIEW 'b_mv'");
                    final int posMMv = text.indexOf("CREATE MATERIALIZED VIEW 'm_mv'");
                    Assert.assertTrue(sql, posBMv >= 0 && posBMv < posMMv);
                    if ("SHOW CREATE DATABASE".equals(sql)) {
                        Assert.assertTrue(sql, posABase >= 0 && posABase < posMMv);
                        Assert.assertTrue(sql, posBase >= 0 && posBase < posBMv);
                        Assert.assertTrue(sql, posZJoin >= 0 && posZJoin < posMMv);
                        final int posAView = text.indexOf("CREATE VIEW 'a_view'");
                        Assert.assertTrue(sql, posAView > posBMv);
                    } else {
                        Assert.assertEquals(sql, -1, posABase);
                        Assert.assertEquals(sql, -1, posBase);
                        Assert.assertEquals(sql, -1, posZJoin);
                        Assert.assertEquals(sql, -1, text.indexOf("CREATE VIEW 'a_view'"));
                    }
                    final StringSink rerun = new StringSink();
                    printSql(sql, rerun);
                    TestUtils.assertEquals(sql, batch, rerun);
                }
            });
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
                    Assert.assertTrue(wake / 1_000 >= earliestWake);
                    Assert.assertFalse(cursor.hasNext());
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
            final String[] tSym = new String[3_000];
            final String[] uSym = new String[40];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory f = select("SELECT s FROM t"); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record rec = c.getRecord();
                    int idx = 0;
                    while (c.hasNext()) {
                        final CharSequence sym = rec.getSymA(0);
                        tSym[idx++] = sym != null ? sym.toString() : null;
                    }
                    Assert.assertEquals(3_000, idx);
                }
                try (RecordCursorFactory f = select("SELECT s FROM u"); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record rec = c.getRecord();
                    int idx = 0;
                    while (c.hasNext()) {
                        final CharSequence sym = rec.getSymA(0);
                        uSym[idx++] = sym != null ? sym.toString() : null;
                    }
                    Assert.assertEquals(40, idx);
                }
            });
            final Set<String> uSymsGt100 = new HashSet<>();
            final Set<String> uSymsLt50 = new HashSet<>();
            final Set<String> uSymsAll = new HashSet<>();
            for (int i = 0; i < 40; i++) {
                final int ua = (i + 1) * 7;
                uSymsAll.add(uSym[i]);
                if (ua > 100) {
                    uSymsGt100.add(uSym[i]);
                }
                if (ua < 50) {
                    uSymsLt50.add(uSym[i]);
                }
            }
            final StringSink expected = new StringSink();
            // 0: SELECT a FROM t WHERE a > (SELECT max(a) FROM u)  [max(u.a) = 280]
            expected.put("a\n");
            for (int a = 281; a <= 3_000; a++) {
                expected.put(a).put('\n');
            }
            assertBatch("SELECT a FROM t WHERE a > (SELECT max(a) FROM u)", expected.toString(), null);
            // 1: SELECT a, a > (SELECT avg(a) FROM u) k FROM t  [avg(u.a) = 143.5]
            expected.clear();
            expected.put("a\tk\n");
            for (int a = 1; a <= 3_000; a++) {
                expected.put(a).put('\t').put(a > 143.5).put('\n');
            }
            assertBatch("SELECT a, a > (SELECT avg(a) FROM u) k FROM t", expected.toString(), null);
            // 2: SELECT a > (SELECT max(a) FROM u) k, count() c FROM t ORDER BY k
            assertBatch("SELECT a > (SELECT max(a) FROM u) k, count() c FROM t ORDER BY k", "k\tc\nfalse\t280\ntrue\t2720\n", null);
            // 3: SELECT a, s FROM t WHERE s IN (SELECT s FROM u WHERE a > 100)
            expected.clear();
            expected.put("a\ts\n");
            for (int i = 0; i < 3_000; i++) {
                if (uSymsGt100.contains(tSym[i])) {
                    expected.put(i + 1).put('\t').put(tSym[i] == null ? "" : tSym[i]).put('\n');
                }
            }
            assertBatch("SELECT a, s FROM t WHERE s IN (SELECT s FROM u WHERE a > 100)", expected.toString(), null);
            // 4: SELECT a, s FROM t WHERE s NOT IN (SELECT s FROM u WHERE a < 50) AND a < 300
            expected.clear();
            expected.put("a\ts\n");
            for (int i = 0; i < 299; i++) {
                if (!uSymsLt50.contains(tSym[i])) {
                    expected.put(i + 1).put('\t').put(tSym[i] == null ? "" : tSym[i]).put('\n');
                }
            }
            assertBatch("SELECT a, s FROM t WHERE s NOT IN (SELECT s FROM u WHERE a < 50) AND a < 300", expected.toString(), null);
            // 5: SELECT a FROM t WHERE a > (SELECT max(a) FROM u WHERE a < (SELECT avg(a) FROM t))  [avg(t.a) = 1500.5 -> max = 280]
            expected.clear();
            expected.put("a\n");
            for (int a = 281; a <= 3_000; a++) {
                expected.put(a).put('\n');
            }
            assertBatch("SELECT a FROM t WHERE a > (SELECT max(a) FROM u WHERE a < (SELECT avg(a) FROM t))", expected.toString(), null);
            // 6: SELECT a FROM t WHERE a > (SELECT a FROM u WHERE a > 1_000)  [subquery empty -> NULL]
            assertBatch("SELECT a FROM t WHERE a > (SELECT a FROM u WHERE a > 1_000)", "a\n", null);
            // 7: SELECT a, b FROM t WHERE b > (SELECT min(a) FROM u) AND a % 7 = 0 ORDER BY ts DESC LIMIT 20  [min(u.a) = 7]
            expected.clear();
            expected.put("a\tb\n");
            int taken = 0;
            for (int a = 3_000; a >= 1 && taken < 20; a--) {
                if (a * 0.5 > 7 && a % 7 == 0) {
                    expected.put(a).put('\t').put(a * 0.5).put('\n');
                    taken++;
                }
            }
            assertBatch("SELECT a, b FROM t WHERE b > (SELECT min(a) FROM u) AND a % 7 = 0 ORDER BY ts DESC LIMIT 20", expected.toString(), null);
            // 8: SELECT a, sum(CASE WHEN s IN (SELECT s FROM u) THEN a END) OVER () w FROM t
            double totalIn = 0;
            int totalInCnt = 0;
            for (int i = 0; i < 3_000; i++) {
                if (uSymsAll.contains(tSym[i])) {
                    totalIn += (i + 1);
                    totalInCnt++;
                }
            }
            final double winVal = totalInCnt > 0 ? totalIn : Double.NaN;
            expected.clear();
            expected.put("a\tw\n");
            for (int a = 1; a <= 3_000; a++) {
                expected.put(a).put('\t');
                appendDouble(expected, winVal);
                expected.put('\n');
            }
            assertBatch("SELECT a, sum(CASE WHEN s IN (SELECT s FROM u) THEN a END) OVER () w FROM t", expected.toString(), null);
            // 9: SELECT a FROM t WHERE ts > (SELECT max(ts) - 7_200_000_000 FROM u)
            // max(u.ts) = base + 39*3600s, - 7200s = base + 37*3600s = base + 222*600s -> a - 1 > 222 -> a >= 224
            expected.clear();
            expected.put("a\n");
            for (int a = 224; a <= 3_000; a++) {
                expected.put(a).put('\n');
            }
            assertBatch("SELECT a FROM t WHERE ts > (SELECT max(ts) - 7_200_000_000 FROM u)", expected.toString(), null);
            assertBatchFails("SELECT a FROM t WHERE a < (SELECT a FROM u) LIMIT 5", "scalar sub-query returned more than one row");
            bindVariableService.clear();
            bindVariableService.setInt(0, 100);
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT a FROM t WHERE a < (SELECT max(a) FROM u WHERE a < $1)")) {
                    for (int[] bc : new int[][]{{100, 98}, {8, 7}, {1, Numbers.INT_NULL}}) {
                        bindVariableService.setInt(0, bc[0]);
                        expected.clear();
                        expected.put("a\n");
                        if (bc[1] != Numbers.INT_NULL) {
                            for (int a = 1; a < bc[1]; a++) {
                                expected.put(a).put('\n');
                            }
                        }
                        assertFactory(expected, factory);
                    }
                }
            });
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
                        bindVariableService.clear();
                        if (isWeak) {
                            bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false), 0);
                        } else {
                            varchars.of("{x}");
                            bindVariableService.setArray(0, varchars);
                        }
                        final String[] actualFailure = new String[1];
                        withQueryEngine(QueryEngine.BATCH, () -> {
                            final SqlException e = Assert.assertThrows(SqlException.class, () -> execute(sql));
                            actualFailure[0] = "[" + e.getPosition() + "] " + e.getFlyweightMessage();
                        });
                        // points at the target column
                        final String target = sql.contains("(v,") ? "VARCHAR [from=$1, to=v]" : "DOUBLE[] [from=$1, to=d]";
                        TestUtils.assertEquals("[" + (sql.indexOf('(') + 1) + "] inconvertible types: " + (isWeak ? "unknown" : "VARCHAR[]")
                                + " -> " + target, actualFailure[0]);
                    }
                }
                assertBatch("SELECT count() FROM t", "count\n0\n", null);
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
            };
            final TestWorkerPool pool = new TestWorkerPool("order-key-types", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlExecutionContextImpl parallel = TestUtils.createSqlExecutionCtx(engine, 4)) {
                for (SqlExecutionContext context : new SqlExecutionContext[]{sqlExecutionContext, parallel}) {
                    for (String[] c : rejected) {
                        assertBatchOrderError(c[0], 0, "column type is not supported for order by: " + c[1], context);
                    }
                    assertBatchOrderError(
                            "SELECT id, row_number() OVER (ORDER BY cs) FROM (SELECT id, current_schemas(id > 2) cs FROM ot)",
                            49, "cannot cache window rows with a text[] column [column=cs]", context);
                    assertBatchOrderError(
                            "SELECT id, row_number() OVER (ORDER BY current_schemas(id > 2)) FROM ot",
                            39, "cannot cache window rows with a text[] column [column=__window_order]", context);
                    for (String[] c : unbound) {
                        assertBatchOrderError(c[0], c[0].indexOf(c[1]),
                                c[2] + " is not a supported type in ORDER BY clause", context);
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
        // and no query that never reads it
        assertMemoryLeak(() -> {
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (String sql : new String[]{
                        "SELECT x, support_echo(x + 1_000) e FROM long_sequence(2_000)",
                        "SELECT x FROM long_sequence(2_000) WHERE support_echo(x + 1_000) > 0",
                        "SELECT sum(support_echo(x + 1_000)) s FROM long_sequence(2_000)",
                        "SELECT x % 3 k, max(support_echo(x + 1_000)) m FROM long_sequence(2_000) GROUP BY k"
                }) {
                    assertBatchFails(sql, "support_echo fails at 1013");
                }
                assertBatch("SELECT x, support_echo(x + 1_000) e FROM long_sequence(2_000) LIMIT 5", """
                        x\te
                        1\t1001
                        2\t1002
                        3\t1003
                        4\t1004
                        5\t1005
                        """, null);
                final StringSink expected = new StringSink();
                expected.put("x\te\n");
                for (int x = 1; x <= 20; x++) {
                    expected.put(x).put('\t');
                    if (x == 13) {
                        expected.put("null");
                    } else {
                        expected.put(x + 1_000);
                    }
                    expected.put('\n');
                }
                assertBatch("SELECT x, CASE WHEN x <> 13 THEN support_echo(x + 1_000) END e FROM long_sequence(20)", expected.toString(), null);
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
                final String allRows = printBatch("SELECT " + String.join(", ", columns) + ", ts FROM all_types");
                assertBatch("SELECT " + echoes + "ts FROM all_types", allRows, "ts");
                final int n = 3_000;
                final boolean[] aBool = new boolean[n];
                final short[] aShort = new short[n];
                final int[] aInt = new int[n];
                final long[] aLong = new long[n];
                final long[] aDate = new long[n];
                final double[] aDouble = new double[n];
                final BigDecimal[] aDec128 = new BigDecimal[n];
                final String[] aStr = new String[n];
                final Utf8String[] aVar = new Utf8String[n];
                final String[] aSym = new String[n];
                final long[] tsCol = new long[n];
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory f = select("SELECT a_boolean, a_short, a_int, a_long, a_date, a_double, a_decimal128, a_string, a_varchar, a_symbol, ts FROM all_types");
                         RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        final Record rec = c.getRecord();
                        final Decimal128 d128 = new Decimal128();
                        final StringSink decSink = new StringSink();
                        int idx = 0;
                        while (c.hasNext()) {
                            aBool[idx] = rec.getBool(0);
                            aShort[idx] = rec.getShort(1);
                            aInt[idx] = rec.getInt(2);
                            aLong[idx] = rec.getLong(3);
                            aDate[idx] = rec.getDate(4);
                            aDouble[idx] = rec.getDouble(5);
                            rec.getDecimal128(6, d128);
                            if (!d128.isNull()) {
                                decSink.clear();
                                Decimal128.toSink(decSink, d128.getHigh(), d128.getLow(), 5);
                                aDec128[idx] = new BigDecimal(decSink.toString());
                            }
                            final CharSequence str = rec.getStrA(7);
                            aStr[idx] = str != null ? str.toString() : null;
                            final Utf8Sequence var = rec.getVarcharA(8);
                            aVar[idx] = var != null ? Utf8String.newInstance(var) : null;
                            final CharSequence sym = rec.getSymA(9);
                            aSym[idx] = sym != null ? sym.toString() : null;
                            tsCol[idx] = rec.getTimestamp(10);
                            idx++;
                        }
                        Assert.assertEquals(n, idx);
                    }
                });
                bindVariableService.clear();
                bindVariableService.setInt(0, 7);
                bindVariableService.setStr(1, "q");
                final StringSink expected = new StringSink();
                // 0: echoes
                assertBatch("SELECT " + echoes + "ts FROM all_types", allRows, "ts");
                // 1: constants
                expected.put("i\ts\td\tn\ta_int\n");
                for (int i = 0; i < n; i++) {
                    expected.put("42\tk\t1.5\tnull\t").put(aInt[i]).put('\n');
                }
                assertBatch("SELECT support_echo(42) i, support_echo('k') s, support_echo(1.5) d, support_echo(NULL::INT) n, a_int FROM all_types",
                        expected.toString(), null);
                // 2: bind variables
                expected.clear();
                expected.put("n\tc\n");
                for (int i = 0; i < n; i++) {
                    if (aLong[i] != Numbers.LONG_NULL && aLong[i] > 7) {
                        final int v = aInt[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aInt[i] + 7;
                        expected.put(v).put("\tq").put(aStr[i] == null ? "" : aStr[i]).put('\n');
                    }
                }
                assertBatch("SELECT a_int + support_echo($1) n, concat(support_echo($2), a_string) c FROM all_types WHERE a_long > support_echo($1)",
                        expected.toString(), null);
                // 3: nested/mixed
                expected.clear();
                expected.put("i\tl\ts\tv\tk\n");
                for (int i = 0; i < n; i++) {
                    final int iv = aInt[i] == Numbers.INT_NULL ? Numbers.INT_NULL : aInt[i] + 1;
                    final long lv = aLong[i] == Numbers.LONG_NULL ? Numbers.LONG_NULL : Math.abs(aLong[i]);
                    final int sv = aStr[i] == null ? -1 : aStr[i].length();
                    expected.put(iv).put('\t').put(lv).put('\t').put(sv).put('\t')
                            .put(aVar[i] == null ? Utf8String.EMPTY : aVar[i]).put("x\t").put("x".equals(aSym[i])).put('\n');
                }
                assertBatch("SELECT support_echo(support_echo(a_int) + 1) i, abs(support_echo(a_long)) l, length(support_echo(a_string)) s,"
                        + " support_echo(a_varchar) || 'x' v, support_echo(a_symbol) = 'x' k FROM all_types", expected.toString(), null);
                // 4: filter
                expected.clear();
                expected.put("a_int\ta_symbol\n");
                for (int i = 0; i < n; i++) {
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] > 500 && aSym[i] != null) {
                        expected.put(aInt[i]).put('\t').put(aSym[i]).put('\n');
                    }
                }
                assertBatch("SELECT a_int, a_symbol FROM all_types WHERE support_echo(a_int) > 500 AND support_echo(a_symbol) IS NOT NULL",
                        expected.toString(), null);
                // 5: boolean filter
                expected.clear();
                expected.put("a_varchar\n");
                for (int i = 0; i < n; i++) {
                    if (aBool[i]) {
                        expected.put(aVar[i] == null ? Utf8String.EMPTY : aVar[i]).put('\n');
                    }
                }
                assertBatch("SELECT a_varchar FROM all_types WHERE support_echo(a_boolean)", expected.toString(), null);
                // 6: uuid & decimal64 self-equality (NULL = NULL is true, so all rows)
                expected.clear();
                expected.put("ts\n");
                for (int i = 0; i < n; i++) {
                    MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                    expected.put('\n');
                }
                assertBatch("SELECT ts FROM all_types WHERE support_echo(a_uuid) = a_uuid AND support_echo(a_decimal64) = a_decimal64",
                        expected.toString(), "ts");
                // 7: string LIKE OR geoint self-equality (geoint = geoint is always true, so all rows)
                expected.clear();
                expected.put("a_string\n");
                for (int i = 0; i < n; i++) {
                    expected.put(aStr[i] == null ? "" : aStr[i]).put('\n');
                }
                assertBatch("SELECT a_string FROM all_types WHERE support_echo(a_string) LIKE '%A%' OR support_echo(a_geoint) = a_geoint",
                        expected.toString(), null);
                // 8: GROUP BY symbol
                final TreeMap<String, Long> symCounts = new TreeMap<>(Comparator.nullsFirst(Chars::compare));
                for (int i = 0; i < n; i++) {
                    symCounts.merge(aSym[i], 1L, Long::sum);
                }
                expected.clear();
                expected.put("k\tc\n");
                for (var e : symCounts.entrySet()) {
                    expected.put(e.getKey() == null ? "" : e.getKey()).put('\t').put(e.getValue()).put('\n');
                }
                assertBatch("SELECT support_echo(a_symbol) k, count() c FROM all_types GROUP BY k ORDER BY k", expected.toString(), null);
                // 9: GROUP BY short
                final TreeMap<Short, Long> shortSums = new TreeMap<>();
                final Map<Short, Boolean> shortHasVal = new HashMap<>();
                for (int i = 0; i < n; i++) {
                    shortSums.putIfAbsent(aShort[i], 0L);
                    if (aLong[i] != Numbers.LONG_NULL) {
                        shortSums.merge(aShort[i], aLong[i], Long::sum);
                        shortHasVal.put(aShort[i], true);
                    }
                }
                expected.clear();
                expected.put("k\ts\n");
                for (var e : shortSums.entrySet()) {
                    expected.put(e.getKey()).put('\t').put(shortHasVal.containsKey(e.getKey()) ? e.getValue() : Numbers.LONG_NULL).put('\n');
                }
                assertBatch("SELECT support_echo(a_short) k, sum(a_long) s FROM all_types GROUP BY k ORDER BY k", expected.toString(), null);
                // 10: GROUP BY varchar LIMIT 30
                final TreeMap<Utf8String, Long> varCounts = new TreeMap<>(Comparator.nullsFirst(Utf8s::compare));
                for (int i = 0; i < n; i++) {
                    varCounts.merge(aVar[i], 1L, Long::sum);
                }
                expected.clear();
                expected.put("k\tc\n");
                int emitted = 0;
                for (var e : varCounts.entrySet()) {
                    if (emitted++ == 30) {
                        break;
                    }
                    expected.put(e.getKey() == null ? Utf8String.EMPTY : e.getKey()).put('\t').put(e.getValue()).put('\n');
                }
                assertBatch("SELECT support_echo(a_varchar) k, count() c FROM all_types GROUP BY k ORDER BY k LIMIT 30", expected.toString(), null);
                // 11: unkeyed aggregates
                long sumLong = 0;
                boolean hasLong = false;
                double maxDouble = Double.NEGATIVE_INFINITY;
                boolean hasDouble = false;
                long cntVar = 0;
                long minDate = Long.MAX_VALUE;
                boolean hasDate = false;
                BigDecimal maxDec128 = null;
                for (int i = 0; i < n; i++) {
                    if (aLong[i] != Numbers.LONG_NULL) {
                        sumLong += aLong[i];
                        hasLong = true;
                    }
                    if (Numbers.isFinite(aDouble[i])) {
                        maxDouble = hasDouble ? Math.max(maxDouble, aDouble[i]) : aDouble[i];
                        hasDouble = true;
                    }
                    if (aVar[i] != null) {
                        cntVar++;
                    }
                    if (aDate[i] != Numbers.LONG_NULL) {
                        minDate = hasDate ? Math.min(minDate, aDate[i]) : aDate[i];
                        hasDate = true;
                    }
                    if (aDec128[i] != null && (maxDec128 == null || aDec128[i].compareTo(maxDec128) > 0)) {
                        maxDec128 = aDec128[i];
                    }
                }
                expected.clear();
                expected.put("s\tm\tc\td\tx\n");
                expected.put(hasLong ? sumLong : Numbers.LONG_NULL).put('\t');
                appendDouble(expected, hasDouble ? maxDouble : Double.NaN);
                expected.put('\t').put(cntVar).put('\t');
                if (hasDate) {
                    DateFormatUtils.appendDateTime(expected, minDate);
                }
                expected.put('\t').put(maxDec128 != null ? maxDec128.toPlainString() : "").put('\n');
                assertBatch("SELECT sum(support_echo(a_long)) s, max(support_echo(a_double)) m, count(support_echo(a_varchar)) c,"
                        + " min(support_echo(a_date)) d, max(support_echo(a_decimal128)) x FROM all_types", expected.toString(), null);
                // 12: GROUP BY a_boolean
                final long[] boolSumInt = new long[2];
                final boolean[] boolHasInt = new boolean[2];
                final boolean[] boolSeen = new boolean[2];
                final String[] boolFirstSym = new String[2];
                for (int i = 0; i < n; i++) {
                    final int b = aBool[i] ? 1 : 0;
                    if (!boolSeen[b]) {
                        boolSeen[b] = true;
                        boolFirstSym[b] = aSym[i];
                    }
                    if (aInt[i] != Numbers.INT_NULL) {
                        boolSumInt[b] += aInt[i];
                        boolHasInt[b] = true;
                    }
                }
                expected.clear();
                expected.put("a_boolean\ts\tf\n");
                for (int b = 0; b < 2; b++) {
                    if (boolSeen[b]) {
                        expected.put(b == 1).put('\t').put(boolHasInt[b] ? boolSumInt[b] : Numbers.LONG_NULL)
                                .put('\t').put(boolFirstSym[b] == null ? "" : boolFirstSym[b]).put('\n');
                    }
                }
                assertBatch("SELECT a_boolean, sum(support_echo(a_int)) s, first(support_echo(a_symbol)) f FROM all_types GROUP BY a_boolean ORDER BY a_boolean",
                        expected.toString(), null);
                // 13: window sum
                expected.clear();
                expected.put("ts\tw\n");
                for (int i = 0; i < n; i++) {
                    long winSum = 0;
                    boolean hasWin = false;
                    for (int j = Math.max(0, i - 2); j <= i; j++) {
                        if (aLong[j] != Numbers.LONG_NULL) {
                            winSum += aLong[j];
                            hasWin = true;
                        }
                    }
                    MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                    expected.put('\t');
                    appendDouble(expected, hasWin ? (double) winSum : Double.NaN);
                    expected.put('\n');
                }
                assertBatch("SELECT ts, sum(support_echo(a_long)) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) w FROM all_types",
                        expected.toString(), "ts");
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
                final int n = 20_000;
                final boolean[] aBool = new boolean[n];
                final int[] aInt = new int[n];
                final long[] aLong = new long[n];
                final double[] aDouble = new double[n];
                final BigDecimal[] aDec256 = new BigDecimal[n];
                final String[] aStr = new String[n];
                final String[] aVar = new String[n];
                final String[] aSym = new String[n];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = compiler.compile("SELECT a_boolean, a_int, a_long, a_double, a_decimal256, a_string, a_varchar, a_symbol FROM all_types", context).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    final Record rec = c.getRecord();
                    final Decimal256 d256 = new Decimal256();
                    final StringSink decSink = new StringSink();
                    int idx = 0;
                    while (c.hasNext()) {
                        aBool[idx] = rec.getBool(0);
                        aInt[idx] = rec.getInt(1);
                        aLong[idx] = rec.getLong(2);
                        aDouble[idx] = rec.getDouble(3);
                        rec.getDecimal256(4, d256);
                        if (!d256.isNull()) {
                            decSink.clear();
                            Decimal256.toSink(decSink, d256.getHh(), d256.getHl(), d256.getLh(), d256.getLl(), 6);
                            aDec256[idx] = new BigDecimal(decSink.toString());
                        }
                        final CharSequence str = rec.getStrA(5);
                        aStr[idx] = str != null ? str.toString() : null;
                        final Utf8Sequence var = rec.getVarcharA(6);
                        aVar[idx] = var != null ? var.toString() : null;
                        final CharSequence sym = rec.getSymA(7);
                        aSym[idx] = sym != null ? sym.toString() : null;
                        idx++;
                    }
                    Assert.assertEquals(n, idx);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                final StringSink expected = new StringSink();
                // 0: filter
                expected.put("a_int\tv\n");
                for (int i = 0; i < n; i++) {
                    if (aLong[i] != Numbers.LONG_NULL && aLong[i] > 900) {
                        expected.put(aInt[i]).put('\t').put(aVar[i] == null ? "" : aVar[i]).put('\n');
                    }
                }
                final String sql0 = "SELECT a_int, support_echo(a_varchar) v FROM all_types WHERE support_echo(a_long) > 900";
                TestUtils.assertEquals(sql0, sortedRows(expected), sortedRows(printRows(compiler, context, sql0, QueryEngine.BATCH)));
                // 1: GROUP BY symbol with parallel sum(a_double)
                final TreeMap<String, long[]> symCounts = new TreeMap<>(Comparator.nullsFirst(Chars::compare));
                final Map<String, double[]> symSums = new HashMap<>();
                for (int i = 0; i < n; i++) {
                    symCounts.computeIfAbsent(aSym[i], k -> new long[1])[0]++;
                    if (Numbers.isFinite(aDouble[i])) {
                        final double[] acc = symSums.computeIfAbsent(aSym[i], k -> new double[2]);
                        acc[0] += aDouble[i];
                        acc[1] = 1;
                    }
                }
                final String sql1 = "SELECT support_echo(a_symbol) k, count() c, sum(support_echo(a_double)) s FROM all_types GROUP BY k ORDER BY k";
                final String actual1 = printRows(compiler, context, sql1, QueryEngine.BATCH);
                assertSymbolCountDoubleSum(sql1, "k\tc\ts", symCounts, symSums, actual1);
                // 2: GROUP BY a_boolean
                final BigDecimal[] maxDec = new BigDecimal[2];
                final String[] minStr = new String[2];
                final boolean[] seenBool = new boolean[2];
                for (int i = 0; i < n; i++) {
                    final int b = aBool[i] ? 1 : 0;
                    seenBool[b] = true;
                    if (aDec256[i] != null && (maxDec[b] == null || aDec256[i].compareTo(maxDec[b]) > 0)) {
                        maxDec[b] = aDec256[i];
                    }
                    if (aStr[i] != null && (minStr[b] == null || Chars.compare(aStr[i], minStr[b]) < 0)) {
                        minStr[b] = aStr[i];
                    }
                }
                expected.clear();
                expected.put("a_boolean\tm\ts\n");
                for (int b = 0; b < 2; b++) {
                    if (seenBool[b]) {
                        expected.put(b == 1).put('\t').put(maxDec[b] != null ? maxDec[b].toPlainString() : "")
                                .put('\t').put(minStr[b] != null ? minStr[b] : "").put('\n');
                    }
                }
                final String sql2 = "SELECT a_boolean, max(support_echo(a_decimal256)) m, min(support_echo(a_string)) s FROM all_types GROUP BY a_boolean ORDER BY a_boolean";
                TestUtils.assertEquals(sql2, expected, printRows(compiler, context, sql2, QueryEngine.BATCH));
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
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT r FROM support_rows('SELECT n, s FROM nested_fields')")) {
                    final RecordMetadata fields = factory.getMetadata().getMetadata(0).getMetadata(0);
                    Assert.assertEquals(ColumnType.LONG, fields.getColumnType("n"));
                    Assert.assertEquals(ColumnType.SYMBOL, fields.getColumnType("s"));
                    Assert.assertFalse(fields.isSymbolTableStatic("s"));
                    for (int execution = 0; execution < 2; execution++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int i = 1; i <= 4_103; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                final Record outer = cursor.getRecord().getRecord(0);
                                Assert.assertNotNull("missing record at row " + i, outer);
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
                final String expectedRows = printBatch("SELECT a_symbol, a_long FROM all_types");
                final String sql = "SELECT a_symbol, a_long FROM support_rows('SELECT * FROM all_types')";
                hooks.failingRow = 2_500;
                assertBatchFails(sql, "support_rows fails at row 2500");
                assertBatchFails("SELECT a_symbol, count() c FROM support_rows('SELECT * FROM all_types') GROUP BY a_symbol",
                        "support_rows fails at row 2500");
                hooks.failingRow = -1;
                hooks.isOpenFailing = true;
                assertBatchFails(sql, "support_rows cannot open");
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select(sql)) {
                        final String failure = Assert.assertThrows(CairoException.class, () -> print(factory)).getFlyweightMessage().toString();
                        TestUtils.assertContains(failure, "support_rows cannot open");
                        hooks.isOpenFailing = false;
                        Assert.assertEquals(expectedRows, print(factory));
                    }
                });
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
                final String allRows = printBatch("SELECT * FROM all_types");
                // the rows of the source are the rows of the table, as many as its cursor reports
                assertBatch("SELECT * FROM " + rows, allRows, "ts");
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory factory = select("SELECT * FROM " + rows); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(5_000, cursor.size());
                    }
                });
                final int n = 5_000;
                final boolean[] aBool = new boolean[n];
                final int[] aInt = new int[n];
                final long[] aLong = new long[n];
                final BigDecimal[] aDec256 = new BigDecimal[n];
                final String[] aUuid = new String[n];
                final Utf8String[] aVar = new Utf8String[n];
                final String[] aSym = new String[n];
                final String[] aArr = new String[n];
                final long[] tsCol = new long[n];
                withQueryEngine(QueryEngine.BATCH, () -> {
                    try (RecordCursorFactory f = select("SELECT a_boolean, a_int, a_long, a_decimal256, a_uuid, a_varchar, a_symbol, a_array, ts FROM all_types");
                         RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        final Record rec = c.getRecord();
                        final Decimal256 d256 = new Decimal256();
                        final StringSink sink = new StringSink();
                        final int arrType = f.getMetadata().getColumnType(7);
                        int idx = 0;
                        while (c.hasNext()) {
                            aBool[idx] = rec.getBool(0);
                            aInt[idx] = rec.getInt(1);
                            aLong[idx] = rec.getLong(2);
                            rec.getDecimal256(3, d256);
                            if (!d256.isNull()) {
                                sink.clear();
                                Decimal256.toSink(sink, d256.getHh(), d256.getHl(), d256.getLh(), d256.getLl(), 6);
                                aDec256[idx] = new BigDecimal(sink.toString());
                            }
                            final long uLo = rec.getLong128Lo(4);
                            final long uHi = rec.getLong128Hi(4);
                            if (!Uuid.isNull(uLo, uHi)) {
                                sink.clear();
                                new Uuid(uLo, uHi).toSink(sink);
                                aUuid[idx] = sink.toString();
                            }
                            final Utf8Sequence var = rec.getVarcharA(5);
                            aVar[idx] = var != null ? Utf8String.newInstance(var) : null;
                            final CharSequence sym = rec.getSymA(6);
                            aSym[idx] = sym != null ? sym.toString() : null;
                            sink.clear();
                            ArrayTypeDriver.arrayToJson(rec.getArray(7, arrType), sink, NoopArrayWriteState.INSTANCE);
                            aArr[idx] = sink.toString();
                            tsCol[idx] = rec.getTimestamp(8);
                            idx++;
                        }
                        Assert.assertEquals(n, idx);
                    }
                });
                final StringSink expected = new StringSink();
                // 0: SELECT *
                assertBatch("SELECT * FROM " + rows, allRows, "ts");
                // 1: filter
                expected.put("a_varchar\ta_symbol\ta_int\tts\n");
                for (int i = 0; i < n; i++) {
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] > 0 && aSym[i] != null) {
                        expected.put(aVar[i] == null ? Utf8String.EMPTY : aVar[i]).put('\t').put(aSym[i]).put('\t').put(aInt[i]).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                        expected.put('\n');
                    }
                }
                assertBatch("SELECT a_varchar, a_symbol, a_int, ts FROM " + rows + " WHERE a_int > 0 AND a_symbol IS NOT NULL", expected.toString(), "ts");
                // 2: count
                assertBatch("SELECT count() c FROM " + rows, "c\n5000\n", null);
                // 3: GROUP BY a_symbol
                final TreeMap<String, Long> symCnt = new TreeMap<>(Comparator.nullsFirst(Chars::compare));
                final Map<String, Long> symSum = new HashMap<>();
                final Map<String, Boolean> symHasLong = new HashMap<>();
                final Map<String, Utf8String> symMaxVar = new HashMap<>();
                for (int i = 0; i < n; i++) {
                    symCnt.merge(aSym[i], 1L, Long::sum);
                    if (aLong[i] != Numbers.LONG_NULL) {
                        symSum.merge(aSym[i], aLong[i], Long::sum);
                        symHasLong.put(aSym[i], true);
                    }
                    if (aVar[i] != null) {
                        final Utf8String cur = symMaxVar.get(aSym[i]);
                        if (cur == null || Utf8s.compare(aVar[i], cur) > 0) {
                            symMaxVar.put(aSym[i], aVar[i]);
                        }
                    }
                }
                expected.clear();
                expected.put("a_symbol\tc\ts\tm\n");
                for (var e : symCnt.entrySet()) {
                    final String k = e.getKey();
                    final Utf8String mv = symMaxVar.get(k);
                    expected.put(k == null ? "" : k).put('\t').put(e.getValue()).put('\t')
                            .put(symHasLong.containsKey(k) ? symSum.get(k) : Numbers.LONG_NULL).put('\t')
                            .put(mv == null ? Utf8String.EMPTY : mv).put('\n');
                }
                assertBatch("SELECT a_symbol, count() c, sum(a_long) s, max(a_varchar) m FROM " + rows + " GROUP BY a_symbol ORDER BY a_symbol",
                        expected.toString(), null);
                // 4: GROUP BY a_boolean
                final BigDecimal[] minDec = new BigDecimal[2];
                final String[] firstSym = new String[2];
                final String[] lastUuid = new String[2];
                final boolean[] seenB = new boolean[2];
                for (int i = 0; i < n; i++) {
                    final int b = aBool[i] ? 1 : 0;
                    if (!seenB[b]) {
                        seenB[b] = true;
                        firstSym[b] = aSym[i];
                    }
                    lastUuid[b] = aUuid[i];
                    if (aDec256[i] != null && (minDec[b] == null || aDec256[i].compareTo(minDec[b]) < 0)) {
                        minDec[b] = aDec256[i];
                    }
                }
                expected.clear();
                expected.put("a_boolean\td\tf\tu\n");
                for (int b = 0; b < 2; b++) {
                    if (seenB[b]) {
                        expected.put(b == 1).put('\t').put(minDec[b] != null ? minDec[b].toPlainString() : "")
                                .put('\t').put(firstSym[b] != null ? firstSym[b] : "")
                                .put('\t').put(lastUuid[b] != null ? lastUuid[b] : "").put('\n');
                    }
                }
                assertBatch("SELECT a_boolean, min(a_decimal256) d, first(a_symbol) f, last(a_uuid) u FROM " + rows + " GROUP BY a_boolean ORDER BY a_boolean",
                        expected.toString(), null);
                // 5: r JOIN all_types ON ts AND a_symbol (each row matches itself)
                expected.clear();
                expected.put("a_symbol\ta_long\ta_array\n");
                for (int i = 0; i < n; i++) {
                    expected.put(aSym[i] == null ? "" : aSym[i]).put('\t').put(aLong[i]).put('\t').put(aArr[i]).put('\n');
                }
                assertBatchUnordered("SELECT r.a_symbol, t.a_long, r.a_array FROM " + rows + " r JOIN all_types t ON r.ts = t.ts AND r.a_symbol = t.a_symbol",
                        expected.toString());
                // 6: all_types JOIN r ON a_long AND ts WHERE t.a_int > 500
                expected.clear();
                expected.put("ts\ta_symbol\n");
                for (int i = 0; i < n; i++) {
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] > 500) {
                        MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                        expected.put('\t').put(aSym[i] == null ? "" : aSym[i]).put('\n');
                    }
                }
                assertBatchUnordered("SELECT t.ts, r.a_symbol FROM all_types t JOIN " + rows + " r ON r.a_long = t.a_long AND r.ts = t.ts WHERE t.a_int > 500",
                        expected.toString());
                // 7: ASOF JOIN ON (a_symbol) (identical strictly-increasing ts -> every row matches itself)
                expected.clear();
                expected.put("ts\ta_long\ttl\n");
                for (int i = 0; i < n; i++) {
                    MicrosTimestampDriver.INSTANCE.append(expected, tsCol[i]);
                    expected.put('\t').put(aLong[i]).put('\t').put(aLong[i]).put('\n');
                }
                assertBatch("SELECT r.ts, r.a_long, t.a_long tl FROM " + rows + " r ASOF JOIN all_types t ON (a_symbol)", expected.toString(), "ts");
                // 8: two support_rows joined on a_symbol ORDER BY r.ts, s.ts
                expected.clear();
                expected.put("a_symbol\ta_symbol1\n");
                for (int i = 0; i < n; i++) {
                    if (aInt[i] == Numbers.INT_NULL || aInt[i] <= 900) {
                        continue;
                    }
                    for (int j = 0; j < n; j++) {
                        if (aInt[j] != Numbers.INT_NULL && aInt[j] < -900 && Objects.equals(aSym[i], aSym[j])) {
                            final String sv = aSym[i] == null ? "" : aSym[i];
                            expected.put(sv).put('\t').put(sv).put('\n');
                        }
                    }
                }
                assertBatch("SELECT r.a_symbol, s.a_symbol FROM support_rows('SELECT * FROM all_types WHERE a_int > 900') r"
                                + " JOIN support_rows('SELECT * FROM all_types WHERE a_int < -900') s ON r.a_symbol = s.a_symbol ORDER BY r.ts, s.ts",
                        expected.toString(), null);
                // 9: IN subquery
                final Set<String> hiSyms = new HashSet<>();
                final Set<String> loSyms = new HashSet<>();
                for (int i = 0; i < n; i++) {
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] > 950) {
                        hiSyms.add(aSym[i]);
                    }
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] < -950) {
                        loSyms.add(aSym[i]);
                    }
                }
                expected.clear();
                expected.put("a_symbol\ta_long\n");
                for (int i = 0; i < n; i++) {
                    if (hiSyms.contains(aSym[i])) {
                        expected.put(aSym[i] == null ? "" : aSym[i]).put('\t').put(aLong[i]).put('\n');
                    }
                }
                assertBatch("SELECT a_symbol, a_long FROM " + rows + " WHERE a_symbol IN (SELECT a_symbol FROM " + rows + " WHERE a_int > 950)",
                        expected.toString(), null);
                // 10: IN subquery in projection
                expected.clear();
                expected.put("a_long\tm\n");
                for (int i = 0; i < n; i++) {
                    expected.put(aLong[i]).put('\t').put(loSyms.contains(aSym[i])).put('\n');
                }
                assertBatch("SELECT a_long, a_symbol IN (SELECT a_symbol FROM " + rows + " WHERE a_int < -950) m FROM all_types",
                        expected.toString(), null);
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
                final String expected = printBatch("SELECT a_symbol, a_long, ts FROM all_types WHERE a_int > 0");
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
                Assert.assertEquals(printBatch("SELECT a_long FROM all_types"), print(factory));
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
                final int n = 20_000;
                final int[] aInt = new int[n];
                final long[] aLong = new long[n];
                final double[] aDouble = new double[n];
                final String[] aVar = new String[n];
                final String[] aSym = new String[n];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = compiler.compile("SELECT a_int, a_long, a_double, a_varchar, a_symbol FROM all_types", context).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    final Record rec = c.getRecord();
                    int idx = 0;
                    while (c.hasNext()) {
                        aInt[idx] = rec.getInt(0);
                        aLong[idx] = rec.getLong(1);
                        aDouble[idx] = rec.getDouble(2);
                        final Utf8Sequence var = rec.getVarcharA(3);
                        aVar[idx] = var != null ? var.toString() : null;
                        final CharSequence sym = rec.getSymA(4);
                        aSym[idx] = sym != null ? sym.toString() : null;
                        idx++;
                    }
                    Assert.assertEquals(n, idx);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                final String rows = "support_rows('SELECT * FROM all_types')";
                final StringSink expected = new StringSink();
                // 0: r JOIN all_types ON r.ts = t.ts WHERE t.a_int > 0
                expected.put("a_symbol\ta_long\ta_varchar\n");
                for (int i = 0; i < n; i++) {
                    if (aInt[i] != Numbers.INT_NULL && aInt[i] > 0) {
                        expected.put(aSym[i] == null ? "" : aSym[i]).put('\t').put(aLong[i]).put('\t')
                                .put(aVar[i] == null ? "" : aVar[i]).put('\n');
                    }
                }
                final String sql0 = "SELECT r.a_symbol, t.a_long, r.a_varchar FROM " + rows + " r JOIN all_types t ON r.ts = t.ts WHERE t.a_int > 0";
                TestUtils.assertEquals(sql0, sortedRows(expected), sortedRows(printRows(compiler, context, sql0, QueryEngine.BATCH)));
                // 1: GROUP BY a_symbol ORDER BY a_symbol with sum(a_double)
                final TreeMap<String, long[]> symCounts = new TreeMap<>(Comparator.nullsFirst(Chars::compare));
                final Map<String, double[]> symSums = new HashMap<>();
                for (int i = 0; i < n; i++) {
                    symCounts.computeIfAbsent(aSym[i], k -> new long[1])[0]++;
                    if (Numbers.isFinite(aDouble[i])) {
                        final double[] acc = symSums.computeIfAbsent(aSym[i], k -> new double[2]);
                        acc[0] += aDouble[i];
                        acc[1] = 1;
                    }
                }
                final String sql1 = "SELECT a_symbol, count() c, sum(a_double) s FROM " + rows + " GROUP BY a_symbol ORDER BY a_symbol";
                assertSymbolCountDoubleSum(sql1, "a_symbol\tc\ts", symCounts, symSums, printRows(compiler, context, sql1, QueryEngine.BATCH));
                // 2: all_types JOIN r ON r.ts = t.ts GROUP BY t.a_symbol ORDER BY t.a_symbol
                expected.clear();
                expected.put("a_symbol\tc\n");
                for (var e : symCounts.entrySet()) {
                    expected.put(e.getKey() == null ? "" : e.getKey()).put('\t').put(e.getValue()[0]).put('\n');
                }
                final String sql2 = "SELECT t.a_symbol, count() c FROM all_types t JOIN " + rows + " r ON r.ts = t.ts GROUP BY t.a_symbol ORDER BY t.a_symbol";
                TestUtils.assertEquals(sql2, expected, printRows(compiler, context, sql2, QueryEngine.BATCH));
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
                final StringSink expected = new StringSink();
                // 0: full scan
                expected.put("i\ta\tc\tr\tts\n");
                for (int x = 1; x <= 3_000; x++) {
                    if (x % 4 == 0) {
                        expected.put("null\t\t\t\t");
                    } else {
                        expected.put(x).put("\t{").put(x).put(",b}\t\t\t");
                    }
                    MicrosTimestampDriver.INSTANCE.append(expected, (x - 1L) * 1_000_000L);
                    expected.put('\n');
                }
                assertBatch(values, expected.toString(), "ts");
                // 1: WHERE i > 1_000
                expected.clear();
                expected.put("i\ta\tc\tr\tts\n");
                for (int x = 1_001; x <= 3_000; x++) {
                    if (x % 4 != 0) {
                        expected.put(x).put("\t{").put(x).put(",b}\t\t\t");
                        MicrosTimestampDriver.INSTANCE.append(expected, (x - 1L) * 1_000_000L);
                        expected.put('\n');
                    }
                }
                assertBatch("SELECT * FROM (" + values + ") WHERE i > 1_000", expected.toString(), "ts");
                // 2: ORDER BY i DESC LIMIT 7
                expected.clear();
                expected.put("i\ta\tc\tr\tts\n");
                int lim = 0;
                for (int x = 3_000; x >= 1 && lim < 7; x--) {
                    if (x % 4 != 0) {
                        expected.put(x).put("\t{").put(x).put(",b}\t\t\t");
                        MicrosTimestampDriver.INSTANCE.append(expected, (x - 1L) * 1_000_000L);
                        expected.put('\n');
                        lim++;
                    }
                }
                assertBatch(values + " ORDER BY i DESC LIMIT 7", expected.toString(), null);
                // 3: ORDER BY i DESC (non-nulls strictly descending, followed by 750 NULL rows with distinct timestamps)
                final String descActual = printBatch("SELECT i, support_text_array(i) a, ts FROM pt ORDER BY i DESC");
                final String[] descLines = descActual.split("\n");
                Assert.assertEquals(3_001, descLines.length);
                Assert.assertEquals("i\ta\tts", descLines[0]);
                int rowPos = 1;
                final StringSink tsSink = new StringSink();
                for (int x = 3_000; x >= 1; x--) {
                    if (x % 4 != 0) {
                        tsSink.clear();
                        tsSink.put(x).put("\t{").put(x).put(",b}\t");
                        MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                        TestUtils.assertEquals(tsSink, descLines[rowPos++]);
                    }
                }
                final Set<String> expectedNullRows = new HashSet<>();
                for (int x = 4; x <= 3_000; x += 4) {
                    tsSink.clear();
                    tsSink.put("null\t\t");
                    MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                    expectedNullRows.add(tsSink.toString());
                }
                final Set<String> actualNullRows = new HashSet<>();
                while (rowPos < descLines.length) {
                    actualNullRows.add(descLines[rowPos++]);
                }
                Assert.assertEquals(expectedNullRows, actualNullRows);
                // 4: filter on (support_record(i)).v % 3 = 0
                expected.clear();
                expected.put("i\tv\tn\n");
                for (int x = 1; x <= 3_000; x++) {
                    if (x % 4 != 0 && x % 3 == 0) {
                        final int len = ("{" + x + ",b}").length();
                        expected.put(x).put('\t').put(x).put('\t').put(len).put('\n');
                    }
                }
                assertBatch("SELECT i, (support_record(i)).v v, support_text_length(support_text_array(i)) n FROM pt WHERE (support_record(i)).v % 3 = 0",
                        expected.toString(), null);
                // 5: GROUP BY k ORDER BY k
                final long[] gCount = new long[6];
                final long[] gLenSum = new long[6];
                for (int x = 1; x <= 3_000; x++) {
                    if (x % 4 == 0) {
                        gCount[0]++;
                        gLenSum[0] += -1;
                    } else {
                        final int k = x % 5;
                        gCount[k + 1]++;
                        gLenSum[k + 1] += ("{" + x + ",b}").length();
                    }
                }
                expected.clear();
                expected.put("k\tc\tn\n");
                expected.put("null\t").put(gCount[0]).put('\t').put(gLenSum[0]).put('\n');
                for (int k = 0; k < 5; k++) {
                    expected.put(k).put('\t').put(gCount[k + 1]).put('\t').put(gLenSum[k + 1]).put('\n');
                }
                assertBatch("SELECT (support_record(i)).v % 5 k, count() c, sum(support_text_length(support_text_array(i))) n FROM pt GROUP BY k ORDER BY k",
                        expected.toString(), null);
                // the text of the array and the field of the record are the function's own
                assertBatch("SELECT i, support_text_array(i) a, support_text_length(support_text_array(i)) n, (support_record(i)).v v FROM pt LIMIT 4",
                        "i\ta\tn\tv\n1\t{1,b}\t5\t1\n2\t{2,b}\t5\t2\n3\t{3,b}\t5\t3\nnull\t\t-1\tnull\n", null);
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
            final String[] gVals = new String[100];
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory f = select("SELECT g FROM t"); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record rec = c.getRecord();
                    final StringSink gs = new StringSink();
                    int idx = 0;
                    while (c.hasNext()) {
                        final short gh = rec.getGeoShort(0);
                        if (gh == GeoHashes.NULL) {
                            gVals[idx++] = null;
                        } else {
                            gs.clear();
                            GeoHashes.appendCharsUnsafe(gh, 2, gs);
                            gVals[idx++] = gs.toString();
                        }
                    }
                    Assert.assertEquals(100, idx);
                }
            });
            final StringSink arms = new StringSink();
            final StringSink expected = new StringSink();
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String key = "(n / 10.0)::DECIMAL(" + precision + ", 1)";
                for (int count : new int[]{1, 4, 25}) {
                    arms.clear();
                    for (int i = 0; i < count; i++) {
                        // of one digit after the point and of two, the second of which no key has
                        arms.put(" WHEN ").put(i / 10).put('.').put(i % 10).put(i % 4 == 3 ? "1m" : "m").put(" THEN ").put(i);
                    }
                    expected.clear();
                    expected.put("x\tk\n");
                    final Map<Integer, Long> groupCounts = new LinkedHashMap<>();
                    for (int x = 1; x <= 100; x++) {
                        final Integer matched;
                        if (x % 7 == 0) {
                            matched = null;
                        } else {
                            final int nv = x % 20;
                            matched = (nv < count && nv % 4 != 3) ? nv : null;
                        }
                        expected.put(x).put('\t').put(matched == null ? "null" : Integer.toString(matched)).put('\n');
                        groupCounts.merge(matched, 1L, Long::sum);
                    }
                    assertBatchUnordered("SELECT x, CASE " + key + arms + " END k FROM t", expected.toString());
                    expected.clear();
                    expected.put("x\tk\n");
                    for (int x = 1; x <= 100; x++) {
                        final int k;
                        if (x % 7 == 0) {
                            k = -1;
                        } else {
                            final int nv = x % 20;
                            k = (nv < count && nv % 4 != 3) ? nv : -2;
                        }
                        expected.put(x).put('\t').put(k).put('\n');
                    }
                    assertBatchUnordered("SELECT x, CASE " + key + arms + " WHEN NULL THEN -1 ELSE -2 END k FROM t", expected.toString());
                    expected.clear();
                    expected.put("k\tc\n");
                    for (var e : groupCounts.entrySet()) {
                        expected.put(e.getKey() == null ? "null" : Integer.toString(e.getKey())).put('\t').put(e.getValue()).put('\n');
                    }
                    assertBatchUnordered("SELECT CASE " + key + arms + " END k, count() c FROM t", expected.toString());
                }
            }
            final String[] geoKeys = {"g", "g::GEOHASH(5b)", "(g::STRING || 'abcdefghij')::GEOHASH(6c)", "(g::STRING || 'abcdefghij')::GEOHASH(12c)"};
            for (int ki = 0; ki < geoKeys.length; ki++) {
                expected.clear();
                expected.put("x\tk\n");
                for (int x = 1; x <= 100; x++) {
                    final String g = gVals[x - 1];
                    final int k;
                    if (ki >= 2) {
                        // 'a' is outside the base32 geohash alphabet, so runtime cast produces NULL -> WHEN NULL THEN 3
                        k = 3;
                    } else if (g == null) {
                        k = 3;
                    } else if (ki == 0) {
                        k = "sp".equals(g) ? 1 : 5;
                    } else {
                        final char c0 = g.charAt(0);
                        k = c0 == 's' ? 2 : (c0 == '0' ? 4 : 5);
                    }
                    expected.put(x).put('\t').put(k).put('\n');
                }
                assertBatchUnordered("SELECT x, CASE " + geoKeys[ki] + " WHEN #sp THEN 1 WHEN #s THEN 2 WHEN NULL THEN 3 WHEN ##00000 THEN 4 ELSE 5 END k FROM t",
                        expected.toString());
            }
            expected.clear();
            expected.put("x\tk\n");
            for (int x = 1; x <= 100; x++) {
                final String k = x % 7 == 0 ? "2" : (x % 3 == 1 ? "1" : "null");
                expected.put(x).put('\t').put(k).put('\n');
            }
            assertBatchUnordered("SELECT x, CASE iv WHEN interval(1::TIMESTAMP, 10::TIMESTAMP) THEN 1 WHEN NULL THEN 2 WHEN interval(1::TIMESTAMP, 11::TIMESTAMP) THEN 3 END k FROM (SELECT x, interval(lo, 10::TIMESTAMP) iv FROM t)",
                    expected.toString());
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
            final String[] sVals = {"猫", "10", null};
            final long[] uNs = {-1_000L, 0L, Numbers.LONG_NULL};
            final long[] nVals = {-1_001L, 1L, Numbers.LONG_NULL};
            final StringSink expected = new StringSink();
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                final String q = "(SELECT v FROM sc_right)";
                final String ns = "(SELECT n FROM sc_right)";
                final String txt = "(SELECT t FROM sc_right)";
                expected.clear();
                expected.put("column\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5\n");
                for (int r = 0; r < 3; r++) {
                    expected.put(evalStrOp(sVals[r], "猫", op))
                            .put('\t').put(evalStrOp("猫", sVals[r], op))
                            .put('\t').put(evalLongOp(uNs[r], -1_001L, op))
                            .put('\t').put(evalLongOp(-1_001L, uNs[r], op))
                            .put('\t').put(evalLongOp(nVals[r], 0L, op))
                            .put('\t').put(evalLongOp(0L, nVals[r], op))
                            .put('\n');
                }
                assertBatch("SELECT s" + op + q + "," + q + op + "s,u" + op + ns + "," + ns + op + "u,n" + op + txt
                        + "," + txt + op + "n FROM sc_text", expected.toString(), null);
            }
            for (String op : new String[]{"=", "!=", "<>"}) {
                final boolean ne = !"=".equals(op);
                expected.clear();
                expected.put("column\tcolumn1\n");
                for (int r = 0; r < 3; r++) {
                    expected.put(ne).put('\t').put(ne).put('\n');
                }
                assertBatch("SELECT NULL" + op + "(SELECT n FROM sc_right),(SELECT n FROM sc_right)" + op + "NULL FROM sc_text",
                        expected.toString(), null);
            }
            assertBatch("SELECT s=(SELECT 10L),NULL=(SELECT n FROM sc_right),NULL!=(SELECT 1L) FROM sc_text", """
                    column\tcolumn1\tcolumn2
                    false\tfalse\ttrue
                    true\tfalse\ttrue
                    false\tfalse\ttrue
                    """, null);
            execute("TRUNCATE TABLE sc_right");
            assertBatch("SELECT u=(SELECT n FROM sc_right),v=(SELECT v FROM sc_right) FROM sc_text", """
                    column\tcolumn1
                    false\tfalse
                    false\tfalse
                    true\ttrue
                    """, null);
            execute("INSERT INTO sc_right VALUES ('bad',1,'bad')");
            for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                for (String subquery : new String[]{"(SELECT t FROM sc_right)", "(SELECT v FROM sc_right)"}) {
                    for (String predicate : new String[]{"n " + op + " " + subquery, subquery + " " + op + " n"}) {
                        final String sql = "SELECT " + predicate + " FROM sc_text";
                        assertBatchFails(sql, "the cursor selected invalid timestamp value: bad");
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
                assertBatch("SELECT case when i=2 then c when i=1 then k else " + a + " end, "
                        + "case k when '猫' then c when 'cat' then " + b + " else " + a + " end, "
                        + "coalesce(" + a + ",k,c), nullif(" + a + "," + b + "), lower(coalesce(" + a + "," + b + ")), "
                        + "length(case when i=1 then " + b + " else " + a + " end) FROM txt_choice", """
                        switch\tswitch1\tcoalesce\tnullif\tlower\tlength
                        猫\t猫\tcat\tcat\tcat\t1
                        \t\t\t\t\t0
                        \t\tcat\t\t\t-1
                        猫\t猫\t猫\t猫\t猫\t1
                        """, null);
                assertBatch("SELECT nullif(" + a + ",case when i=3 then c::int" + cast + " else " + b + " end),"
                        + "case when i<3 then " + a + " else " + b + " end FROM txt_choice", """
                        nullif\tcase
                        cat\tcat
                        \t
                        \t
                        猫\tcat
                        """, null);
            }
            bindVariableService.setStr("txt", null);
            final String bound = "SELECT case when i=3 then :txt else s end, coalesce(v,:txt), nullif(k,:txt) FROM txt_choice";
            final String[] sVals = {"cat", "", null, "猫"};
            final String[] vVals = {"猫", "", null, "cat"};
            final String[] kVals = {"猫", null, "cat", "dog"};
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory batch = select(bound)) {
                    final StringSink expected = new StringSink();
                    for (String value : new String[]{null, "cat", "猫", "", null}) {
                        bindVariableService.setStr("txt", value);
                        expected.clear();
                        expected.put("switch\tcoalesce\tnullif\n");
                        for (int r = 0; r < 4; r++) {
                            final String c0 = r == 2 ? value : sVals[r];
                            final String c1 = vVals[r] != null ? vVals[r] : value;
                            final String c2 = (kVals[r] == null || kVals[r].equals(value)) ? null : kVals[r];
                            expected.put(c0 == null ? "" : c0)
                                    .put('\t').put(c1 == null ? "" : c1)
                                    .put('\t').put(c2 == null ? "" : c2).put('\n');
                        }
                        TestUtils.assertEquals(String.valueOf(value), expected, outcome(batch));
                    }
                }
            });
            final Rnd rnd = new Rnd(42, 7);
            final Utf8StringSink varSink = new Utf8StringSink();
            final StringSink expectedRnd = new StringSink();
            expectedRnd.put("coalesce\tswitch\trnd_int\n");
            for (int r = 0; r < 4; r++) {
                final CharSequence c0 = sVals[r] != null ? sVals[r] : nextRndStr(rnd, 2, 5, 0);
                final CharSequence c1;
                if (r == 0) {
                    c1 = nextRndVarchar(rnd, 2, 5, 0, varSink) ? varSink.toString() : "";
                } else {
                    c1 = vVals[r] == null ? "" : vVals[r];
                }
                final int c2 = rnd.nextInt();
                expectedRnd.put(c0 == null ? "" : c0).put('\t').put(c1).put('\t').put(c2).put('\n');
            }
            assertBatchWithSeed("SELECT coalesce(s,rnd_str(2,5,0)),case when i=1 then rnd_varchar(2,5,0) else v end,rnd_int() FROM txt_choice",
                    42, 7, expectedRnd.toString());
        });
    }

    @Test
    public void testTimestampClauseProvesNoOrder() throws Exception {
        assertBatchTimestampClauseProvesNoOrder(1);
    }

    @Test
    public void testTimestampClauseProvesNoOrderToDrivers() throws Exception {
        assertBatchTimestampClauseProvesNoOrder(4);
    }

    @Test
    public void testTouchInParallelFilter() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE src (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO src VALUES (1, '2024-01-01'), (2, '2024-01-02')", context);
            engine.execute("CREATE TABLE r AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // 2 daily partitions x 2 fixed-width columns = 4 data pages -> {"data_pages": 4, "index_key_pages":0, "index_values_pages": 0} (length 63)
            TestUtils.assertEquals("touch\n{\"data_pages\": 4, \"index_key_pages\":0, \"index_values_pages\": 0}\n",
                    printRows(compiler, context, "SELECT touch(SELECT * FROM src)", QueryEngine.BATCH));
            // the filter's drivers each touch the frames of their own copy of the sub-query
            TestUtils.assertEquals("count\n237000\n",
                    printRows(compiler, context, "SELECT count(*) FROM r WHERE x > length(touch(SELECT * FROM src)) * 1_000", QueryEngine.BATCH));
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
            assertBatch("SELECT r.id, u.value FROM r, UNNEST(r.arr) u", """
                    id\tvalue
                    1\t1.5
                    1\t-2.0
                    1\tnull
                    null\t0.0
                    5\t3.0
                    5\t4.0
                    5\t5.0
                    5\t6.0
                    """, null);
            assertBatch("SELECT * FROM r CROSS JOIN UNNEST(r.arr, r.m) WITH ORDINALITY u(a, b, n)", """
                    id\ts\tarr\tm\tj\tts\ta\tb\tn
                    1\ta\t[1.5,-2.0,null]\t[[1.0,2.0],[3.0,4.0],[5.0,6.0]]\t[{"a": 1, "b": "x"}, {"a": -7, "b": null}]\t2024-01-01T00:00:00.000000Z\t1.5\t[1.0,2.0]\t1
                    1\ta\t[1.5,-2.0,null]\t[[1.0,2.0],[3.0,4.0],[5.0,6.0]]\t[{"a": 1, "b": "x"}, {"a": -7, "b": null}]\t2024-01-01T00:00:00.000000Z\t-2.0\t[3.0,4.0]\t2
                    1\ta\t[1.5,-2.0,null]\t[[1.0,2.0],[3.0,4.0],[5.0,6.0]]\t[{"a": 1, "b": "x"}, {"a": -7, "b": null}]\t2024-01-01T00:00:00.000000Z\tnull\t[5.0,6.0]\t3
                    3\tb\t[]\t[[7.0]]\t[]\t2024-01-02T00:00:00.000000Z\tnull\t[7.0]\t1
                    null\ta\t[0.0]\t[[8.0,9.0],[10.0,11.0]]\t[{"a": 2147483647, "b": "été"}, {"b": ""}, {"a": "z"}]\t2024-01-03T00:00:00.000000Z\t0.0\t[8.0,9.0]\t1
                    null\ta\t[0.0]\t[[8.0,9.0],[10.0,11.0]]\t[{"a": 2147483647, "b": "été"}, {"b": ""}, {"a": "z"}]\t2024-01-03T00:00:00.000000Z\tnull\t[10.0,11.0]\t2
                    5\tc\t[3.0,4.0,5.0,6.0]\t[]\tnot json\t2024-01-03T12:00:00.000000Z\t3.0\tnull\t1
                    5\tc\t[3.0,4.0,5.0,6.0]\t[]\tnot json\t2024-01-03T12:00:00.000000Z\t4.0\tnull\t2
                    5\tc\t[3.0,4.0,5.0,6.0]\t[]\tnot json\t2024-01-03T12:00:00.000000Z\t5.0\tnull\t3
                    5\tc\t[3.0,4.0,5.0,6.0]\t[]\tnot json\t2024-01-03T12:00:00.000000Z\t6.0\tnull\t4
                    """, "ts");
            assertBatch("SELECT r.ts, r.s, u.value FROM r, UNNEST(r.m) u", """
                    ts\ts\tvalue
                    2024-01-01T00:00:00.000000Z\ta\t[1.0,2.0]
                    2024-01-01T00:00:00.000000Z\ta\t[3.0,4.0]
                    2024-01-01T00:00:00.000000Z\ta\t[5.0,6.0]
                    2024-01-02T00:00:00.000000Z\tb\t[7.0]
                    2024-01-03T00:00:00.000000Z\ta\t[8.0,9.0]
                    2024-01-03T00:00:00.000000Z\ta\t[10.0,11.0]
                    """, "ts");
            assertBatch("SELECT r.id, a.value v, b.value w FROM r, UNNEST(r.m) a, UNNEST(a.value) b", """
                    id\tv\tw
                    1\t[1.0,2.0]\t1.0
                    1\t[1.0,2.0]\t2.0
                    1\t[3.0,4.0]\t3.0
                    1\t[3.0,4.0]\t4.0
                    1\t[5.0,6.0]\t5.0
                    1\t[5.0,6.0]\t6.0
                    3\t[7.0]\t7.0
                    null\t[8.0,9.0]\t8.0
                    null\t[8.0,9.0]\t9.0
                    null\t[10.0,11.0]\t10.0
                    null\t[10.0,11.0]\t11.0
                    """, null);
            assertBatch("SELECT r.id, u.a, u.b FROM r, UNNEST(r.j COLUMNS(a INT, b VARCHAR)) u", """
                    id\ta\tb
                    1\t1\tx
                    1\t-7\t
                    null\t2147483647\tété
                    null\tnull\t
                    null\tnull\t
                    """, null);
            assertBatch("SELECT value FROM UNNEST(ARRAY[1.0, NULL, 3.0])", """
                    value
                    1.0
                    null
                    3.0
                    """, null);
            assertBatch("SELECT * FROM UNNEST(ARRAY[1.0, 2.0], ARRAY[[5.0], [6.0], [7.0]]) WITH ORDINALITY", """
                    value1\tvalue2\tordinality
                    1.0\t[5.0]\t1
                    2.0\t[6.0]\t2
                    null\t[7.0]\t3
                    """, null);
            assertBatch("SELECT r.id, u.value FROM r, UNNEST(r.arr) u WHERE u.value > 0 OR r.id IS NULL", """
                    id\tvalue
                    1\t1.5
                    null\t0.0
                    5\t3.0
                    5\t4.0
                    5\t5.0
                    5\t6.0
                    """, null);
            assertBatch("SELECT r.s, count() c, sum(u.value) t FROM r, UNNEST(r.arr) u ORDER BY r.s", """
                    s\tc\tt
                    a\t4\t-0.5
                    c\t4\t18.0
                    """, null);
            assertBatch("SELECT r.id, u.value FROM r, UNNEST(r.arr) u ORDER BY u.value DESC, r.id LIMIT 4", """
                    id\tvalue
                    5\t6.0
                    5\t5.0
                    5\t4.0
                    5\t3.0
                    """, null);
        });
    }

    @Test
    public void testUntypedEmptyArrayShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arr_t AS (SELECT x FROM long_sequence(3))");
            for (String array : new String[]{"ARRAY[ARRAY[], ARRAY[]]", "ARRAY[ARRAY[], ARRAY[], ARRAY[], ARRAY[]]"}) {
                assertBatch("SELECT " + array + " AS v FROM arr_t", "v\n[]\n[]\n[]\n", null);
            }
            assertBatch("SELECT r.v FROM long_sequence(4) l LEFT JOIN (SELECT x, ARRAY[ARRAY[], ARRAY[]] v FROM arr_t) r ON l.x = r.x ORDER BY l.x",
                    "v\n[]\n[]\n[]\nnull\n", null);
            assertBatch("SELECT ARRAY[ARRAY[ARRAY[], ARRAY[]], ARRAY[ARRAY[], ARRAY[]]] FROM arr_t", "ARRAY\n[]\n[]\n[]\n", null);
            final String values = "SELECT x, ARRAY[ARRAY[], ARRAY[]] AS v FROM arr_t UNION ALL SELECT -x, ARRAY[ARRAY[], ARRAY[], ARRAY[], ARRAY[]] FROM arr_t";
            final String sql = "SELECT x, v FROM (" + values + ") ORDER BY x";
            assertBatch(sql, "x\tv\n-3\t[]\n-2\t[]\n-1\t[]\n1\t[]\n2\t[]\n3\t[]\n", null);
            assertBatch("SELECT v FROM (" + sql + ") LIMIT -4, -1", "v\n[]\n[]\n[]\n", null);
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
            execute("CREATE TABLE s AS (SELECT (x % 5)::INT k, x v FROM long_sequence(13))");
            withQueryEngine(QueryEngine.BATCH, () ->
                    Assert.assertEquals(3_000, update("UPDATE t SET v = s.v FROM s WHERE t.k = s.k AND t.k IN (1,2,4)"))
            );
            // each updated row takes the value of one of the rows it matches, which have distinct values, and no other changes
            assertBatch("SELECT count() FROM t JOIN s ON t.k = s.k AND t.v = s.v", "count\n3000\n", null);
            assertBatch("SELECT count() FROM t WHERE k IN (0, 3) AND v = 0", "count\n2000\n", null);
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
                        final String expected = keyed ? """
                                k\tstamp
                                null\t
                                0\t1970-01-02T00:00:00.987654321Z
                                1\t1970-01-02T00:00:00.987654321Z
                                2\t1970-01-02T00:00:00.987654321Z
                                3\t1970-01-03T00:00:00.123456789Z
                                """ : "stamp\n1970-01-03T00:00:00.123456789Z\n";
                        context.getBindVariableService().setLong("skip", -1);
                        assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setParallelGroupByEnabled(true);
                        context.setQueryEngine(QueryEngine.BATCH);
                        context.getBindVariableService().setLong("skip", -1);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> printFactoryRows(factory, context));
                            TestUtils.assertContains(error.getFlyweightMessage(), "intermediate_bad");
                            context.getBindVariableService().setLong("skip", 128);
                            final String rows = printFactoryRows(factory, context);
                            TestUtils.assertEquals(sql, expected, rows);
                            final StringSink budgetRows = new StringSink();
                            Assert.assertNull(sql, memoryFloorRows(factory, context, 512, budgetRows));
                            for (long limit : new long[]{1L << 20, 0}) {
                                Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, budgetRows));
                                TestUtils.assertEquals(sql, expected, budgetRows);
                            }
                        } finally {
                            context.setParallelGroupByEnabled(true);
                            context.setQueryEngine(previousEngine);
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
            final var values = new DoubleArrayParser();
            withQueryEngine(QueryEngine.BATCH, () -> {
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
            });
        });
    }

    @Test
    public void testWeakArrayResultCast() throws Exception {
        assertMemoryLeak(() -> {
            final var values = new DoubleArrayParser();
            withQueryEngine(QueryEngine.BATCH, () -> {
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
            });
        });
    }

    @Test
    public void testWeakElementwiseArrayResultCast() throws Exception {
        assertMemoryLeak(() -> {
            final var values = new DoubleArrayParser();
            withQueryEngine(QueryEngine.BATCH, () -> {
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
            });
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
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory batch = select(query)) {
                    final StringSink uuidSink = new StringSink();
                    final StringSink actual = new StringSink();
                    for (int i = 0; i < 3; i++) {
                        bindVariableService.setUuid(0, i, i + 22);
                        bindVariableService.setBoolean(1, i == 1);
                        if (i == 1) {
                            printRowsBeforeError(batch, actual);
                            TestUtils.assertEquals(
                                    "\t('1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000Z')\n"
                                            + "error: invalid interval boundaries\n",
                                    actual
                            );
                        } else {
                            uuidSink.clear();
                            new Uuid(i, i + 22).toSink(uuidSink);
                            TestUtils.assertEquals(
                                    "u\ti\n"
                                            + "\t('1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000Z')\n"
                                            + uuidSink + "\t('1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000Z')\n"
                                            + "\t('1970-01-01T00:00:00.000Z', '1970-01-01T00:00:00.000Z')\n",
                                    outcome(batch)
                            );
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testWideConditionalKernels() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(35, "DAY");
            final String[] cols = {"decimal8", "decimal16", "decimal32", "decimal64", "decimal128", "decimal256",
                    "geobyte", "geoshort", "geoint", "geolong", "uuid", "long128", "long256", "binary", "array"};
            final int n = 35;
            final boolean[] aBool = new boolean[n];
            final String[][] colStrs = new String[cols.length][n];
            final String[] aStr = new String[n];
            final String[] aVar = new String[n];
            final long[] aBinLen = new long[n];
            final int[] aArrDim1 = new int[n];
            final long[] aUuidLo = new long[n];
            final long[] aUuidHi = new long[n];
            final long[] tsCol = new long[n];
            final BigDecimal[] d8 = new BigDecimal[n];
            final BigDecimal[] d16 = new BigDecimal[n];
            final BigDecimal[] d32 = new BigDecimal[n];
            final BigDecimal[] d64 = new BigDecimal[n];
            final BigDecimal[] d128 = new BigDecimal[n];
            final BigDecimal[] d256 = new BigDecimal[n];
            final StringBuilder selectCols = new StringBuilder("SELECT a_boolean, a_string, a_varchar, ts");
            for (String col : cols) {
                selectCols.append(", a_").append(col);
            }
            selectCols.append(" FROM all_types");
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory f = select(selectCols.toString()); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final Record rec = c.getRecord();
                    final RecordMetadata meta = f.getMetadata();
                    final StringSink cell = new StringSink();
                    int idx = 0;
                    while (c.hasNext()) {
                        aBool[idx] = rec.getBool(0);
                        final CharSequence sv = rec.getStrA(1);
                        aStr[idx] = sv != null ? sv.toString() : null;
                        final Utf8Sequence vv = rec.getVarcharA(2);
                        aVar[idx] = vv != null ? vv.toString() : null;
                        tsCol[idx] = rec.getTimestamp(3);
                        for (int ci = 0; ci < cols.length; ci++) {
                            cell.clear();
                            CursorPrinter.printColumn(rec, meta, 4 + ci, cell);
                            colStrs[ci][idx] = cell.toString();
                        }
                        d8[idx] = colStrs[0][idx].isEmpty() ? null : new BigDecimal(colStrs[0][idx]);
                        d16[idx] = colStrs[1][idx].isEmpty() ? null : new BigDecimal(colStrs[1][idx]);
                        d32[idx] = colStrs[2][idx].isEmpty() ? null : new BigDecimal(colStrs[2][idx]);
                        d64[idx] = colStrs[3][idx].isEmpty() ? null : new BigDecimal(colStrs[3][idx]);
                        d128[idx] = colStrs[4][idx].isEmpty() ? null : new BigDecimal(colStrs[4][idx]);
                        d256[idx] = colStrs[5][idx].isEmpty() ? null : new BigDecimal(colStrs[5][idx]);
                        aUuidLo[idx] = rec.getLong128Lo(4 + 10);
                        aUuidHi[idx] = rec.getLong128Hi(4 + 10);
                        aBinLen[idx] = rec.getBinLen(4 + 13);
                        final ArrayView av = rec.getArray(4 + 14, meta.getColumnType(4 + 14));
                        aArrDim1[idx] = av.isNull() ? Numbers.INT_NULL : av.getDimLen(0);
                        idx++;
                    }
                    Assert.assertEquals(n, idx);
                }
            });
            final StringSink expected = new StringSink();
            for (int ci = 0; ci < cols.length; ci++) {
                final String col = cols[ci];
                final String value = "a_" + col;
                final String selected = "case when a_boolean then " + value + " end";
                final String nullStr = col.equals("array") ? "null" : "";
                expected.clear();
                expected.put("case\tswitch\n");
                for (int r = 0; r < n; r++) {
                    expected.put(aBool[r] ? colStrs[ci][r] : nullStr).put('\t')
                            .put(!aBool[r] ? colStrs[ci][r] : nullStr).put('\n');
                }
                assertBatch("SELECT " + selected + ", case a_boolean when false then " + value + " end FROM all_types",
                        expected.toString(), null);
                if (!col.equals("long128") && !col.equals("binary") && !col.equals("array")) {
                    expected.clear();
                    expected.put("coalesce\n");
                    for (int r = 0; r < n; r++) {
                        expected.put(colStrs[ci][r]).put('\n');
                    }
                    assertBatch("SELECT coalesce(" + selected + "," + value + ") FROM all_types", expected.toString(), null);
                }
                if (col.startsWith("decimal") || col.equals("long256")) {
                    expected.clear();
                    expected.put("nullif\n");
                    for (int r = 0; r < n; r++) {
                        expected.put(aBool[r] ? "" : colStrs[ci][r]).put('\n');
                    }
                    assertBatch("SELECT nullif(" + value + "," + selected + ") FROM all_types", expected.toString(), null);
                }
            }
            // Seeded random wide conditional queries (seed 42, 7).
            // Top-level volatile projections run through BatchLazyProjection over Java's UuidCaseFunction,
            // where getLong128Lo and getLong128Hi each evaluate the CASE condition independently.
            final Rnd rnd = new Rnd(42, 7);
            final StringSink fmt = new StringSink();
            expected.clear();
            expected.put("case\trnd_int\n");
            for (int r = 0; r < n; r++) {
                final long lo = rnd.nextBoolean()
                        ? aUuidLo[r]
                        : (rnd.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
                final long hi = rnd.nextBoolean()
                        ? aUuidHi[r]
                        : (rnd.nextLong() & 0xFFFF_FFFF_FFFF_0FFFL) | 0x4000L;
                if (!Uuid.isNull(lo, hi)) {
                    new Uuid(lo, hi).toSink(expected);
                }
                expected.put('\t').put(rnd.nextInt()).put('\n');
            }
            assertBatchWithSeed("SELECT case when rnd_boolean() then a_uuid else rnd_uuid4() end,rnd_int() FROM all_types",
                    42, 7, expected.toString());

            rnd.reset(42, 7);
            final Long256Impl l256 = new Long256Impl();
            expected.clear();
            expected.put("coalesce\tnullif\trnd_long\n");
            for (int r = 0; r < n; r++) {
                if (!colStrs[10][r].isEmpty()) {
                    expected.put(colStrs[10][r]);
                } else {
                    appendRndUuid4(expected, rnd);
                }
                expected.put('\t');
                l256.fromRnd(rnd);
                fmt.clear();
                Numbers.appendLong256(l256, fmt);
                if (!fmt.toString().equals(colStrs[12][r])) {
                    expected.put(fmt);
                }
                expected.put('\t').put(rnd.nextLong()).put('\n');
            }
            assertBatchWithSeed("SELECT coalesce(a_uuid,rnd_uuid4()),nullif(rnd_long256(),a_long256),rnd_long() FROM all_types",
                    42, 7, expected.toString());

            rnd.reset(42, 7);
            expected.clear();
            expected.put("coalesce\tnullif\trnd_long\n");
            for (int r = 0; r < n; r++) {
                final int ri = rnd.nextInt();
                if (ri != Numbers.INT_NULL) {
                    expected.put(BigDecimal.valueOf(ri).setScale(5).toPlainString());
                } else if (d128[r] != null) {
                    expected.put(d128[r].toPlainString());
                }
                expected.put('\t');
                if (d256[r] != null) {
                    final long rl = rnd.nextLong();
                    if (rl == Numbers.LONG_NULL || d256[r].compareTo(BigDecimal.valueOf(rl)) != 0) {
                        expected.put(d256[r].toPlainString());
                    }
                }
                expected.put('\t').put(rnd.nextLong()).put('\n');
            }
            assertBatchWithSeed("SELECT coalesce(rnd_int(),a_decimal128),nullif(a_decimal256,rnd_long()),rnd_long() FROM all_types",
                    42, 7, expected.toString());

            expected.clear();
            expected.put("coalesce\tcoalesce1\n");
            for (int r = 0; r < n; r++) {
                final String u0 = parseUuidOrNull(aStr[r]);
                final String u1 = parseUuidOrNull(aVar[r]);
                expected.put(u0 != null ? u0 : colStrs[10][r]).put('\t')
                        .put(u1 != null ? u1 : colStrs[10][r]).put('\n');
            }
            assertBatch("SELECT coalesce(a_string,a_uuid),coalesce(a_varchar,a_uuid) FROM all_types", expected.toString(), null);

            expected.clear();
            expected.put("nullif\tcoalesce\tcase\tcase1\n");
            for (int r = 0; r < n; r++) {
                if (d64[r] != null && (d16[r] == null || d64[r].compareTo(d16[r]) != 0)) {
                    expected.put(d64[r].setScale(4).toPlainString());
                }
                expected.put('\t');
                if (d32[r] != null) {
                    expected.put(d32[r].setScale(4).toPlainString());
                } else if (d64[r] != null) {
                    expected.put(d64[r].setScale(4).toPlainString());
                }
                expected.put('\t');
                if (aBool[r]) {
                    if (d8[r] != null) {
                        expected.put(d8[r].setScale(5).toPlainString());
                    }
                } else if (d128[r] != null) {
                    expected.put(d128[r].setScale(5).toPlainString());
                }
                expected.put('\t').put(aBool[r] ? colStrs[10][r] : "00000000-0000-0000-0000-000000000001").put('\n');
            }
            assertBatch("SELECT nullif(a_decimal64,a_decimal16), coalesce(a_decimal32,a_decimal64), "
                            + "case when a_boolean then a_decimal8 else a_decimal128 end, "
                            + "case when a_boolean then a_uuid else '00000000-0000-0000-0000-000000000001' end FROM all_types",
                    expected.toString(), null);

            expected.clear();
            expected.put("coalesce\n");
            for (int r = 0; r < n; r++) {
                if (aBool[r]) {
                    final String tsMs = MicrosTimestampDriver.INSTANCE.toMSecString(tsCol[r]);
                    expected.put("('").put(tsMs).put("', '").put(tsMs).put("')\n");
                } else {
                    expected.put("('2024-01-01T00:00:00.000Z', '2024-01-02T00:00:00.000Z')\n");
                }
            }
            assertBatch("SELECT coalesce(case when a_boolean then interval(ts, ts) end, "
                    + "interval('2024-01-01'::timestamp,'2024-01-02'::timestamp)) FROM all_types", expected.toString(), null);

            expected.clear();
            expected.put("column\tcolumn1\tlength\tdim_length\n");
            for (int r = 0; r < n; r++) {
                expected.put(aBool[r] || colStrs[10][r].isEmpty())
                        .put('\t').put(aBool[r] || colStrs[12][r].isEmpty())
                        .put('\t').put(aBool[r] ? aBinLen[r] : -1L)
                        .put('\t').put(aBool[r] ? aArrDim1[r] : Numbers.INT_NULL).put('\n');
            }
            assertBatch("SELECT (case when a_boolean then a_uuid end) = a_uuid, "
                            + "(case when a_boolean then a_long256 end) = a_long256, "
                            + "length(case when a_boolean then a_binary end), dim_length(case when a_boolean then a_array end,1) FROM all_types",
                    expected.toString(), null);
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
            assertBatch("select count(), min(id), max(id) from dest", "count\tmin\tmax\n2049\t1\t2049\n", null);
        });
    }

    private static void appendCastFromFloat(StringSink sink, float f, String target) {
        switch (target) {
            case "BYTE" ->
                    sink.put(Numbers.isNull(f) || f > Byte.MAX_VALUE || f < Byte.MIN_VALUE ? (byte) 0 : (byte) f);
            case "SHORT" ->
                    sink.put(Numbers.isNull(f) || f > Short.MAX_VALUE || f < Short.MIN_VALUE ? (short) 0 : (short) f);
            case "INT" ->
                    sink.put(Numbers.isNull(f) || f > Integer.MAX_VALUE || f < Integer.MIN_VALUE ? Numbers.INT_NULL : (int) f);
            case "LONG" ->
                    sink.put(Numbers.isNull(f) || f > Long.MAX_VALUE || f < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) f);
            // PG-style ::FLOAT casts to DOUBLE (see SqlParser.rewritePgCast)
            case "FLOAT", "DOUBLE" -> appendDouble(sink, (double) f);
            case "DATE" ->
                    DateFormatUtils.appendDateTime(sink, Numbers.isNull(f) || f > Long.MAX_VALUE || f < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) f);
            case "TIMESTAMP" ->
                    MicrosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(f) || f > Long.MAX_VALUE || f < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) f);
            case "TIMESTAMP_NS" ->
                    NanosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(f) || f > Long.MAX_VALUE || f < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) f);
            default -> throw new AssertionError(target);
        }
    }

    private static void appendCastFromLong(StringSink sink, long v, boolean isNull, String target) {
        switch (target) {
            case "BYTE" -> sink.put(isNull ? (byte) 0 : (byte) v);
            case "SHORT" -> sink.put(isNull ? (short) 0 : (short) v);
            case "INT" -> sink.put(isNull ? Numbers.INT_NULL : (int) v);
            case "LONG" -> sink.put(isNull ? Numbers.LONG_NULL : v);
            // PG-style ::FLOAT casts to DOUBLE (see SqlParser.rewritePgCast)
            case "FLOAT", "DOUBLE" -> appendDouble(sink, isNull ? Double.NaN : (double) v);
            case "DATE" -> DateFormatUtils.appendDateTime(sink, isNull ? Numbers.LONG_NULL : v);
            case "TIMESTAMP" -> MicrosTimestampDriver.INSTANCE.append(sink, isNull ? Numbers.LONG_NULL : v);
            case "TIMESTAMP_NS" -> NanosTimestampDriver.INSTANCE.append(sink, isNull ? Numbers.LONG_NULL : v);
            case "DECIMAL(18, 2)" -> {
                if (!isNull) {
                    Decimals.append(v * 100L, 18, 2, sink);
                }
            }
            default -> throw new AssertionError(target);
        }
    }

    private static void appendDouble(StringSink sink, double v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static void appendFloat(StringSink sink, float v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static void appendPrimitiveCast(
            StringSink sink,
            char column,
            String target,
            boolean b,
            byte y,
            short s,
            char c,
            int iv,
            long lv,
            float fv,
            double dv,
            long time
    ) {
        switch (column) {
            case 'b' -> {
                switch (target) {
                    case "boolean" -> sink.put(b);
                    case "byte" -> sink.put((byte) (b ? 1 : 0));
                    case "short" -> sink.put((short) (b ? 1 : 0));
                    case "char" -> sink.put(b ? 'T' : 'F');
                    case "int" -> sink.put(b ? 1 : 0);
                    case "long" -> sink.put(b ? 1L : 0L);
                    case "float4" -> appendFloat(sink, b ? 1.0f : 0.0f);
                    case "double" -> appendDouble(sink, b ? 1.0 : 0.0);
                    case "date" -> DateFormatUtils.appendDateTime(sink, b ? 1L : 0L);
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, b ? 1L : 0L);
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, b ? 1L : 0L);
                    default -> throw new AssertionError(target);
                }
            }
            case 'y' -> {
                switch (target) {
                    case "boolean" -> sink.put(y != 0);
                    case "byte" -> sink.put(y);
                    case "short" -> sink.put((short) y);
                    case "char" -> {
                        final char ch = (char) y;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put((int) y);
                    case "long" -> sink.put((long) y);
                    case "float4" -> appendFloat(sink, (float) y);
                    case "double" -> appendDouble(sink, (double) y);
                    case "date" -> DateFormatUtils.appendDateTime(sink, y);
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, y);
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, y);
                    default -> throw new AssertionError(target);
                }
            }
            case 's' -> {
                switch (target) {
                    case "boolean" -> sink.put(s != 0);
                    case "byte" -> sink.put((byte) s);
                    case "short" -> sink.put(s);
                    case "char" -> {
                        final char ch = (char) s;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put((int) s);
                    case "long" -> sink.put((long) s);
                    case "float4" -> appendFloat(sink, (float) s);
                    case "double" -> appendDouble(sink, (double) s);
                    case "date" -> DateFormatUtils.appendDateTime(sink, s);
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, s);
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, s);
                    default -> throw new AssertionError(target);
                }
            }
            case 'c' -> {
                final int digit = c - '0';
                switch (target) {
                    case "boolean" -> sink.put(c == '1');
                    case "byte" -> sink.put((byte) digit);
                    case "short" -> sink.put((short) digit);
                    case "char" -> {
                        if (c > 0) {
                            sink.put(c);
                        }
                    }
                    case "int" -> sink.put(digit);
                    case "long" -> sink.put((long) digit);
                    case "float4" -> appendFloat(sink, (float) digit);
                    case "double" -> appendDouble(sink, (double) digit);
                    case "date" -> DateFormatUtils.appendDateTime(sink, digit);
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, digit);
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, digit);
                    default -> throw new AssertionError(target);
                }
            }
            case 'i' -> {
                switch (target) {
                    case "boolean" -> sink.put(iv != Numbers.INT_NULL && iv != 0);
                    case "byte" -> sink.put(iv == Numbers.INT_NULL ? (byte) 0 : (byte) iv);
                    case "short" -> sink.put(iv == Numbers.INT_NULL ? (short) 0 : (short) iv);
                    case "char" -> {
                        final char ch = iv != Numbers.INT_NULL ? (char) iv : 0;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put(iv);
                    case "long" -> sink.put(Numbers.intToLong(iv));
                    case "float4" -> appendFloat(sink, iv != Numbers.INT_NULL ? (float) iv : Float.NaN);
                    case "double" -> appendDouble(sink, iv != Numbers.INT_NULL ? (double) iv : Double.NaN);
                    case "date" -> DateFormatUtils.appendDateTime(sink, Numbers.intToLong(iv));
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, Numbers.intToLong(iv));
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, Numbers.intToLong(iv));
                    default -> throw new AssertionError(target);
                }
            }
            case 'l' -> {
                switch (target) {
                    case "boolean" -> sink.put(lv != Numbers.LONG_NULL && lv != 0);
                    case "byte" -> sink.put(lv != Numbers.LONG_NULL ? (byte) lv : (byte) 0);
                    case "short" -> sink.put(lv != Numbers.LONG_NULL ? (short) lv : (short) 0);
                    case "char" -> {
                        final char ch = lv != Numbers.LONG_NULL ? (char) lv : 0;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put(lv == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) lv);
                    case "long" -> sink.put(lv);
                    case "float4" -> appendFloat(sink, Numbers.longToFloat(lv));
                    case "double" -> appendDouble(sink, lv == Numbers.LONG_NULL ? Double.NaN : (double) lv);
                    case "date" -> DateFormatUtils.appendDateTime(sink, lv);
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, lv);
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, lv);
                    default -> throw new AssertionError(target);
                }
            }
            case 'f' -> {
                switch (target) {
                    case "boolean" -> sink.put(!Numbers.isNull(fv) && Math.signum(fv) != 0);
                    case "byte" ->
                            sink.put(Numbers.isNull(fv) || fv > Byte.MAX_VALUE || fv < Byte.MIN_VALUE ? (byte) 0 : (byte) fv);
                    case "short" ->
                            sink.put(Numbers.isNull(fv) || fv > Short.MAX_VALUE || fv < Short.MIN_VALUE ? (short) 0 : (short) fv);
                    case "char" -> {
                        final char ch = (char) fv;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" ->
                            sink.put(Numbers.isNull(fv) || fv > Integer.MAX_VALUE || fv < Integer.MIN_VALUE ? Numbers.INT_NULL : (int) fv);
                    case "long" ->
                            sink.put(Numbers.isNull(fv) || fv > Long.MAX_VALUE || fv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) fv);
                    case "float4" -> appendFloat(sink, fv);
                    case "double" -> appendDouble(sink, (double) fv);
                    case "date" ->
                            DateFormatUtils.appendDateTime(sink, Numbers.isNull(fv) || fv > Long.MAX_VALUE || fv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) fv);
                    case "timestamp" ->
                            MicrosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(fv) || fv > Long.MAX_VALUE || fv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) fv);
                    case "timestamp_ns" ->
                            NanosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(fv) || fv > Long.MAX_VALUE || fv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) fv);
                    default -> throw new AssertionError(target);
                }
            }
            case 'd' -> {
                switch (target) {
                    case "boolean" -> sink.put(!Numbers.isNull(dv) && Math.signum(dv) != 0);
                    case "byte" ->
                            sink.put(Numbers.isNull(dv) || dv > Byte.MAX_VALUE || dv < Byte.MIN_VALUE ? (byte) 0 : (byte) dv);
                    case "short" ->
                            sink.put(Numbers.isNull(dv) || dv > Short.MAX_VALUE || dv < Short.MIN_VALUE ? (short) 0 : (short) dv);
                    case "char" -> {
                        final char ch = (char) dv;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" ->
                            sink.put(Numbers.isNull(dv) || dv > Integer.MAX_VALUE || dv < Integer.MIN_VALUE ? Numbers.INT_NULL : (int) dv);
                    case "long" ->
                            sink.put(Numbers.isNull(dv) || dv > Long.MAX_VALUE || dv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) dv);
                    case "float4" ->
                            appendFloat(sink, Numbers.isNull(dv) || dv > Float.MAX_VALUE || dv < -Float.MAX_VALUE ? Float.NaN : (float) dv);
                    case "double" -> appendDouble(sink, dv);
                    case "date" ->
                            DateFormatUtils.appendDateTime(sink, Numbers.isNull(dv) || dv > Long.MAX_VALUE || dv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) dv);
                    case "timestamp" ->
                            MicrosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(dv) || dv > Long.MAX_VALUE || dv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) dv);
                    case "timestamp_ns" ->
                            NanosTimestampDriver.INSTANCE.append(sink, Numbers.isNull(dv) || dv > Long.MAX_VALUE || dv < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) dv);
                    default -> throw new AssertionError(target);
                }
            }
            case 'm' -> {
                switch (target) {
                    case "boolean" -> sink.put(time != Numbers.LONG_NULL && time != 0);
                    case "byte" -> sink.put(time != Numbers.LONG_NULL ? (byte) time : (byte) 0);
                    case "short" -> sink.put(time != Numbers.LONG_NULL ? (short) time : (short) 0);
                    case "char" -> {
                        final char ch = time != Numbers.LONG_NULL ? (char) time : 0;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put(time == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) time);
                    case "long" -> sink.put(time);
                    case "float4" -> appendFloat(sink, Numbers.longToFloat(time));
                    case "double" -> appendDouble(sink, time == Numbers.LONG_NULL ? Double.NaN : (double) time);
                    case "date" -> DateFormatUtils.appendDateTime(sink, time);
                    case "timestamp" ->
                            MicrosTimestampDriver.INSTANCE.append(sink, MicrosTimestampDriver.INSTANCE.fromDate(time));
                    case "timestamp_ns" ->
                            NanosTimestampDriver.INSTANCE.append(sink, NanosTimestampDriver.INSTANCE.fromDate(time));
                    default -> throw new AssertionError(target);
                }
            }
            case 'u' -> {
                switch (target) {
                    case "boolean" -> sink.put(time != Numbers.LONG_NULL && time != 0);
                    case "byte" -> sink.put(time != Numbers.LONG_NULL ? (byte) time : (byte) 0);
                    case "short" -> sink.put(time != Numbers.LONG_NULL ? (short) time : (short) 0);
                    case "char" -> {
                        final char ch = time != Numbers.LONG_NULL ? (char) time : 0;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put(time == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) time);
                    case "long" -> sink.put(time);
                    case "float4" -> appendFloat(sink, Numbers.longToFloat(time));
                    case "double" -> appendDouble(sink, time == Numbers.LONG_NULL ? Double.NaN : (double) time);
                    case "date" -> DateFormatUtils.appendDateTime(sink, MicrosTimestampDriver.INSTANCE.toDate(time));
                    case "timestamp" -> MicrosTimestampDriver.INSTANCE.append(sink, time);
                    case "timestamp_ns" ->
                            NanosTimestampDriver.INSTANCE.append(sink, NanosTimestampDriver.INSTANCE.from(time, ColumnType.TIMESTAMP_MICRO));
                    default -> throw new AssertionError(target);
                }
            }
            case 'n' -> {
                switch (target) {
                    case "boolean" -> sink.put(time != Numbers.LONG_NULL && time != 0);
                    case "byte" -> sink.put(time != Numbers.LONG_NULL ? (byte) time : (byte) 0);
                    case "short" -> sink.put(time != Numbers.LONG_NULL ? (short) time : (short) 0);
                    case "char" -> {
                        final char ch = time != Numbers.LONG_NULL ? (char) time : 0;
                        if (ch > 0) {
                            sink.put(ch);
                        }
                    }
                    case "int" -> sink.put(time == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) time);
                    case "long" -> sink.put(time);
                    case "float4" -> appendFloat(sink, Numbers.longToFloat(time));
                    case "double" -> appendDouble(sink, time == Numbers.LONG_NULL ? Double.NaN : (double) time);
                    case "date" -> DateFormatUtils.appendDateTime(sink, NanosTimestampDriver.INSTANCE.toDate(time));
                    case "timestamp" ->
                            MicrosTimestampDriver.INSTANCE.append(sink, MicrosTimestampDriver.INSTANCE.from(time, ColumnType.TIMESTAMP_NANO));
                    case "timestamp_ns" -> NanosTimestampDriver.INSTANCE.append(sink, time);
                    default -> throw new AssertionError(target);
                }
            }
            default -> throw new AssertionError(column);
        }
    }

    private static void appendRndUuid4(StringSink sink, Rnd rnd) {
        final long lo = (rnd.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
        final long hi = (rnd.nextLong() & 0xFFFF_FFFF_FFFF_0FFFL) | 0x4000L;
        new Uuid(lo, hi).toSink(sink);
    }

    private static void assertBatchOrderError(String sql, int position, String message, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            assertExceptionNoLeakCheck(sql, position, message, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertOpenFailuresReleaseSharedObjects(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String[][] cases
    ) throws Exception {
        final AtomicInteger steps = new AtomicInteger();
        final AtomicInteger failedStep = new AtomicInteger();
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            if (stage == BatchTestHooks.OPEN_STEP && steps.incrementAndGet() == failedStep.get()) {
                throw CairoException.nonCritical().put("injected open failure");
            }
        });
        try {
            for (String[] c : cases) {
                final String sql = c[0];
                final String expected = c[1];
                final boolean isUnordered = "unordered".equals(c[2]);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    int failures = 0;
                    for (int step = 1; ; step++) {
                        steps.set(0);
                        failedStep.set(step);
                        try {
                            final String rows = printFactoryRows(factory, context);
                            Assert.assertTrue(sql + ": step " + step + " failed nothing", steps.get() < step);
                            TestUtils.assertEquals(sql, expected, isUnordered ? sortedRows(rows) : rows);
                            break;
                        } catch (CairoException e) {
                            TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected open failure");
                            failures++;
                        } finally {
                            failedStep.set(0);
                        }
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        final String recovered = printFactoryRows(factory, context);
                        TestUtils.assertEquals(sql, expected, isUnordered ? sortedRows(recovered) : recovered);
                    }
                    Assert.assertTrue(sql, failures > 2);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
        }
    }

    private static void assertSymbolCountDoubleSum(
            String sql,
            String header,
            TreeMap<String, long[]> expectedCounts,
            Map<String, double[]> expectedSums,
            String actual
    ) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(sql + ": trailing newline", "", lines[lines.length - 1]);
        Assert.assertEquals(sql + ": header", header, lines[0]);
        Assert.assertEquals(sql + ": row count", expectedCounts.size(), lines.length - 2);
        int rowIdx = 1;
        for (Map.Entry<String, long[]> entry : expectedCounts.entrySet()) {
            final String key = entry.getKey();
            final String expectedKey = key == null ? "" : key;
            final String[] cols = lines[rowIdx++].split("\t", -1);
            Assert.assertEquals(sql + ": column count", 3, cols.length);
            Assert.assertEquals(sql + ": key", expectedKey, cols[0]);
            Assert.assertEquals(sql + ": count for " + expectedKey, Long.toString(entry.getValue()[0]), cols[1]);
            final double[] sumAcc = expectedSums.get(key);
            if (sumAcc == null || sumAcc[1] == 0) {
                Assert.assertEquals(sql + ": null sum for " + expectedKey, "null", cols[2]);
            } else {
                Assert.assertEquals(sql + ": sum for " + expectedKey, sumAcc[0], Double.parseDouble(cols[2]), 1e-9 * Math.max(1.0, Math.abs(sumAcc[0])));
            }
        }
    }

    private static long[][] computeTimestampClauseInputRows(int inputIndex) {
        final long[][] rows;
        switch (inputIndex) {
            case 0 -> {
                final Map<Long, Long> maxByKg = new HashMap<>();
                for (long x = 1; x <= 8_000; x++) {
                    final long key = ((x % 7) << 32) | (x % 5_000);
                    final long w = (x * 7_919L) % 100_003L;
                    maxByKg.merge(key, w, Math::max);
                }
                rows = new long[maxByKg.size()][2];
                int idx = 0;
                for (Map.Entry<Long, Long> e : maxByKg.entrySet()) {
                    rows[idx][0] = e.getKey() & 0xFFFF_FFFFL;
                    rows[idx][1] = e.getValue();
                    idx++;
                }
            }
            case 1 -> {
                final long[] maxByG = new long[3_000];
                Arrays.fill(maxByG, -1L);
                for (long x = 1; x <= 8_000; x++) {
                    final int g = (int) (x % 3_000);
                    final long w = (x * 7_919L) % 100_003L;
                    if (w > maxByG[g]) {
                        maxByG[g] = w;
                    }
                }
                int count = 0;
                for (long w : maxByG) {
                    if (w >= 0) {
                        count++;
                    }
                }
                rows = new long[count][2];
                int idx = 0;
                for (int g = 0; g < maxByG.length; g++) {
                    if (maxByG[g] >= 0) {
                        rows[idx][0] = g;
                        rows[idx][1] = maxByG[g];
                        idx++;
                    }
                }
            }
            case 2, 5, 6 -> {
                rows = new long[8_000][2];
                for (int x = 1; x <= 8_000; x++) {
                    rows[x - 1][0] = x;
                    rows[x - 1][1] = (x * 7_919L) % 100_003L;
                }
            }
            case 3 -> {
                rows = new long[6_999][2];
                int idx = 0;
                for (int x = 1; x <= 8_000; x++) {
                    if (x < 3_000 || x > 4_000) {
                        rows[idx][0] = x;
                        rows[idx][1] = (x * 7_919L) % 100_003L;
                        idx++;
                    }
                }
            }
            case 4 -> {
                rows = new long[6_999][2];
                int idx = 0;
                for (int x = 1; x <= 8_000; x++) {
                    if (x < 3_000 || x > 4_000) {
                        rows[idx][0] = x;
                        rows[idx][1] = x;
                        idx++;
                    }
                }
            }
            case 7 -> {
                rows = new long[8_000][2];
                final long[] rn = new long[7];
                for (int x = 1; x <= 8_000; x++) {
                    final int k = x % 7;
                    rn[k]++;
                    rows[x - 1][0] = rn[k] * 7 + k;
                    rows[x - 1][1] = (x * 7_919L) % 100_003L;
                }
            }
            default -> throw new AssertionError(inputIndex);
        }
        Arrays.sort(rows, Comparator.comparingLong(r -> r[1]));
        return rows;
    }

    private static boolean evalCharOp(char l, char r, String op) {
        return switch (op) {
            case "=" -> l == r;
            case "!=", "<>" -> l != r;
            case "<" -> l != Numbers.CHAR_NULL && r != Numbers.CHAR_NULL && l < r;
            case ">=" -> l != Numbers.CHAR_NULL && r != Numbers.CHAR_NULL && l >= r;
            case ">" -> l != Numbers.CHAR_NULL && r != Numbers.CHAR_NULL && l > r;
            case "<=" -> l != Numbers.CHAR_NULL && r != Numbers.CHAR_NULL && l <= r;
            default -> throw new AssertionError(op);
        };
    }

    private static boolean evalIPv4Op(int l, int r, String op) {
        return switch (op) {
            case "=" -> l == r;
            case "!=", "<>" -> l != r;
            case "<" -> Numbers.lessThanIPv4(l, r, false);
            case ">=" -> Numbers.lessThanIPv4(l, r, true);
            case ">" -> Numbers.lessThanIPv4(r, l, false);
            case "<=" -> Numbers.lessThanIPv4(r, l, true);
            default -> throw new AssertionError(op);
        };
    }

    private static boolean evalIntOp(int l, int r, String op) {
        return switch (op) {
            case "=" -> l == r;
            case "!=", "<>" -> l != r;
            case "<" -> Numbers.lessThan(l, r, false);
            case ">=" -> Numbers.lessThan(l, r, true);
            case ">" -> Numbers.lessThan(r, l, false);
            case "<=" -> Numbers.lessThan(r, l, true);
            default -> throw new AssertionError(op);
        };
    }

    private static boolean evalLongOp(long l, long r, String op) {
        return switch (op) {
            case "=" -> l == r;
            case "!=", "<>" -> l != r;
            case "<" -> Numbers.lessThan(l, r, false);
            case ">=" -> Numbers.lessThan(l, r, true);
            case ">" -> Numbers.lessThan(r, l, false);
            case "<=" -> Numbers.lessThan(r, l, true);
            default -> throw new AssertionError(op);
        };
    }

    private static boolean evalNumericCursorOp(String lType, int li, long ll, double ld, String rType, int ri, long rl, double rd, String op) {
        if ("d".equals(lType) || "d".equals(rType)) {
            final double a = switch (lType) {
                case "i" -> li == Numbers.INT_NULL ? Double.NaN : (double) li;
                case "l" -> ll == Numbers.LONG_NULL ? Double.NaN : (double) ll;
                default -> ld;
            };
            final double b = switch (rType) {
                case "i" -> ri == Numbers.INT_NULL ? Double.NaN : (double) ri;
                case "l" -> rl == Numbers.LONG_NULL ? Double.NaN : (double) rl;
                default -> rd;
            };
            return switch (op) {
                case "=" -> Numbers.equals(a, b);
                case "!=", "<>" -> !Numbers.equals(a, b);
                case "<" -> a < b && !Numbers.equals(a, b);
                case ">=" -> a > b || Numbers.equals(a, b);
                case ">" -> a > b && !Numbers.equals(a, b);
                case "<=" -> a < b || Numbers.equals(a, b);
                default -> throw new AssertionError(op);
            };
        }
        if ("l".equals(lType) || "l".equals(rType)) {
            final long a = "i".equals(lType) ? Numbers.intToLong(li) : ll;
            final long b = "i".equals(rType) ? Numbers.intToLong(ri) : rl;
            return evalLongOp(a, b, op);
        }
        return evalIntOp(li, ri, op);
    }

    private static boolean evalStrOp(String l, String r, String op) {
        return switch (op) {
            case "=" -> Chars.equalsNullable(l, r);
            case "!=", "<>" -> !Chars.equalsNullable(l, r);
            case "<" -> Chars.lessThan(l, r, false);
            case ">=" -> Chars.lessThan(l, r, true);
            case ">" -> Chars.lessThan(r, l, false);
            case "<=" -> Chars.lessThan(r, l, true);
            default -> throw new AssertionError(op);
        };
    }

    private static BigDecimal maxDecimal(BigDecimal a, BigDecimal b, int scale) {
        if (a == null && b == null) {
            return null;
        }
        final BigDecimal r = a == null ? b : b == null ? a : a.compareTo(b) >= 0 ? a : b;
        return r.setScale(scale, RoundingMode.UNNECESSARY);
    }

    private static BigDecimal minDecimal(BigDecimal a, BigDecimal b, int scale) {
        if (a == null && b == null) {
            return null;
        }
        final BigDecimal r = a == null ? b : b == null ? a : a.compareTo(b) <= 0 ? a : b;
        return r.setScale(scale, RoundingMode.UNNECESSARY);
    }

    private static int nextRndIntRange(Rnd rnd, int lo, int hi, int nanRate) {
        if ((rnd.nextInt() % (nanRate + 1)) == 1) {
            return Numbers.INT_NULL;
        }
        return lo + rnd.nextPositiveInt() % (hi - lo + 1);
    }

    private static CharSequence nextRndStr(Rnd rnd, int lo, int hi, int nullRate) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return null;
        }
        final int len = lo == hi ? lo : lo + rnd.nextPositiveInt() % (hi - lo + 1);
        return rnd.nextChars(len);
    }

    private static boolean nextRndVarchar(Rnd rnd, int lo, int hi, int nullRate, Utf8StringSink out) {
        if ((rnd.nextInt() % (nullRate + 1)) == 1) {
            return false;
        }
        out.clear();
        if (lo == hi) {
            rnd.nextUtf8Str(lo, out);
        } else {
            final int len = lo + rnd.nextPositiveInt() % (hi - lo + 1);
            if (rnd.nextBoolean()) {
                rnd.nextUtf8AsciiStr(len, out);
            } else {
                rnd.nextUtf8Str(len, out);
            }
        }
        return true;
    }

    private static String parseUuidOrNull(String s) {
        if (s == null) {
            return null;
        }
        try {
            final Uuid uuid = new Uuid();
            uuid.of(s);
            final StringSink sink = new StringSink();
            uuid.toSink(sink);
            return sink.toString();
        } catch (NumericException e) {
            return null;
        }
    }

    private void assertBatchCastFails(String sql, String expectedMessage) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(castFailure(sql), expectedMessage));
    }

    private void assertBatchFails(String sql, String expectedMessage) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(failure(sql), expectedMessage));
    }

    private void assertBatchLoweredWithoutConstruction(String sql, String expectedUnordered) throws Exception {
        bindVariableService.clear();
        bindVariableService.setLong(0, 2);
        TestConstructionCounterFunctionFactory.reset();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor first = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(sql, first.hasNext());
                final String firstRun = print(factory);
                final String secondRun = print(factory);
                TestUtils.assertEquals(sql, firstRun, secondRun);
                TestUtils.assertEquals(sql, sortedRows(expectedUnordered), sortedRows(firstRun));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        Assert.assertEquals(sql, 0, TestConstructionCounterFunctionFactory.constructions());
    }

    private void assertBatchNoClear(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().timestamp(null).returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchRowsBeforeError(String sql, String prefix, String error) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> assertRowsBeforeError(sql, prefix, error));
    }

    private void assertBatchStable(String sql, Consumer<String> check) throws Exception {
        final String actual = printBatch(sql);
        check.accept(actual);
        assertBatch(sql, actual, null);
    }

    private void assertBatchStableNoClear(String sql, Consumer<String> check) throws Exception {
        final String actual = printBatch(sql);
        check.accept(actual);
        assertBatchNoClear(sql, actual);
    }

    private void assertBatchUnorderedNoClear(String sql, String expected) throws Exception {
        final String actual = printBatch(sql);
        TestUtils.assertEquals(sortedRows(expected), sortedRows(actual));
        assertBatchNoClear(sql, actual);
    }

    private void assertBatchTimestampClauseProvesNoOrder(int workers) throws Exception {
        final String[] inputs = {
                "SELECT k, x % 5_000 g, max(w) ts FROM t GROUP BY k, g",
                "SELECT x % 3_000 g, max(w) ts FROM t GROUP BY g",
                "SELECT DISTINCT k, x g, w ts FROM t",
                "SELECT x g, w ts FROM t WHERE x < 3_000 UNION ALL SELECT x g, w ts FROM t WHERE x > 4_000",
                "SELECT x g, ts FROM t WHERE x > 4_000 UNION ALL SELECT x g, ts FROM t WHERE x < 3_000",
                "SELECT a.x g, b.w ts FROM t a JOIN t b ON a.x = b.x",
                "SELECT x g, w ts FROM t",
                "SELECT row_number() OVER (PARTITION BY k ORDER BY x) * 7 + x % 7 g, w ts FROM t"
        };
        final String frame = " RANGE BETWEEN 100 microseconds PRECEDING AND 20 microseconds FOLLOWING ";
        final String[] joins = {
                "SELECT a.g, a.ts, q.id FROM %s a ASOF JOIN q",
                "SELECT count() c, sum(q.id) s FROM %s a ASOF JOIN q",
                "SELECT a.g, a.ts, b.id FROM %s a ASOF JOIN (SELECT id * 2 id, ts FROM q) b",
                "SELECT q.id, a.g, a.ts FROM q ASOF JOIN %s a",
                "SELECT a.g, a.ts, q.id FROM %s a LT JOIN q",
                "SELECT q.id, a.g, a.ts FROM q LT JOIN %s a",
                "SELECT a.g, a.ts, q.id FROM %s a SPLICE JOIN q",
                "SELECT q.id, a.g, a.ts FROM q SPLICE JOIN %s a",
                "SELECT a.g, a.ts, sum(q.id) s FROM %s a WINDOW JOIN q" + frame + "EXCLUDE PREVAILING",
                "SELECT a.g, a.ts, sum(q.id) s FROM %s a WINDOW JOIN q" + frame + "INCLUDE PREVAILING",
                "SELECT q.id, sum(a.g) s FROM q WINDOW JOIN %s a" + frame + "EXCLUDE PREVAILING",
                "SELECT a.g, h.offset, b.id FROM %s a HORIZON JOIN q b LIST (-50U, 0U, 70U) AS h",
                "SELECT q.id, h.offset, a.g FROM q HORIZON JOIN %s a LIST (-50U, 0U, 70U) AS h"
        };
        final String[] samples = {
                "SELECT ts, count() c, sum(g) s FROM %s SAMPLE BY 1T",
                "SELECT ts, g % 5 m, count() c, min(g) lo FROM %s SAMPLE BY 1T",
                "SELECT ts, first(g) f, last(g) l FROM %s SAMPLE BY 1T",
                "SELECT ts, sparkline(g) s FROM %s SAMPLE BY 1T",
                "SELECT count() c, max(g) hi FROM %s SAMPLE BY 1T",
                "SELECT ts, count() c FROM %s SAMPLE BY 20U FILL(NULL)",
                "SELECT ts, g % 3 m, count() c FROM %s SAMPLE BY 100U FILL(PREV)",
                "SELECT ts, count() c FROM %s SAMPLE BY 5T FROM '1970-01-01T00:00:00.010' TO '1970-01-01T00:00:00.060' FILL(0)",
                "SELECT ts, sum(g) s FROM %s SAMPLE BY 20U FILL(LINEAR)",
                "SELECT ts, count() c, last(g) l FROM %s SAMPLE BY 3T ALIGN TO FIRST OBSERVATION",
                "SELECT ts, g % 5 m, first(g) f FROM %s SAMPLE BY 3T ALIGN TO FIRST OBSERVATION"
        };
        final String[] others = {
                "SELECT g % 5 m, twap(g, ts) t FROM %s",
                "SELECT g, count() OVER (ORDER BY ts RANGE BETWEEN 100 microseconds PRECEDING AND CURRENT ROW) c FROM %s",
                "SELECT g, sum(g) OVER (PARTITION BY g % 5 ORDER BY ts RANGE BETWEEN 1 milliseconds PRECEDING AND 100 microseconds PRECEDING) s FROM %s",
                "SELECT g, last_value(g) OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 50 microseconds PRECEDING) l FROM %s"
        };
        final String[] sorts = {
                "ts", "ts LIMIT 5", "ts, g LIMIT 5", "ts LIMIT 3, 9", "ts, g LIMIT 2_500, 2_510",
                "ts LIMIT -5", "ts, g LIMIT -5", "ts LIMIT -9, -3",
                "ts DESC", "ts DESC LIMIT 5", "ts DESC, g LIMIT 5", "ts DESC, g LIMIT 3, 9", "ts DESC LIMIT -5"
        };
        final boolean[] sortDesc = {
                false, false, false, false, false,
                false, false, false,
                true, true, true, true, true
        };
        final int[] sortLo = {
                0, 0, 0, 3, 2_500,
                -5, -5, -9,
                0, 0, 0, 3, -5
        };
        final int[] sortHi = {
                Integer.MAX_VALUE, 5, 5, 9, 2_510,
                Integer.MAX_VALUE, Integer.MAX_VALUE, -3,
                Integer.MAX_VALUE, 5, 5, 9, Integer.MAX_VALUE
        };
        runParallel(workers, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, ('k' || (x % 7))::SYMBOL k, ((x * 7_919) % 100_003)::TIMESTAMP w, x::TIMESTAMP ts"
                    + " FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE q AS (SELECT x id, (x * 31)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final StringSink sortExpected = new StringSink();
            for (int i = 0; i < inputs.length; i++) {
                engine.execute("CREATE TABLE ordered" + i + " AS (SELECT * FROM (" + inputs[i] + ") ORDER BY ts) TIMESTAMP(ts) PARTITION BY HOUR", context);
                final String input = "((" + inputs[i] + ") TIMESTAMP(ts))";
                for (String[] queries : new String[][]{joins, samples, others}) {
                    for (String query : queries) {
                        final String sql = query.replace("%s", input);
                        final String expected = sortedRows(printRows(compiler, context, query.replace("%s", "ordered" + i), QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                        if (queries == samples) {
                            final String sampled = query.replace("%s", "(" + inputs[i] + ") TIMESTAMP(ts)");
                            TestUtils.assertEquals(sampled, expected, sortedRows(printRows(compiler, context, sampled, QueryEngine.BATCH)));
                        }
                    }
                }
                final long[][] rows = computeTimestampClauseInputRows(i);
                final int n = rows.length;
                for (int s = 0; s < sorts.length; s++) {
                    final int start = sortLo[s] < 0 ? Math.max(0, n + sortLo[s]) : sortLo[s];
                    final int end = sortHi[s] < 0 ? Math.max(0, n + sortHi[s]) : Math.min(n, sortHi[s]);
                    sortExpected.clear();
                    sortExpected.put("g\tts\n");
                    for (int idx = start; idx < end; idx++) {
                        final long[] row = sortDesc[s] ? rows[n - 1 - idx] : rows[idx];
                        sortExpected.put(row[0]).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(sortExpected, row[1]);
                        sortExpected.put('\n');
                    }
                    final String expected = sortExpected.toString();
                    final String orderedSql = "SELECT g, ts FROM ordered" + i + " ORDER BY " + sorts[s];
                    final String inputSql = "SELECT g, ts FROM " + input + " ORDER BY " + sorts[s];
                    TestUtils.assertEquals(orderedSql, expected, printRows(compiler, context, orderedSql, QueryEngine.BATCH));
                    TestUtils.assertEquals(inputSql, expected, printRows(compiler, context, inputSql, QueryEngine.BATCH));
                }
            }
        });
    }

    private void assertBatchWithSeed(String sql, long seed0, long seed1, String expected) throws Exception {
        final Rnd previous = sqlExecutionContext.getRandom();
        sqlExecutionContext.setRandom(new Rnd(seed0, seed1));
        try {
            final StringSink actual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, () -> printSql(sql, actual));
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            sqlExecutionContext.setRandom(previous);
        }
    }

    private void assertDoubleSeries(String seriesSql, double start, double end, double step) throws Exception {
        double s = start;
        double e = end;
        if (s <= e && step < 0 || s >= e && step > 0) {
            final double tmp = s;
            s = e;
            e = tmp;
        }
        double value = s;
        double compensation = 0.0;
        // Initialize one step before start via Kahan summation, matching GenerateSeriesDoubleRecordCursorFactory
        double y = -step - compensation;
        double t = value + y;
        compensation = t - value - y;
        value = t;
        final StringSink expected = new StringSink();
        expected.put("generate_series\n");
        while (true) {
            y = step - compensation;
            t = value + y;
            compensation = t - value - y;
            value = t;
            if (Numbers.isNull(value) || (step >= 0 ? value > e : value < e)) {
                break;
            }
            appendDouble(expected, value);
            expected.put('\n');
        }
        assertBatch("SELECT * FROM " + seriesSql, expected.toString(), null);
    }

    private void assertLongSeries(String seriesSql, long start, long end, long step) throws Exception {
        long s = start;
        long e = end;
        final boolean isAsc = step > 0;
        if (s <= e && !isAsc || s >= e && isAsc) {
            final long tmp = s;
            s = e;
            e = tmp;
        }
        final long span = e >= s ? e - s : s - e;
        final long steps = Long.divideUnsigned(span, Math.abs(step));
        final long size = steps < 0 || steps == Long.MAX_VALUE ? Long.MAX_VALUE : steps + 1;
        final StringSink expected = new StringSink();
        expected.put("generate_series\n");
        for (long i = 0; i < size; i++) {
            expected.put(s + step * i).put('\n');
        }
        assertBatch("SELECT * FROM " + seriesSql, expected.toString(), null);
    }

    private void assertReusedBatchFactoriesMatchFresh(String[] queries, ObjList<RecordCursorFactory> batch) throws SqlException {
        for (int i = 0; i < queries.length; i++) {
            final String freshOutcome;
            try (RecordCursorFactory fresh = select(queries[i])) {
                freshOutcome = outcome(fresh);
            } catch (SqlException | CairoException e) {
                TestUtils.assertContains(queries[i], e.getFlyweightMessage(), "does not exist");
                try (RecordCursor cursor = batch.getQuick(i).getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, batch.getQuick(i).getMetadata(), new StringSink(), true, false);
                    Assert.fail(queries[i] + ": expected reused factory to fail after object was dropped");
                } catch (SqlException | CairoException batchFailure) {
                    TestUtils.assertContains(queries[i], batchFailure.getFlyweightMessage(), "does not exist");
                }
                continue;
            }
            Assert.assertEquals(queries[i], freshOutcome, outcome(batch.getQuick(i)));
        }
    }

    private void assertTimestampLongSeries(String seriesSql, TimestampDriver driver, long start, long end, long step) throws Exception {
        long s = start;
        long e = end;
        final boolean isAsc = step > 0;
        if (s <= e && !isAsc || s >= e && isAsc) {
            final long tmp = s;
            s = e;
            e = tmp;
        }
        final long span = e >= s ? e - s : s - e;
        final long steps = Long.divideUnsigned(span, Math.abs(step));
        final long size = steps < 0 || steps == Long.MAX_VALUE ? Long.MAX_VALUE : steps + 1;
        final StringSink expected = new StringSink();
        expected.put("generate_series\n");
        for (long i = 0; i < size; i++) {
            driver.append(expected, s + step * i);
            expected.put('\n');
        }
        assertBatch("SELECT * FROM " + seriesSql, expected.toString(), "generate_series", step < 0);
    }

    private void assertTimestampPeriodSeries(String seriesSql, TimestampDriver driver, long start, long end, int stride, char unit) throws Exception {
        final StringSink expected = new StringSink();
        expected.put("generate_series\n");
        if (unit != 'M' && unit != 'y') {
            final long step = switch (unit) {
                case 'w' -> driver.fromWeeks(stride);
                case 'd' -> driver.fromDays(stride);
                case 'h', 'H' -> driver.fromHours(stride);
                case 'm' -> driver.fromMinutes(stride);
                case 's' -> driver.fromSeconds(stride);
                case 'T' -> driver.fromMillis(stride);
                case 'U', 'u' -> driver.fromMicros(stride);
                case 'n' -> driver.fromNanos(stride);
                default -> throw new AssertionError("unexpected unit: " + unit);
            };
            long s = start;
            long e = end;
            final boolean isAsc = stride > 0;
            if (s <= e && !isAsc || s >= e && isAsc) {
                final long tmp = s;
                s = e;
                e = tmp;
            }
            final long span = e >= s ? e - s : s - e;
            final long steps = Long.divideUnsigned(span, Math.abs(step));
            final long size = steps < 0 || steps == Long.MAX_VALUE ? Long.MAX_VALUE : steps + 1;
            for (long i = 0; i < size; i++) {
                driver.append(expected, s + step * i);
                expected.put('\n');
            }
        } else {
            long s = start;
            long e = end;
            if (s <= e && stride < 0 || s >= e && stride > 0) {
                final long tmp = s;
                s = e;
                e = tmp;
            }
            final TimestampDriver.TimestampAddMethod adder = driver.getAddMethod(unit);
            long value = s;
            for (long rowIndex = 0; ; rowIndex++) {
                final long next = rowIndex == 0 ? s : adder.add(value, stride);
                if (rowIndex > 0 && (stride >= 0 ? next <= value : next >= value)) {
                    break;
                }
                value = next;
                if (stride >= 0 ? value > e : value < e) {
                    break;
                }
                driver.append(expected, value);
                expected.put('\n');
            }
        }
        assertBatch("SELECT * FROM " + seriesSql, expected.toString(), "generate_series", stride < 0);
    }

    @Test
    public void testCaseBindVariablePreparedIpv4ComparisonAndHeldLet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c1 IPv4, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('84.35.254.222', 1, '2024-01-01T00:00:00.000000Z'),
                        ('10.0.0.1', 2, '2024-01-01T00:01:00.000000Z'),
                        (NULL, 3, '2024-01-01T00:06:00.000000Z'),
                        ('84.35.254.222', 4, '2024-01-01T00:11:00.000000Z'),
                        ('192.168.1.1', 5, '2024-01-01T00:16:00.000000Z')
                    """);

            final String ipv4Sql = """
                    SELECT DISTINCT ts AS ts_a
                    FROM t
                    WHERE CASE :b0::INT WHEN -1 THEN '84.35.254.222' END != c1
                    SAMPLE BY 5m ALIGN TO CALENDAR
                    HAVING count() < 10
                    """;
            final String heldLetSql = "SELECT k + CASE (:b0::INT + 1) WHEN 10 THEN 100 ELSE 200 END AS v FROM t ORDER BY ts";
            final String nestedLetSql = """
                    SELECT k, CASE :b0::INT
                        WHEN -1 THEN CASE :b1::INT WHEN 2 THEN '84.35.254.222' END
                    END != c1 AS neq
                    FROM t
                    ORDER BY ts
                    """;

            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                // Re-execute the same compiled factories across different bind values on both engines.
                for (String sql : new String[]{ipv4Sql, heldLetSql, nestedLetSql}) {
                    final StringSink legacyOut = new StringSink();
                    final StringSink batchOut = new StringSink();
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        final StringSink sink = mode == QueryEngine.LEGACY ? legacyOut : batchOut;
                        bindVariableService.clear();
                        bindVariableService.setStr("b0", "-1");
                        bindVariableService.setStr("b1", "2");
                        try (RecordCursorFactory factory = select(sql)) {
                            for (String[] binds : new String[][]{{"-1", "2"}, {"0", "2"}, {"9", "2"}, {null, "2"}, {"-1", "3"}}) {
                                bindVariableService.setStr("b0", binds[0]);
                                bindVariableService.setStr("b1", binds[1]);
                                sink.put("--- b0=").put(binds[0]).put(" b1=").put(binds[1]).put(" ---\n");
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    println(factory.getMetadata(), cursor, sink);
                                }
                            }
                        }
                    }
                    TestUtils.assertEquals(sql, legacyOut, batchOut);
                }

                // Also verify exact expected rows for the IPv4 CASE-bind query on BATCH.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.clear();
                bindVariableService.setStr("b0", "-1");
                final StringSink actual = new StringSink();
                printSql(ipv4Sql, actual);
                TestUtils.assertEquals("""
                        ts_a
                        2024-01-01T00:00:00.000000Z
                        2024-01-01T00:05:00.000000Z
                        2024-01-01T00:15:00.000000Z
                        """, actual);
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private String printBatch(String sql) throws Exception {
        final StringSink sink = new StringSink();
        withQueryEngine(QueryEngine.BATCH, () -> printSql(sql, sink));
        return sink.toString();
    }
}
