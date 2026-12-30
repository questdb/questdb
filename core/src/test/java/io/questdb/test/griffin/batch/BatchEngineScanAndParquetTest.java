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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchUnionAllSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.date.SleepFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.RandomAccessFile;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;


public class BatchEngineScanAndParquetTest extends AbstractBatchEngineTest {
    @Test
    public void testArrayColumnTransforms() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, array[x::double, 2d, 5d] a, array[[1d, 3d, 2d],[8d, 7d, 4d]] m,"
                    + " array[1d, 2d, 3d] b, (x%3)::int i from long_sequence(4103))");
            execute("insert into t values (4104, null, null, null, 1)");
            final String filter = " from t where x%61=1 or x=4104 order by x desc";
            assertBatchMatchesLegacy("select x, a+b, a-b, a*b, a/b, m+a, a+i, i+a, a-i, i-a, a*i, i*a, a/i, i/a, -a" + filter);
            assertBatchMatchesLegacy("select x, a[i+1], m[1][i+1], m[1:3,2], transpose(m), flatten(transpose(m)),"
                    + " matmul(m,transpose(m)), array_reverse(m), array_sort(m), array_sort(m,true), array_sort(m,false,true)" + filter);
            assertBatchMatchesLegacy("select x, shift(a,i), shift(a,i,5d), array_cum_sum(m), round(m,i), round(a,-1),"
                    + " array_position(b, x::double), insertion_point(b,2d), insertion_point(b,2d,i=1), a=b, a<>b, a!=b" + filter);
            assertBatchMatchesLegacy("select x, array_elem_avg(a,b),array_elem_min(a,b),array_elem_max(a,b),array_elem_sum(a,b),"
                    + " array_build(2, i+1, a, x::double), array[x::double,i::double], array[a,b]" + filter.replace(" or x=4104", ""));
            assertBatchMatchesLegacy("select x, a::string, a::varchar, (a::string)::double[], x::double::double[][], b::double[][]" + filter);
            assertBatch("select array[x::double, ('bad' || x)::double][1] a from t limit 2", "a\n1.0\n2.0\n", null);
            execute("create table texts(s string, v varchar, k symbol)");
            execute("insert into texts values ('{2,4}', '{3,5}', '{6,8}'), ('x','x','x'), (null,null,null)");
            assertBatchMatchesLegacy("select s::double[], v::double[], k::double[], s::double[][], v::double[][], k::double[][] from texts");
            assertBatchMatchesLegacy("select round(array[[1d,2d]], null::varchar) from texts");
            assertBatch("select current_schemas((select max(x)>0 from t)) s", "s\n{public}\n", null);
            assertBatch("select ('{a,b}'::text[])[i] a, current_schemas(false)[i] b from t where i<2 limit 3",
                    "a\tb\nb\tpublic\na\tpublic\nb\tpublic\n", null);
        });
    }

    @Test
    public void testBackwardScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05:00'");
            execute("ALTER TABLE all_types ADD COLUMN extra INT");
            execute("INSERT INTO all_types (a_int, extra, ts) SELECT x::int, x::int, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(3_000)");
            execute("CREATE TABLE empty (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            for (String sql : new String[]{
                    "SELECT * FROM all_types ORDER BY ts DESC",
                    "SELECT a_int, a_varchar, extra, ts FROM all_types WHERE a_int % 3 = 0 ORDER BY ts DESC",
                    "SELECT a_int * 2 b, ts FROM all_types ORDER BY ts DESC",
                    "SELECT a_int FROM all_types ORDER BY ts DESC",
                    "SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 7",
                    "SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT -7",
                    "SELECT a_int, ts FROM all_types ORDER BY ts DESC LIMIT 3, 9",
                    "SELECT a_int, ts FROM all_types WHERE a_int > 4_990 ORDER BY ts DESC LIMIT 4",
                    "SELECT a_int, ts FROM all_types WHERE ts >= '2024-01-01T05:00' AND ts < '2024-01-01T09:00' ORDER BY ts DESC",
                    "SELECT count() c, sum(a_int) s FROM (SELECT a_int FROM all_types ORDER BY ts DESC LIMIT 100)",
                    "SELECT * FROM empty ORDER BY ts DESC"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-01T11:30"));
            assertBatchMatchesLegacy("SELECT a_int, ts FROM all_types WHERE ts > $1 ORDER BY ts DESC");
            assertExplain("SELECT * FROM all_types ORDER BY ts DESC", """
                    -----------------------------------------
                    | Id | Operation  | Table     | Workers |
                    -----------------------------------------
                    |  0 | Table Scan | all_types |       1 |
                    -----------------------------------------
                    
                      0 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
            assertExplain("SELECT * FROM all_types WHERE ts >= '2024-01-01T05:00' AND a_int > 0 ORDER BY ts DESC", """
                    --------------------------------------------
                    | Id | Operation     | Table     | Workers |
                    --------------------------------------------
                    |* 0 | Interval Scan | all_types |       1 |
                    --------------------------------------------
                    
                      0 - intervals: ts in [2024-01-01T05:00:00Z, +inf)
                          filter: a_int > 0
                          order: ts desc
                          dictionary filter: a_int > 0
                          read after filter: a_boolean, a_byte, a_short, a_char, a_ipv4, a_float, a_long, a_date, a_double, a_geobyte, a_geoshort, a_geoint, a_geolong, a_decimal8, a_decimal16, a_decimal32, a_decimal64, a_decimal128, a_decimal256, a_uuid, a_long128, a_long256, a_string, a_varchar, a_binary, a_symbol, a_array, ts, extra
                    
                    Note
                      - output ordered by ts desc
                    """);
            execute("CREATE TABLE nt (id INT, ts TIMESTAMP, other TIMESTAMP_NS)");
            execute("INSERT INTO nt VALUES (1, '2020-01-01', '2020-01-03'), (2, '2020-01-02', '2020-01-02')");
            // the table has no designated timestamp: the query designates one
            assertBatchMatchesLegacy("SELECT id, ts FROM nt TIMESTAMP(ts) ORDER BY ts DESC");
            assertBatchMatchesLegacy("SELECT id FROM nt TIMESTAMP(ts) ORDER BY ts DESC");
            execute("CREATE TABLE nts AS (SELECT rnd_symbol('a', 'b', 'c') s, x::int v FROM long_sequence(20)), INDEX(s)");
            assertBatchMatchesLegacy("SELECT * FROM nts WHERE s IN ('a', 'c') ORDER BY s");
            assertBatchMatchesLegacy("SELECT * FROM nts WHERE s IN ('a', 'c') ORDER BY s DESC");
            assertExplain("SELECT id, ts FROM nt TIMESTAMP(ts) ORDER BY ts DESC", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Sort         |       |       1 |
                    |  1 | └─Table Scan | nt    |       1 |
                    ---------------------------------------
                    
                      0 - keys: [ts desc]
                      1 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """, 1);
        });
    }

    @Test
    public void testBetweenColumnAndScalarCursorBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE range_rows (t TIMESTAMP, l TIMESTAMP_NS, h TIMESTAMP)");
            execute("INSERT INTO range_rows VALUES (-1,-1001,1), (0,999,1), (1,-1001,1), (null,0,1), (0,null,1)");
            execute("CREATE TABLE range_bounds (l TIMESTAMP_NS, h TIMESTAMP, s STRING)");
            execute("INSERT INTO range_bounds VALUES (-1001,1,'1970-01-01T00:00:00.000000999Z')");
            assertBatchMatchesLegacy("SELECT t IN interval(1::timestamp,2::timestamp),l IN interval(0,1),t::date IN interval(0,1) FROM range_rows");
            final String lo = "(SELECT l FROM range_bounds)";
            final String hi = "(SELECT h FROM range_bounds)";
            for (String from : new String[]{"l", lo, "(SELECT s FROM range_bounds)"}) {
                for (String to : new String[]{"h", hi}) {
                    assertBatchMatchesLegacy("SELECT t BETWEEN " + from + " AND " + to + ", t NOT BETWEEN " + to + " AND " + from + " FROM range_rows");
                }
            }
            execute("TRUNCATE TABLE range_bounds");
            assertBatchMatchesLegacy("SELECT t BETWEEN " + lo + " AND " + hi + " FROM range_rows");
            execute("INSERT INTO range_bounds VALUES (0,1,'bad'),(2,3,'x')");
            assertBatchFailsLikeLegacy("SELECT t BETWEEN l AND " + hi + " FROM range_rows", "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testBooleanColumnSelectionUsesLogicalRows() throws Exception {
        // a filter that is a BOOLEAN column selects the rows of its input, which a join, a filter below it, a projection
        // of a constant and a column added after the rows map to other places of the column, or to none
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bs AS (SELECT x, x % 3 = 0 b, x % 7 k FROM long_sequence(5_000))");
            execute("ALTER TABLE bs ADD COLUMN added BOOLEAN");
            execute("INSERT INTO bs SELECT x, x % 2 = 0, x % 7, x % 5 = 0 FROM long_sequence(3_000)");
            execute("CREATE TABLE bk AS (SELECT x k, x % 2 = 0 b FROM long_sequence(5))");
            for (String sql : new String[]{
                    "SELECT x, k FROM bs WHERE b",
                    "SELECT x, k FROM bs WHERE added",
                    "SELECT x FROM (SELECT * FROM bs WHERE x % 5 <> 1 LIMIT 6_000) WHERE b",
                    "SELECT x, bs.k FROM bs JOIN bk ON bs.k = bk.k WHERE bk.b ORDER BY x, bs.k",
                    "SELECT x FROM (SELECT x, $1::BOOLEAN c FROM bs) WHERE c"
            }) {
                bindVariableService.clear();
                bindVariableService.setBoolean(0, true);
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testCatalogueColumnOperations() throws Exception {
        assertMemoryLeak(() -> {
            assertBatchMatchesLegacy("select current_user(), session_user(), upper(current_user()) from long_sequence(3)");
            execute("create table hydrate_target (n int)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select dump_thread_stacks() stacks, dump_memory_usage() mem, "
                    + "flush_query_cache() flush, reload_config() reload, cancel_query(x + 1000000000) cancelled, "
                    + "hydrate_table_metadata('hydrate_target') hydrate from long_sequence(1)")) {
                assertFactory("stacks\tmem\tflush\treload\tcancelled\thydrate\ntrue\ttrue\ttrue\tfalse\tfalse\ttrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select txid_current(), pg_catalog.txid_current() from long_sequence(3)")) {
                for (int open = 0; open < 2; open++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long previous = -1;
                        final Record record = cursor.getRecord();
                        for (int i = 0; i < 3; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long a = record.getLong(0);
                            final long b = record.getLong(1);
                            Assert.assertTrue(a > previous && b > a);
                            previous = b;
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testCatalogueConstantsInColumnExpressions() throws Exception {
        assertMemoryLeak(() -> {
            assertBatchMatchesLegacy("select x, current_catalog(), current_database(), current_schema(), "
                    + "pg_catalog.current_database(), pg_catalog.current_schema(), current_data_id(), "
                    + "version(), pg_catalog.version(), build(), pi(), -null from long_sequence(2)");
            assertBatchMatchesLegacy("select current_setting('server_version_num'), pg_catalog.age(x), "
                    + "pg_catalog.pg_table_is_visible(x::int), pg_catalog.pg_get_userbyid(x::int), "
                    + "format_type(x::int,2), pg_is_in_recovery(), pg_catalog.pg_is_in_recovery(), "
                    + "pg_get_partkeydef(x::int), pg_catalog.pg_get_partkeydef(x::int), "
                    + "pg_get_expr('x',x::int), pg_catalog.pg_get_expr('x',x::int), "
                    + "pg_get_expr('x',x::int,true), pg_catalog.pg_get_expr('x',x::int,false), "
                    + "typeof(x::decimal(34,2)), typeof(x::varchar) from long_sequence(3)");
            assertBatchMatchesLegacy("select cast(null as double[]), current_schemas(x=2), pg_catalog.current_schemas(x=1) from long_sequence(2)");
            assertSameRandomResult("select typeof(rnd_long()), pg_get_partkeydef(rnd_int()), rnd_long() from long_sequence(7)");
        });
    }

    @Test
    public void testCatalogueFunctionsCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            execute("CREATE TABLE many AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, x FROM long_sequence(2_100)) TIMESTAMP(ts) PARTITION BY HOUR");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            try {
                for (String sql : catalogueFunctionQueries()) {
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                            Assert.fail("expected cancellation: " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(sql, e.isInterruption());
                        }
                        breaker.reset();
                        assertFactory(expected, factory);
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                // the source observes the cancellation while it reads the rows of its next batch
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursorFactory factory = select("SELECT name FROM table_partitions('many')")) {
                    long rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        Assert.assertEquals(BATCH_ROW_COUNT - 1, rowCount);
                    }
                    breaker.reset();
                    Assert.assertEquals(2_100, count(factory, sqlExecutionContext));
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testColumnAddedAfterData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s STRING");
            execute("ALTER TABLE t ADD COLUMN d DOUBLE");
            execute("ALTER TABLE t ADD COLUMN arr DOUBLE[]");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-02T01:00:00.000000Z', 3, 'v3', 's3', 3.5, ARRAY[1.0, 2.0]),
                    ('2024-01-03T00:00:00.000000Z', 4, 'v4', 's4', 4.5, ARRAY[3.0])
                    """);
            assertBatch(
                    "SELECT * FROM t",
                    """
                            ts\ta\tv\ts\td\tarr
                            2024-01-01T00:00:00.000000Z\t1\t\t\tnull\tnull
                            2024-01-02T00:00:00.000000Z\t2\t\t\tnull\tnull
                            2024-01-02T01:00:00.000000Z\t3\tv3\ts3\t3.5\t[1.0,2.0]
                            2024-01-03T00:00:00.000000Z\t4\tv4\ts4\t4.5\t[3.0]
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT a, d + 1 AS e, length(v) AS n, s FROM t WHERE d IS NULL OR d > 4",
                    """
                            a\te\tn\ts
                            1\tnull\t-1\t
                            2\tnull\t-1\t
                            4\t5.5\t2\ts4
                            """,
                    null
            );
        });
    }

    @Test
    public void testColumnBase64Decoding() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base64_input (s string, v varchar)");
            execute("insert into base64_input values ('/+A=','/+A='), ('',''), (null,null), ('YWI=','YWI=')");
            assertBatchMatchesLegacy("select from_base64(s), from_base64(v), length(from_base64(s)), "
                    + "base64(from_base64(v),10), md5(from_base64(v)) from base64_input");
            execute("insert into base64_input values ('A','A')");
            assertRowsBeforeErrorOnBothEngines("select length(from_base64(s)) from base64_input", "2\n0\n-1\n2\n",
                    "invalid base64 encoding [string=A]");
        });
    }

    @Test
    public void testColumnConcatenation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, (x-1)::timestamp_ns ts, (x+0.5)::decimal(20,2) d, "
                    + "rnd_uuid4() u, rnd_long256() h, 'β😀'::varchar v, 'x'::symbol k, from_base64('AQI=') b from long_sequence(9))");
            assertBatch("select concat(v,'/',d,'/',k,b,'/',x+1) s from t limit 1", "s\nβ😀/1.50/x[]/2\n", null);
            assertBatchMatchesLegacy("select concat(x::boolean,x::byte,x::short,x::int,x,x::float4,x::double,x::date,ts,k,v,u,h,d,b,"
                    + "'1.2.3.4'::ipv4,null,'β'), concat(concat(x,d),'/',concat(u,k)) from t");
            assertSameRandomResult("select concat(rnd_int(),rnd_str(2,4,1),rnd_uuid4(),rnd_long()), rnd_long() from t");
            bindVariableService.setStr(0, "first");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select concat($1,x) c from t limit 1")) {
                assertFactory("c\nfirst1\n", factory);
                bindVariableService.setStr(0, "second");
                assertFactory("c\nsecond1\n", factory);
            }
        });
    }

    @Test
    public void testColumnJsonExtraction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table documents (j varchar)");
            execute("insert into documents values ('{\"a\":17,\"b\":\"μ😀\"}'), "
                    + "('{\"a\":-3.5,\"b\":\"2024-02-29\"}'), ('{\"a\":true,\"b\":\"10.0.0.1\"}'), ('{'), (null)");
            assertBatchMatchesLegacy("select json_extract(j,'$.a'), json_extract(j,'$.b'), length(json_extract(j,'$.b')), "
                    + "json_extract(j,'$.a')::short, json_extract(j,'$.a')::int, json_extract(j,'$.a')::long, "
                    + "json_extract(j,'$.a')::float, json_extract(j,'$.a')::double, json_extract(j,'$.a')::boolean, "
                    + "json_extract(j,'$.b')::date, json_extract(j,'$.b')::timestamp_ns, json_extract(j,'$.b')::ipv4 from documents");
            bindVariableService.setVarchar(0, new Utf8String("$.b"));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select json_extract(j,$1) v from documents limit 1")) {
                assertFactory("v\nμ😀\n", factory);
                bindVariableService.setVarchar(0, new Utf8String("$.a"));
                assertFactory("v\n17\n", factory);
                bindVariableService.setVarchar(0, null);
                assertFactory("v\n\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testColumnLikePatterns() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table like_input (s string, v varchar, k symbol index)");
            execute("insert into like_input values ('βx','βx','βx'), ('','x',''), (null,null,null), "
                    + "('tβx','tβx','tβx'), ('β_z','β_z','β_z'), ('FOO','FOO','FOO')");
            for (String op : new String[]{" like ", " ilike "}) {
                for (String pattern : new String[]{"%", "%%", "β%", "%x", "%β%", "_β%", "%foo%", "Β%", "β\\_%", "", "foo"}) {
                    final String comparison = op + "'" + pattern + "'";
                    assertBatchMatchesLegacy("select s" + comparison + ", v" + comparison + ", k" + comparison + " from like_input");
                }
                assertBatchMatchesLegacy("select k" + op + "'%o%'::varchar, v" + op + "'%o%'::varchar from like_input");
                bindVariableService.setStr(0, "Β%");
                assertBatchMatchesLegacy("select s" + op + "$1, v" + op + "$1, k" + op + "$1 from like_input");
                assertBatchMatchesLegacy("select k from like_input where k" + op + "'%x' order by k");
            }
        });
    }

    @Test
    public void testColumnRegexAndGlob() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table regex_input (s string, v varchar, k symbol index)");
            execute("insert into regex_input values ('βx','βx','βx'), ('','x',''), (null,null,null), ('foo','FOO','foo')");
            assertBatchMatchesLegacy("select s ~ '^β', v ~ 'x$', k ~ 'o+', s !~ 'o+', v !~ '^β', "
                    + "glob(s,'*x'), glob(v,'?oo'), glob(upper(s),'F*') from regex_input");
            bindVariableService.setStr(0, "x$");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select s~$1 is_match from regex_input")) {
                assertFactory("is_match\ntrue\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, "(");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, null);
                assertFactory("is_match\nfalse\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, "^foo$");
                assertFactory("is_match\nfalse\nfalse\nfalse\ntrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacy("select k from regex_input where k~'^β' order by k");
        });
    }

    @Test
    public void testColumnRegexReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table replacements (s string, v varchar)");
            execute("insert into replacements values ('abc','abc'), ('x-β😀','x-β😀'), ('x','x'), ('',''), (null,null)");
            assertBatchMatchesLegacy("select regexp_replace(s,'[ab]','0'), regexp_replace(v,'[ab]','0'), "
                    + "regexp_replace(v,'^x-(.*)$','$1'), regexp_replace(v,'^x-(β.*)$','$1'), "
                    + "regexp_replace(v,'^(a)?x$','$1') from replacements");
            bindVariableService.setStr(0, "a");
            bindVariableService.setStr(1, "A");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select regexp_replace(v,$1,$2) r from replacements limit 1")) {
                assertFactory("r\nAbc\n", factory);
                bindVariableService.setStr(0, "[");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, "b");
                bindVariableService.setStr(1, "");
                assertFactory("r\nac\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertRowsBeforeErrorOnBothEngines("select regexp_replace(s,'x','$2') from replacements", "abc\n",
                    "regexp_replace failed [position=7, ex=No group 2]");
        });
    }

    @Test
    public void testColumnSplitPart() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, sep string, c char, v varchar, vp varchar, i int)");
            execute("insert into t values ('ab:β:😀',':',':','ab:β:😀',':',-1), ('a::b','::',':','a::b','::',2), "
                    + "(null,null,null,null,null,0), ('','','X','','',1)");
            assertBatch("select split_part(s,c,-1) a, split_part(s,sep,2) b, split_part(v,vp,2) c from t limit 1",
                    "a\tb\tc\n😀\tβ\tβ\n", null);
            assertBatchMatchesLegacy("select split_part(s,sep,1), split_part(s,c,-2), split_part(v,vp,-1), split_part(s,':'::char,-3) from t");
            bindVariableService.setInt(0, 2);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select split_part(s,sep,$1) s, split_part(v,vp,$1) v from t limit 1")) {
                assertFactory("s\tv\nβ\tβ\n", factory);
                bindVariableService.setInt(0, 0);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "field position must not be zero");
                }
                bindVariableService.setInt(0, -1);
                assertFactory("s\tv\n😀\t😀\n", factory);
            }
        });
    }

    @Test
    public void testColumnTextArrayMembership() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table names (s string, v varchar, k symbol index)");
            execute("insert into names values ('a','a','a'), ('β','β','β'), ('public','public','public'), (null,null,null)");
            assertBatchMatchesLegacy("select s <> all('{a,β}'::text[]), v <> all('{a,β}'::text[]), "
                    + "s <> all(current_schemas(true)), v <> all('{}'::text[]) from names");
            final VarcharArrayParser array = new VarcharArrayParser();
            array.of("{β,NULL}");
            bindVariableService.setArray(0, array);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select s in ($1) a, v in ($1) b, k in ($1) c from names")) {
                assertFactory("a\tb\tc\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\n", factory);
                array.of("{public}");
                bindVariableService.setArray(0, array);
                assertFactory("a\tb\tc\nfalse\tfalse\tfalse\nfalse\tfalse\tfalse\ntrue\ttrue\ttrue\nfalse\tfalse\tfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testColumnTextCasts() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_casts (bo boolean, b byte, h short, c char, i int, l long, f float, d double, "
                    + "dt date, us timestamp, ns timestamp_ns, ip ipv4, s string, v varchar, k symbol)");
            execute("insert into text_casts values (true,-128,32767,'β',-2147483647,9223372036854775807L,1.125,-99.75, "
                    + "0,1234567,1234567890,'192.168.0.1','β😀','öß','β'), "
                    + "(false,0,0,null,null,null,null,null,null,null,null,null,null,null,null)");
            final String[] columns = {"bo", "b", "h", "c", "i", "l", "f", "d", "dt", "us", "ns", "ip", "s", "v", "k"};
            for (String target : new String[]{"string", "varchar"}) {
                final StringBuilder sql = new StringBuilder("select ");
                for (String column : columns) {
                    sql.append(column).append("::").append(target).append(',');
                }
                sql.append("length(i::").append(target).append(") from text_casts");
                assertBatchMatchesLegacy(sql.toString());
            }
            assertBatch("select us::string u, ns::varchar n, ip::string p, bo::varchar v from text_casts limit 1",
                    "u\tn\tp\tv\n1970-01-01T00:00:01.234567Z\t1970-01-01T00:00:01.234567890Z\t192.168.0.1\ttrue\n", null);
            assertSameRandomResult("select rnd_int()::string, rnd_double()::varchar, rnd_char()::varchar, rnd_long() from text_casts");
        });
    }

    @Test
    public void testColumnTextDigestsAndQuotedIdentifiers() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, v varchar, b binary)");
            execute("insert into t values ('abc','abc',from_base64('YWJj')), ('β😀','β😀',null), "
                    + "('a\"b','a\"b',from_base64('AQAB')), ('','',from_base64('')), (null,null,null)");
            assertBatch("select md5(s) m, sha1(v) s1, sha256(b) s2 from t limit 1",
                    "m\ts1\ts2\n900150983cd24fb0d6963f7d28e17f72\ta9993e364706816aba3e25717850c26c9cd0d89d"
                            + "\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n", null);
            assertBatch("select quote_ident(s) a, quote_ident(v) b from t", "a\tb\nabc\tabc\n\"β😀\"\t\"β😀\"\n"
                    + "\"a\"\"b\"\t\"a\"\"b\"\n\t\n\t\n", null);
            assertBatchMatchesLegacy("select md5(s), md5(v), md5(b), sha1(s), sha1(v), sha1(b), sha256(s), "
                    + "sha256(v), sha256(b), length(quote_ident(s)), length_bytes(quote_ident(v)), md5(sha1(b)) from t");
        });
    }

    @Test
    public void testColumnTextFormatting() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (b binary, n long, x double)");
            execute("insert into t values (from_base64('AQIDBA=='),1024,1.0), (from_base64(''),0,0.0), (null,null,null)");
            assertBatch("select base64(b,2) b, size_pretty(n) size, bar(x,0.0,2.0,4) bar from t limit 1",
                    "b\tsize\tbar\nAQI=\t1.0 KiB\t██\n", null);
            assertBatchMatchesLegacy("select to_char(b), length(to_char(b)), base64(b,20), length(base64(b,20)), "
                    + "size_pretty(n), bar(x,0.0,2.0,4), length_bytes(bar(x,0.0,2.0,4)) from t");
            assertSameRandomResult("select bar(rnd_double(2),rnd_double(),rnd_double(),4), rnd_long() from t");
        });
    }

    @Test
    public void testColumnTextOrdering() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_order (s string, t string, v varchar, w varchar, k symbol, c char)");
            execute("insert into text_order values ('','a','','a','','a'), "
                    + "('😀','中','😀','中','😀','中'), ('β','β','β','β','β','β'), "
                    + "(null,null,null,null,null,null), ('t',null,'t',null,'t',null)");
            bindVariableService.setStr(0, "😀");
            for (String op : new String[]{"<", ">", "<=", ">="}) {
                assertBatchMatchesLegacy("select s" + op + "t, v" + op + "w, s" + op + "w, v" + op + "t, "
                        + "'β'" + op + "v, v" + op + "'中', s" + op + "null, null" + op + "w, "
                        + "w" + op + "$1, k" + op + "c, upper(s)" + op + "trim(w) from text_order");
                assertSameRandomResult("select rnd_str(1,3,2)" + op + "cast(null as string), "
                        + "cast(null as varchar)" + op + "rnd_varchar(1,3,2), rnd_long() from text_order");
            }
        });
    }

    @Test
    public void testColumnTextPadding() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (s string, v varchar, f string, g varchar, n int)");
            execute("insert into t values ('β😀','β😀','öß','öß',5), ('abcd','abcd','x','x',2), "
                    + "('a','a','','',3), ('','',null,null,0), (null,null,'z','z',2), ('z','z','a','a',-1)");
            assertBatch("select lpad(v,n,g) l, rpad(v,n,g) r, length(lpad(s,n,f)) n from t limit 2",
                    "l\tr\tn\nößöβ😀\tβ😀ößö\t5\nab\tcd\t2\n", null);
            assertBatchMatchesLegacy("select lpad(s,n), rpad(s,n), lpad(s,n,f), rpad(s,n,f), lpad(v,n), rpad(v,n), "
                    + "lpad(v,n,g), rpad(v,n,g), length(rpad(s,n,f)), length_bytes(lpad(v,n,g)) from t");
            assertSameRandomResult("select lpad('abc'::varchar,rnd_int(2,8,0),rnd_varchar(1,3,1)), "
                    + "rpad(rnd_str(2,6,1),rnd_int(2,8,0),rnd_str(1,3,1)), rnd_long() from t");
        });
    }

    @Test
    public void testColumnTextParsingCasts() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_input(s string, v varchar, k symbol)");
            for (String value : new String[]{"123", "-1", "65537", "1.125", "true", "FALSE", "β", "🚢", "",
                    "2020", "2020-04-20T10:15:23.123456789Z", "192.168.1.2"}) {
                execute("insert into text_input values ('" + value + "','" + value + "','" + value + "')");
            }
            execute("insert into text_input values (null,null,null)");
            for (String column : new String[]{"s", "v", "k"}) {
                final StringBuilder q = new StringBuilder("select ");
                for (String target : new String[]{"byte", "short", "char", "int", "long", "float4", "double", "date", "timestamp", "timestamp_ns"}) {
                    q.append(column).append("::").append(target).append(',');
                }
                q.append("length(").append(column).append(") from text_input");
                assertBatchMatchesLegacy(q.toString());
            }
            assertBatchMatchesLegacy("select s::ipv4, v::ipv4, s::boolean, v::boolean, (s::int)::varchar from text_input");
            assertBatch("select (s::char)::ipv4 ip from text_input limit 1", "ip\n\n", null);
            assertBatchMatchesLegacy("select (s::char)::ipv4 from text_input");
            assertBatch("select s::byte b, v::short h, k::int i from text_input limit 3",
                    "b\th\ti\n123\t123\t123\n-1\t-1\t-1\n1\t1\t65537\n", null);
        });
    }

    @Test
    public void testColumnTextReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, p string, r string, v varchar, vp varchar, vr varchar)");
            execute("insert into t values ('βxβ','β','😀','βxβ','β','😀'), ('ab','','x','ab','','x'), "
                    + "('x',null,'x','x',null,'x'), ('',null,null,'',null,null), (null,'p','q',null,'p','q')");
            assertBatch("select replace(s,p,r) a, replace(v,vp,vr) b from t",
                    "a\tb\n😀x😀\t😀x😀\nab\tab\n\t\n\t\n\t\n", null);
            assertBatchMatchesLegacy("select length(replace(s,p,r)), length_bytes(replace(v,vp,vr)), replace(v,'','z') from t");
            assertSameRandomResult("select replace(rnd_str(1,3,2),'',rnd_str(1,2,0)), replace(rnd_varchar(1,3,2),"
                    + "'x'::varchar,rnd_varchar(1,3,0)), rnd_long() from t");
        });
    }

    @Test
    public void testColumnTextSlices() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(s string, v varchar, n int)");
            execute("insert into t values ('β😀z','β😀z',-1), ('ab','ab',1), ('','',0), "
                    + "(null,'xyz',100), ('abc',null,-100), ('x','x',null)");
            assertBatch("select left(s,n) l, right(v,n) r, length(right(s,n)) n, length(left(v,n)) m from t",
                    "l\tr\tn\tm\nβ😀\t😀z\t3\t2\na\tb\t1\t1\n\t\t0\t0\n\txyz\t-1\t3\n\t\t0\t-1\n\t\t-1\t-1\n", null);
            assertBatchMatchesLegacy("select left(s,n), left(v,n), right(s,n), right(v,n), "
                    + "left(right(v,-1),n), length(left(s,n)), length_bytes(right(v,n)) from t");
            assertBatchMatchesLegacy("select substring(s,n,2), substring(v,1,n+100), length(substring(s,1,n)), "
                    + "length(substring(v,-10,2)), substring(left(v,n),1,2) from t");
            assertRowsBeforeErrorOnBothEngines("select substring(v,1,case when n=1 then -1 else 1 end) from t",
                    "β\n", "negative substring length is not allowed");
            assertSameRandomResult("select length(left(rnd_str(1,4,2),rnd_int(-2,3,2))), "
                    + "right(rnd_varchar(1,4,2),rnd_int(-2,3,2)), rnd_long() from t");
        });
    }

    @Test
    public void testColumnTextSubstringFrom() throws Exception {
        // substring(s FROM n) reads from the character n, counted from 1, to the end, as PostgreSQL does: all of the
        // text from a character before the first one, the empty text from one past the last, and NULL for a NULL text or
        // start. A character of four UTF-8 bytes counts as the two chars it has in a STRING, for a VARCHAR too. The
        // start is a column, a constant and a bind variable; length() tells NULL, -1, from the empty text
        assertMemoryLeak(() -> {
            final String[] texts = {null, "", "a", "abcdef", "раз два", "β中😀z", "😀"};
            final Integer[] starts = {null, Integer.MIN_VALUE + 1, -3, 0, 1, 2, 3, 6, 7, 8, Integer.MAX_VALUE};
            execute("CREATE TABLE t (id INT, s STRING, v VARCHAR, n INT)");
            final StringBuilder rows = new StringBuilder("INSERT INTO t VALUES ");
            for (int i = 0; i < texts.length * starts.length; i++) {
                final String text = texts[i / starts.length] == null ? "NULL" : "'" + texts[i / starts.length] + "'";
                rows.append(i == 0 ? "" : ", ").append('(').append(i).append(", ").append(text).append(", ").append(text).append(", ")
                        .append(starts[i % starts.length]).append(')');
            }
            execute(rows.toString());
            final String projection = "SELECT id, substring(s FROM %1$s) a, substring(v FROM %1$s) b, length(substring(s FROM %1$s)) c, length(substring(v FROM %1$s)) d FROM t";
            final StringBuilder expected = new StringBuilder("id\ta\tb\tc\td\n");
            int matches = 0;
            for (int i = 0; i < texts.length * starts.length; i++) {
                final String part = substringFrom(texts[i / starts.length], starts[i % starts.length]);
                appendSubstrings(expected, i, part);
                matches += "z".equals(part) || "a".equals(part) ? 1 : 0;
            }
            assertBatch(String.format(projection, "n"), expected.toString(), null);
            for (Integer start : starts) {
                expected.setLength(0);
                expected.append("id\ta\tb\tc\td\n");
                for (int i = 0; i < texts.length; i++) {
                    appendSubstrings(expected, i * starts.length, substringFrom(texts[i], start));
                }
                final String firsts = projection + " WHERE id % " + starts.length + " = 0";
                assertBatch(firsts.replace("%1$s", start == null ? "NULL::INT" : start.toString()), expected.toString(), null);
                bindVariableService.clear();
                bindVariableService.setInt("n", start == null ? Numbers.INT_NULL : start);
                assertBatch(firsts.replace("%1$s", ":n"), expected.toString(), null);
            }
            bindVariableService.clear();
            // a filter and a group key read the result
            Assert.assertTrue(matches > 0);
            for (String column : new String[]{"s", "v"}) {
                assertBatch("SELECT count() c FROM t WHERE substring(" + column + " FROM n) IN ('a', 'z')", "c\n" + matches + "\n", null);
                assertBatch("SELECT substring(" + column + " FROM 3) k, count() c FROM t WHERE " + column + " IN ('abcdef', 'a') GROUP BY k ORDER BY k",
                        "k\tc\n\t" + starts.length + "\ncdef\t" + starts.length + "\n", null);
            }
        });
    }

    @Test
    public void testColumnTextTransformResults() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, case x%5 when 0 then null when 1 then ' Äβ😀 ' when 2 then '' "
                    + "when 3 then '    ' else '中' end::string s from long_sequence(4103))");
            execute("alter table t add column v varchar");
            execute("update t set v=s::varchar");
            assertBatch("select upper(trim(s)) a, lower(trim(v)) b, length(trim(v)) n, length_bytes(trim(v)) bytes from t limit 1",
                    "a\tb\tn\tbytes\nÄΒ😀\täβ😀\t3\t8\n", null);
            assertBatchMatchesLegacy("select ltrim(s),rtrim(s),trim(s),ltrim(v),rtrim(v),trim(v),lower(s),lower(v),"
                    + "upper(s),upper(v),to_lowercase(s),to_lowercase(v),to_uppercase(s),to_uppercase(v) "
                    + "from t where x%3 != 1 order by x desc");
            assertBatchMatchesLegacy("select lower(s) lo, upper(lo), starts_with(trim(v),lower(lo)), "
                    + "length_bytes(ltrim(v)), position(upper(s),upper(s)) from t limit 11");
            assertBatchMatchesLegacy("select upper(trim(s)) k, sum(length(trim(s))) from t group by k order by k");
            assertSameRandomResult("select trim(rnd_str(2,9,2)), lower(rnd_varchar(2,9,2)), length(lower(rnd_str(2,9,2))) from t limit 40");
        });
    }

    @Test
    public void testColumnTopsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("CREATE TABLE tops (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tops SELECT ts FROM all_types WHERE ts < '2024-01-01T04:30'");
            final StringSink columns = new StringSink();
            try (RecordCursorFactory factory = select("all_types")) {
                final RecordMetadata metadata = factory.getMetadata();
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (i != metadata.getTimestampIndex()) {
                        execute("ALTER TABLE tops ADD COLUMN " + metadata.getColumnName(i) + " " + ColumnType.nameOf(metadata.getColumnType(i)));
                        columns.put(metadata.getColumnName(i)).put(", ");
                    }
                }
            }
            columns.put("ts");
            execute("INSERT INTO tops (" + columns + ") SELECT " + columns + " FROM all_types WHERE ts >= '2024-01-01T04:30'");
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertParquetPartitions("tops", 4);
            assertBatchMatchesLegacy("SELECT * FROM tops", "ts");
            assertBatchMatchesLegacy("SELECT " + caseProjection() + " FROM tops", null);
        });
    }

    @Test
    public void testCompileRequestKeepsRowIdsOfNamedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int x from long_sequence(5))");
            execute("create table u as (select x::int y from long_sequence(5))");
            execute("create table w as (select x::int x, x::timestamp ts from long_sequence(5)) timestamp(ts)");
            final TableToken table = engine.verifyTableName("t");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                context.setQueryEngine(QueryEngine.BATCH);
                // a filter and a projection over the scan keep the row ids of its rows, for the cursor of each execution
                try (RecordCursorFactory factory = compiler.compile("select x + 1 v from t where x % 2 = 0", context, table).getRecordCursorFactory()) {
                    Assert.assertTrue(factory.supportsUpdateRowId(table));
                    for (int pass = 0; pass < 2; pass++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int row = 1; row < 5; row += 2) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.getRecord().getUpdateRowId());
                                Assert.assertEquals(row + 2, cursor.getRecord().getInt(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
                // the request names the table: a scan of another table keeps no row ids, nor does a plain compile
                try (RecordCursorFactory factory = compiler.compile("select y from u", context, table).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.supportsUpdateRowId(engine.verifyTableName("u")));
                }
                try (RecordCursorFactory factory = compiler.compile("select x from t", context).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.supportsUpdateRowId(table));
                }
                // the rows of any other result are not the rows of the scan: the factory keeps no row ids and returns
                // legacy's rows
                for (String sql : new String[]{
                        "select x, count() c from t order by x",
                        "select x, y from t join u on x = y",
                        "select x from t order by x desc",
                        "select x from t order by x desc limit 2",
                        // decorrelation copies the inner scan of t, which keeps the request
                        "SELECT a.x, l.n FROM t a CROSS JOIN LATERAL (SELECT count() n FROM t b WHERE b.x < a.x) l"
                }) {
                    assertRowIdsDropped(compiler, context, sql, table);
                }
                // a backward scan delivers the rows of the table in reverse
                assertRowIdsDropped(compiler, context, "select x from w order by ts desc", engine.verifyTableName("w"));
            }
        });
    }

    @Test
    public void testComputedColumnsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            assertBatchMatchesLegacy("SELECT " + caseProjection() + ", a_int + a_long AS c_sum, a_varchar || 'x' AS c_concat FROM all_types", null);
        });
    }

    @Test
    public void testComputedSymbolCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolSources();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                for (String sql : new String[]{"SELECT w::symbol k, a FROM t", "SELECT w::symbol k, count() c FROM t"}) {
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        // the rows of the first batch are out
                        Assert.assertEquals(sql, 2_047, rowCount);
                        breaker.reset();
                        if (sql.contains("count()")) {
                            // the groups by the key of a symbol have no order
                            TestUtils.assertEquals(sortedRows(expected), printSorted(factory, false));
                        } else {
                            assertFactory(expected, factory);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testComputedSymbolKeysInternOnOutput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, ('s' || (x % 5))::symbol s, rnd_str('a', 'b', NULL) v FROM long_sequence(10_000))");
            assertBatchMatchesLegacyUnordered("SELECT (s || '-' || v)::symbol k, count() c, sum(x) sx FROM t GROUP BY k");
            assertBatchMatchesLegacyUnordered("SELECT x % 3 m, (v || s)::symbol k, max(x) mx FROM t GROUP BY m, k");
            assertBatchMatchesLegacyUnordered("SELECT CASE WHEN x > 5_000 THEN s END::symbol k, count() c FROM t GROUP BY k");
        });
    }

    @Test
    public void testComputedSymbolPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a, v::symbol k FROM t WHERE a > 0", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [a, v::SYMBOL AS k]
                      1 - filter: a > 0
                          read after filter: v
                    """);
            assertExplain("SELECT v::symbol k, count() FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [v::SYMBOL AS k]
                          values: [count()]
                    """);
        });
    }

    @Test
    public void testComputedSymbolsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolSources();
            for (String sql : new String[]{
                    // filter, sort and limit
                    "SELECT w::symbol k, a FROM t WHERE w::symbol <> 'k7'",
                    "SELECT * FROM (SELECT v::symbol k, a FROM t) WHERE k = 'x'",
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) WHERE k IN ('x', '') OR k IS NULL",
                    "SELECT w::symbol k, a FROM t ORDER BY k DESC, a",
                    "SELECT v::symbol k, ts FROM t ORDER BY k, ts LIMIT 7",
                    "SELECT w::symbol k FROM t LIMIT -3",
                    "SELECT w::symbol k FROM t LIMIT 2_040, 2_060",
                    "SELECT k, k k2 FROM (SELECT w::symbol k FROM t)",
                    // aggregates by a computed key and by a column of a projection
                    "SELECT v::symbol k, count() c, sum(a) sa FROM t ORDER BY k",
                    "SELECT w::symbol k, count() c FROM t ORDER BY c DESC, k LIMIT 5",
                    "SELECT k, count() c, first(a) f FROM (SELECT v::symbol k, a FROM t) ORDER BY k",
                    "SELECT DISTINCT v::symbol k FROM t ORDER BY k",
                    "SELECT count_distinct(w::symbol) c, first(v::symbol) f, last(v::symbol) l, mode(str::symbol) m FROM t",
                    "SELECT k, sum(a) s FROM (SELECT v::symbol k, a FROM t) GROUP BY ROLLUP(k) ORDER BY k",
                    // joins compare the keys of two dictionaries by value
                    "SELECT x.k, x.a, y.a FROM (SELECT v::symbol k, a FROM t LIMIT 20) x JOIN (SELECT str::symbol k, a FROM t LIMIT 30) y ON x.k = y.k",
                    "SELECT x.k, y.k FROM (SELECT v::symbol k FROM t LIMIT 20) x JOIN (SELECT v::symbol k FROM t LIMIT 30, 60) y ON x.k = y.k",
                    "SELECT x.k, x.a, y.a FROM (SELECT w::symbol k, a FROM t) x JOIN (SELECT w::symbol k, a FROM t WHERE a > 3) y ON x.k = y.k",
                    "SELECT x.k, y.s, y.a FROM (SELECT v::symbol k FROM t LIMIT 20) x LEFT JOIN (SELECT s, a FROM t LIMIT 30) y ON x.k = y.s",
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) x ASOF JOIN (SELECT ts, str::symbol k, a FROM t) y ON k",
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) x LT JOIN (SELECT ts, v::symbol k, a FROM t) y ON k",
                    // one key on both sides, where SPLICE pairs as legacy does
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t WHERE v = 'x') x SPLICE JOIN (SELECT ts, concat(v, '')::symbol k, a FROM t WHERE v = 'x' AND a > 0) y ON k",
                    // set operations carry the values as strings and restore one dictionary
                    "SELECT v::symbol k FROM t UNION SELECT s FROM t",
                    "SELECT v::symbol k FROM t UNION ALL SELECT str::symbol FROM t",
                    "SELECT * FROM (SELECT v::symbol k, a FROM t LIMIT 100) EXCEPT SELECT s, a FROM t",
                    "SELECT * FROM (SELECT v::symbol k FROM t LIMIT 100) INTERSECT SELECT str::symbol FROM t",
                    // LATEST ON, SAMPLE BY and windows key by a computed column
                    "SELECT * FROM (SELECT ts, w::symbol k, a FROM t) LATEST ON ts PARTITION BY k",
                    "SELECT * FROM (SELECT ts, v::symbol k, a FROM t) WHERE k IN ('x', 'zz') LATEST ON ts PARTITION BY k",
                    "SELECT ts, k, count() c FROM (SELECT ts, v::symbol k FROM t) SAMPLE BY 1h",
                    "SELECT ts, k, count() c FROM (SELECT ts, v::symbol k FROM t) SAMPLE BY 1h FILL(0)",
                    "SELECT ts, v::symbol k, count() c FROM t SAMPLE BY 1h",
                    "SELECT k, ts, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM (SELECT ts, v::symbol k FROM t)",
                    "SELECT k, lag(k) OVER () p, lead(k, 2) OVER (ORDER BY ts) n FROM (SELECT ts, w::symbol k FROM t)",
                    // CTEs and sub-queries
                    "WITH c AS (SELECT v::symbol k, a FROM t LIMIT 40) SELECT * FROM c x JOIN c y ON x.k = y.k",
                    "SELECT * FROM ti WHERE s IN (SELECT v::symbol FROM t)",
                    "SELECT * FROM t WHERE s IN (SELECT str::symbol FROM t)",
                    "SELECT s IN (SELECT 'p'::symbol FROM long_sequence(3)) b, s FROM t",
                    // order-sensitive projections compute a value when it is read
                    "SELECT * FROM (SELECT rnd_symbol('a', 'b', NULL) k, x FROM long_sequence(5_000, 1, 2)) WHERE k = 'a'",
                    "SELECT k, x FROM (SELECT rnd_symbol('a', 'b') k, x FROM long_sequence(100, 1, 2) LIMIT 30) WHERE k = 'b'",
                    "SELECT k, count() c FROM (SELECT rnd_symbol('a', 'b', NULL) k FROM long_sequence(5_000, 1, 2) LIMIT 50) WHERE k <> 'a' GROUP BY k",
                    "SELECT k, k2 FROM (SELECT k, k::string::symbol k2 FROM (SELECT rnd_symbol('a', 'b', NULL) k FROM long_sequence(100, 1, 2) LIMIT 50))",
                    "SELECT k, count() c FROM (SELECT rnd_symbol_weighted('a', 2, 'b', 1) k FROM long_sequence(5_000, 3, 4) LIMIT 4_000) ORDER BY k"
            }) {
                assertSetRowsMatchLegacy(sql);
            }
            // list() gives a second reader no symbol table, as on legacy, so only the rows compare
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertParallelMatchesLegacy(compiler, sqlExecutionContext, "SELECT list('a', NULL, '') k, x FROM long_sequence(7)");
            }
            // the PG and HTTP readers read a SYMBOL value as a symbol and as a string, two at a time
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select("SELECT v::symbol k, w::symbol w FROM t"); RecordCursor batchCursor = batch.getCursor(sqlExecutionContext)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory legacy = select("SELECT v::string k, w FROM t"); RecordCursor legacyCursor = legacy.getCursor(sqlExecutionContext)) {
                    final Record batchRecord = batchCursor.getRecord();
                    final Record legacyRecord = legacyCursor.getRecord();
                    while (legacyCursor.hasNext()) {
                        Assert.assertTrue(batchCursor.hasNext());
                        for (int col = 0; col < 2; col++) {
                            final CharSequence expected = legacyRecord.getStrA(col);
                            final CharSequence symA = batchRecord.getSymA(col);
                            final CharSequence symB = batchRecord.getSymB(col);
                            TestUtils.assertEquals(expected, symA);
                            TestUtils.assertEquals(expected, symB);
                            final CharSequence strA = batchRecord.getStrA(col);
                            final CharSequence strB = batchRecord.getStrB(col);
                            TestUtils.assertEquals(expected, strA);
                            TestUtils.assertEquals(expected, strB);
                            Assert.assertEquals(legacyRecord.getStrLen(col), batchRecord.getStrLen(col));
                        }
                    }
                    Assert.assertFalse(batchCursor.hasNext());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testComputedSymbolsOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            // a value per row grows the dictionaries in every batch
            assertBatchMatchesLegacy("""
                    SELECT a_boolean::symbol c_boolean, a_byte::symbol c_byte, a_short::symbol c_short, a_char::symbol c_char,
                    a_int::symbol c_int, a_long::symbol c_long, a_float::symbol c_float, a_double::symbol c_double, a_date::symbol c_date,
                    ts::symbol c_ts, a_string::symbol c_string, a_varchar::symbol c_varchar, a_long256::symbol c_long256,
                    a_symbol::string::symbol c_symbol, a_ipv4::string::symbol c_ipv4, a_uuid::string::symbol c_uuid,
                    (CASE WHEN a_int > 0 THEN '' ELSE a_string END)::symbol c_empty, 'ü𝄞'::symbol c_utf8, 'abc'::symbol c_constant,
                    NULL::symbol c_null, ts
                    FROM all_types
                    """);
        });
    }

    @Test
    public void testComputedSymbolsParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01', 100_000) ts, (x % 7)::int a, rnd_varchar('x', 'y', '', NULL) v, 'k' || (x % 5_000) w
                        FROM long_sequence(300_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            for (String sql : new String[]{
                    "SELECT a, v::symbol k FROM t WHERE a > 0",
                    // a constant has one dictionary in every driver
                    "SELECT a, 'c'::symbol k, NULL::symbol n FROM t WHERE a > 0",
                    "SELECT w::symbol k, count() c FROM t ORDER BY c DESC, k LIMIT 10",
                    "SELECT k, count() c, sum(a) s FROM (SELECT w::symbol k, a FROM t WHERE a > 2) ORDER BY k",
                    "SELECT * FROM (SELECT ts, w::symbol k, a FROM t WHERE a < 3) LATEST ON ts PARTITION BY k"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            // the drivers compute the projection, whose dictionary they share
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT a, v::symbol k FROM t WHERE a > 0", plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                    -----------------------------------------------
                    | Id | Seg | Operation      | Table | Workers |
                    -----------------------------------------------
                    |  0 | S0  | Ordered Gather |       |       1 |
                    -----------------------------------------------
                    |  1 | S1  | └─Projection   |       |       4 |
                    |* 2 | S1  |   └─Table Scan | t     |       4 |
                    -----------------------------------------------
                    
                      1 - columns: [a, v::SYMBOL AS k]
                      2 - filter: a > 0
                          read after filter: v
                    
                    Note
                      - operation 0 restores scan order for the result
                    """), plan);
        });
    }

    @Test
    public void testCoveringIndexReadsIncludedValuesFromPostings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (price), price LONG, qty INT)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01', 'A', 7, 1), ('2024-01-02', 'B', 8, 2)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final java.nio.file.Path table = java.nio.file.Path.of(configuration.getDbRoot().toString(), engine.verifyTableName("t").getDirName());
            for (String day : new String[]{"2024-01-01", "2024-01-02"}) {
                try (RandomAccessFile data = new RandomAccessFile(table.resolve(day).resolve("price.d").toFile(), "rw")) {
                    data.writeLong(Long.reverseBytes(99));
                }
            }
            assertBatch("SELECT price, qty FROM t WHERE sym = 'A'", "price\tqty\n99\t1\n", null);
            assertBatch("SELECT price FROM t WHERE sym = 'A'", "price\n7\n", null);
            assertBatch("SELECT price FROM t WHERE sym = 'A' LATEST ON ts PARTITION BY sym", "price\n7\n", null);
            assertBatch("SELECT price FROM t WHERE sym IN ('A', 'B') AND price < 9 LATEST ON ts PARTITION BY sym", "price\n7\n8\n", null);
            bindVariableService.setStr(0, "B");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT price FROM t WHERE sym = $1")) {
                TestUtils.assertEquals("price\n8\n", outcome(factory));
                bindVariableService.setStr(0, "A");
                TestUtils.assertEquals("price\n7\n", outcome(factory));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCoveringIndexSparseKeysOnSeveralDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE(v, s), v LONG, s VARCHAR)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x::TIMESTAMP, ('k' || x)::SYMBOL, x, x::VARCHAR FROM long_sequence(120)", context);
            engine.execute("INSERT INTO t SELECT (86_400_000_000L + x)::TIMESTAMP, "
                    + "CASE x % 3 WHEN 0 THEN 'k1' WHEN 1 THEN 'k60' ELSE 'k104' END, x, ('v' || x)::VARCHAR FROM long_sequence(12_000)", context);
            context.changePageFrameSizes(400, 400);
            final String from = " FROM t WHERE ts IN '1970-01-02' AND k IN ('k60','k104')";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT v, s" + from, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record record = cursor.getRecord();
                        for (int row = 1; row <= 12_000; row++) {
                            if (row % 3 != 0) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, record.getLong(0));
                                Assert.assertEquals("v" + row, record.getVarcharA(1).toString());
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                assertParallelMatchesLegacy(compiler, context, "SELECT k, v, s" + from + " AND v < 10_001 LATEST ON ts PARTITION BY k");
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCurrentRowsOrdinalsKeepOnlyTheirPartitionRecord() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x, x%16384 k, CASE WHEN x%4<>0 THEN x END v, x::TIMESTAMP ts"
                    + " FROM long_sequence(32768)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT x,first_value(v) OVER w,first_value(v) IGNORE NULLS OVER w,"
                    + " nth_value(v,1) OVER w,nth_value(v,2) OVER w FROM w WINDOW w AS (PARTITION BY k ORDER BY ts ROWS CURRENT ROW)";
            try (RecordCursorFactory factory = select(sql)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                for (int open = 0; open < 2; open++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        int n = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(++n, row.getLong(0));
                            final long expected = n % 4 == 0 ? Numbers.LONG_NULL : n;
                            for (int column = 1; column <= 3; column++) {
                                Assert.assertEquals(expected, row.getLong(column));
                            }
                            Assert.assertEquals(Numbers.LONG_NULL, row.getLong(4));
                        }
                        Assert.assertEquals(32768, n);
                        final long held = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                        final long partitionRecords = 16384L * Long.BYTES;
                        Assert.assertTrue(held + " bytes", held <= partitionRecords + configuration.getGroupByAllocatorDefaultChunkSize() + 65536L);
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testCursorFunctionAsRecordColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (x INT)");
            assertBatch("SELECT (pg_catalog.pg_class()).relnamespace ns FROM long_sequence(1) ORDER BY ns", "ns\n11\n2200\n", null);
            assertBatch("SELECT ns FROM (SELECT (pg_catalog.pg_class()).relnamespace ns FROM long_sequence(4_100)) ORDER BY ns DESC LIMIT 2", "ns\n2200\n2200\n", null);
            assertBatch("SELECT count() FROM (SELECT pg_class FROM long_sequence(0))", "count\n0\n", null);
            assertBatchMatchesLegacy("SELECT (pg_catalog.pg_class()).relnamespace FROM long_sequence(2)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT pg_class r FROM long_sequence(2) ORDER BY x DESC");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final int nameIndex = factory.getMetadata().getMetadata(0).getColumnIndex("relname");
                // the two records of each x, whose order no key defines
                for (int x = 2; x > 0; x--) {
                    final TreeSet<String> names = new TreeSet<>();
                    for (int i = 0; i < 2; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        names.add(cursor.getRecord().getRecord(0).getStrA(nameIndex).toString());
                    }
                    Assert.assertEquals(new TreeSet<>(List.of("p", "pg_class")), names);
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            execute("INSERT INTO p VALUES (3), (7)");
            writeParquet(engine, "p", "p.parquet", 1);
            assertBatch("SELECT (read_parquet('p.parquet')).x i FROM long_sequence(2) ORDER BY i", "i\n3\n3\n7\n7\n", null);
        });
    }

    @Test
    public void testCursorRewindExecutesAgain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t WHERE x % 3 = 0");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    for (int i = 1; i <= 5; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(3L * i, cursor.getRecord().getLong(0));
                    }
                    cursor.toTop();
                    Assert.assertEquals(3_333, assertMultiplesOfThree(cursor));
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    execute("INSERT INTO t SELECT x + 10_000, timestamp_sequence('2024-01-08', 60_000_000) FROM long_sequence(9)");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    cursor.toTop();
                    Assert.assertEquals(3_336, assertMultiplesOfThree(cursor));
                }
                try (
                        RecordCursorFactory factory = select("SELECT rnd_int() r FROM long_sequence(2_100, 7, 11)");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final StringSink first = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), first, true, false);
                    cursor.toTop();
                    final StringSink second = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), second, true, false);
                    TestUtils.assertEquals(first, second);
                }
                bindVariableService.clear();
                bindVariableService.setLong(0, 7);
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t WHERE x < $1");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    bindVariableService.clear();
                    try {
                        cursor.toTop();
                        Assert.fail("expected the bind variable to be missing");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "undefined bind variable");
                    }
                }
                try (
                        RecordCursorFactory factory = select("SELECT x FROM t");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    execute("ALTER TABLE t ADD COLUMN y INT");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        cursor.toTop();
                        Assert.fail("expected the schema change to fail the second execution");
                    } catch (TableReferenceOutOfDateException ignored) {
                    }
                }
                assertBatch("SELECT count() FROM t", "count\n10009\n", null);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDecimalArithmeticAndRoundingColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String table = "d" + precision;
                final String type = "decimal(" + precision + ",1)";
                execute("create table " + table + " (a " + type + ", b " + type + ", k int)");
                execute("insert into " + table + " values (-2.5m,1.5m,0),(3.5m,-1.5m,-1),(0m,null,null),(null,0m,1),(7.4m,2.0m,2)");
                assertBatchMatchesLegacy("select abs(a), sign(a), -a, a+b, a-b, a*b, a/b, a%b, a+1, b-1, "
                        + "abs(a+b)*b, case when k<1 then -a else b end from " + table + " where k is not null");
                assertBatchMatchesLegacy("select round(a),ceil(a),ceiling(a,k),floor(a,0),round_up(a,k),round_down(a,-1),"
                        + "round_half_even(a),round_half_even(a,k),round(a,k),round(a,null::int),"
                        + "ceil(a,k),ceiling(a),floor(a),round_up(a),round_down(a) from " + table);
                assertBatchMatchesLegacy("select abs(a) from " + table + " where sign(a)=1");
            }
            execute("create table limbs (a decimal(76,2), b decimal(38,3), k int)");
            execute("insert into limbs values (-123456789012345678901234567890123456789012345678.75m,12345678901234567890.125m,-2),"
                    + "(9999999999999999999999999999999999999999999999.25m,-9.25m,1),(null,0m,0)");
            assertBatchMatchesLegacy("select abs(a),sign(a),-a,a+b,a-b,a*b,a/b,a%b,b%a,round_half_even(a,k),round_up(b,k) from limbs");
            bindVariableService.setInt(0, 0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select round_half_even(a,$1) r from d9 where a<0")) {
                assertFactory("r\n-2.0\n", f);
                bindVariableService.setInt(0, 1);
                assertFactory("r\n-2.5\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            bindVariableService.clear();
            bindVariableService.setDecimal(0, 0, 0, 0, 25, ColumnType.getDecimalType(38, 1));
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select a+$1 r from d9 where a<0")) {
                assertFactory("r\n0.0\n", f);
                bindVariableService.setDecimal(0, 0, 0, 0, 35, ColumnType.getDecimalType(38, 1));
                assertFactory("r\n1.0\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            assertBatchMatchesLegacy("select round(a/(k-k),null::int) from d9");
            execute("create table frames as (select x, (x%27-13)::decimal(38,2) a, (x*60000000L)::timestamp ts "
                    + "from long_sequence(4000)) timestamp(ts) partition by day");
            execute("alter table frames convert partition to parquet where ts < '1970-01-03'");
            execute("alter table frames add column b decimal(38,2)");
            execute("insert into frames values (4074,2.50m,244440000000,3.25m)");
            assertBatchMatchesLegacy("select x,sign(a),abs(a),a+b,round(a,(x%4-2)::int) from frames where x%97=0");
            execute("create table boundary (a decimal(76,0), b decimal(76,0))");
            execute("insert into boundary values (1m,2m),(3m,4m),(" + "9".repeat(76) + "m,2m)");
            assertRowsBeforeErrorOnBothEngines("select a+b from boundary", "3\n7\n", "'+' operation failed: Overflow in addition: result exceeds maximum precision");
            assertBatchFailsLikeLegacy("select a/(b-b) from d9", "zero");
            assertBatchFailsLikeLegacy("select a%(b-b) from d9", "zero");
        });
    }

    @Test
    public void testDecimalCastColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table dc (b byte, h short, i int, l long, f float, d double, s string, v varchar, k symbol)");
            execute("insert into dc values (-3,3,5,-5,2.27,-2.27,'2.5','-2.5','0.5'),(0,0,null,null,null,null,null,null,null)");
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String type = "decimal(" + precision + ",1)";
                final String t = "dc" + precision;
                assertBatchMatchesLegacy("select b::" + type + ",h::" + type + ",i::" + type + ",l::" + type + ",f::" + type
                        + ",d::" + type + ",s::" + type + ",v::" + type + ",k::" + type + " from dc");
                execute("create table " + t + " (a " + type + ")");
                execute("insert into " + t + " values (-2.5m),(3.0m),(null)");
                assertBatchMatchesLegacy("select a::byte,a::short,a::int,a::long,a::float4,a::double,a::string,a::varchar,"
                        + "a::decimal(38,2),a::decimal(2,1),length(a::varchar),abs(a)::varchar from " + t);
                assertBatchMatchesLegacy("select a from " + t + " where (a::int)+1=4");
            }
            execute("create table dc_time (d date, t timestamp, n timestamp_ns)");
            execute("insert into dc_time values (-2,3,4),(0,0,0),(null,null,null)");
            for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                final String type = "decimal(" + precision + ",1)";
                assertBatchMatchesLegacy("select d::" + type + ",t::" + type + ",n::" + type + " from dc_time");
            }
            execute("insert into dc_time values (12,12,12)");
            for (String column : new String[]{"d", "t", "n"}) {
                assertBatchFailsLikeLegacy("select " + column + "::decimal(2,1) from dc_time", "[LONG -> DECIMAL(2,1)]");
            }
            execute("create table dcwide (a decimal(76,2))");
            execute("insert into dcwide values (-123456789012345678901234567890123456789012345.25m),(null)");
            assertBatchMatchesLegacy("select a::float4,a::double,a::string,a::varchar from dcwide");
            execute("create table dec_char (c char, i int)");
            execute("insert into dec_char values ('7',0),('8',1)");
            assertBatchMatchesLegacy("select c::decimal(10,2),i::decimal(2,2) from dec_char where i=0");
            assertBatchFailsLikeLegacy("select i::decimal(2,2) from dec_char", "inconvertible");
            bindVariableService.setStr(0, "2.50");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select (a+$1::decimal(5,2))::string r from dc9 where a<0")) {
                assertFactory("r\n0.00\n", f);
                bindVariableService.setStr(0, "3.50");
                assertFactory("r\n1.00\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchFailsLikeLegacy("select a::long from dcwide", "inconvertible");
            assertBatchFailsLikeLegacy("select a::decimal(38,2) from dcwide", "inconvertible");
            assertBatchFailsLikeLegacy("select a::decimal(3,0) from dc4", "inconvertible");
            execute("insert into dc values (0,0,0,0,0,0,'oops','broken','NaN')");
            assertBatchFailsLikeLegacy("select s::decimal(10,2) from dc", "oops");
            assertBatchFailsLikeLegacy("select v::decimal(10,2) from dc", "broken");
            assertRowsBeforeErrorOnBothEngines("select s::decimal(4,1) from dc", "2.5\n\n", "inconvertible value: `oops` [STRING -> DECIMAL(4,1)]");
        });
    }

    @Test
    public void testDecimalComparisonColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table decimal_pairs (a decimal(38,2), b decimal(76,3), c decimal(38,2))");
            execute("insert into decimal_pairs values (12.50m,12.500m,12.50m),(-0.25m,-0.249m,-0.26m),"
                    + "(null,null,null),(null,2.75m,2.75m),(1m,null,null),(100000000000000000000.00m,99999999999999999999.999m,2m)");
            for (String col : new String[]{"b", "c", "12.5m", "12"}) {
                assertBatchMatchesLegacy("select a=" + col + ",a!=" + col + ",a<>" + col + ",a<" + col + ",a<=" + col + ",a>" + col
                        + ",a>=" + col + ",not(a<" + col + "),not(a>=" + col + ") from decimal_pairs");
            }
            assertBatchMatchesLegacy("select a from decimal_pairs where abs(a)>=b and sign(a)<>0");
            assertBatchMatchesLegacy("select a is null,a is not null, null<b from decimal_pairs");
        });
    }

    @Test
    public void testDescribedEmptiedInputChecksItsReadsInOneOrder() throws Exception {
        // an input the plan proves empty checks the reads of the tables it holds at each opening: the description
        // builds one of its scans as it extracts the scan's runtime intervals, the instantiation the other; every
        // execution checks them in one order, so a context denied both tables fails each opening on the same table, one
        // that legacy checks too
        assertMemoryLeak(() -> {
            execute("CREATE TABLE da AS (SELECT x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE db AS (SELECT x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE ds AS (SELECT ('s' || (x % 4))::SYMBOL s, x::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)), INDEX(s) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT * FROM (SELECT da.k, db.ts FROM da JOIN db ON (k) WHERE db.ts < now()) WHERE 1 = 2",
                    "SELECT * FROM (SELECT da.k, db.ts FROM db JOIN da ON (k) WHERE db.ts < now()) WHERE 1 = 2",
                    "SELECT * FROM (SELECT da.k, db.ts FROM da JOIN db ON (k) WHERE db.ts < now() AND da.ts < now()) WHERE 1 = 2",
                    // the description builds the scan whose keys a sub-query lists, and the join over it
                    "SELECT * FROM (SELECT da.k, ds.s FROM da JOIN ds ON (k) WHERE ds.s IN (SELECT s FROM ds WHERE k < 3)) WHERE 1 = 2"
            };
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorizeSelectOnAnyColumn(tableToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied: ").put(tableToken.getTableName());
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String sql : queries) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final String legacy;
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        legacy = describedDenial(factory, context, isDenied);
                    }
                    TestUtils.assertContains(legacy, "permission denied: d");
                    final String batch;
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        // the plan's own execution, then one the plan instantiates while its own is open
                        batch = describedDenial(factory, context, isDenied);
                        final String table = batch.substring("permission denied: ".length());
                        Assert.assertTrue(batch, batch.startsWith("permission denied: ") && sql.contains(" " + table + " "));
                        try (RecordCursor held = factory.getCursor(context)) {
                            Assert.assertFalse(held.hasNext());
                            TestUtils.assertEquals(sql, batch, describedDenial(factory, context, isDenied));
                        }
                        TestUtils.assertEquals(sql, batch, describedDenial(factory, context, isDenied));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testDirectArrayReductions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table arrays as (select x, array[x::double, null::double, (x+1)::double] a, "
                    + "array[0.5d, 1.5d, 2.5d] b from long_sequence(4103))");
            execute("insert into arrays values (4104, null, null)");
            final String select = "select x, array_count(a), array_avg(a), array_sum(a), array_min(a), array_max(a), "
                    + "array_stddev(a), array_stddev_pop(a), array_stddev_samp(a), dim_length(a, 1), "
                    + "dot_product(a, b), dot_product(a, x::double) from arrays";
            assertBatchMatchesLegacy(select + " where x%7=2 order by x desc");
            assertBatchMatchesLegacy(select + " where x>=4103");
            assertBatchMatchesLegacy("select array_sum(a[2:3]), array_avg(a[2:3]), array_stddev_pop(a[2:3]) from arrays where x<=4");
            assertBatchMatchesLegacy("select x from arrays where x>4100 and (x=4104 or array_sum(a)>0) order by x");
            execute("alter table arrays add column c double[]");
            assertBatch("select array_count(c) n, array_sum(c) s, dim_length(c, 1) d, dot_product(a,c) p from arrays limit 1",
                    "n\ts\td\tp\n0\tnull\tnull\t0.0\n", null);
            execute("create table matrices as (select x, array[[x::double, 2d], [null::double, 4d]] m from long_sequence(3))");
            final String strided = "select array_count(t) n, array_sum(t) s, array_avg(t) a, array_min(t) lo, array_max(t) hi, "
                    + "array_stddev_pop(t) sd, dot_product(t,t) p, dot_product(t, 2d) d from (select transpose(m) t from matrices)";
            assertBatchMatchesLegacy(strided);
            assertBatch("select array_count(a[1:1]) n, array_sum(a[1:1]) s, dim_length(a[1:1],1) d from arrays limit 1",
                    "n\ts\td\n0\tnull\t0\n", null);
            final int jit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertBatchMatchesLegacy(select + " where x%7=2 order by x desc");
            } finally {
                sqlExecutionContext.setJitMode(jit);
            }
            assertRowsBeforeErrorOnBothEngines("select dim_length(a, case when x<3 then 1 else 2 end) from arrays",
                    "3\n3\n", "array dimension out of bounds [dim=2, dims=1]");
        });
    }

    @Test
    public void testDirectColumnExpressionKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 9)::INT i, (x % 7)::INT j, x::LONG l, CAST(x / 3.0 AS FLOAT) f, x / 3.0 d FROM long_sequence(4103))");
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                assertBatchMatchesLegacy("SELECT (i+j)*2 n, i>=j b, (-i)::long w, f::double df, l::double dl FROM t WHERE i >= j AND i < j+3");
                assertBatchMatchesLegacy("SELECT i/j vi, l/(l-3) vl, f/(f-f) vf, d/(d-d) vd FROM t WHERE i!=0");
            } finally {
                sqlExecutionContext.setJitMode(saved);
            }
        });
    }

    @Test
    public void testDirectColumnKernelsMatchScalarEdges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, j INT, l LONG, m LONG, f FLOAT, g FLOAT, d DOUBLE, e DOUBLE, b BOOLEAN, c BOOLEAN)");
            final int[] ints = {Numbers.INT_NULL, 0, 1, -1, Integer.MIN_VALUE + 1, Integer.MAX_VALUE};
            final long[] longs = {Numbers.LONG_NULL, 0, 1, -1, Long.MIN_VALUE + 1, Long.MAX_VALUE};
            final double[] values = {Double.NaN, 0.0, 1.0, -1.0, -0.0, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                    Double.MAX_VALUE, Numbers.DOUBLE_TOLERANCE, Math.nextUp(Numbers.DOUBLE_TOLERANCE), Math.nextDown(Numbers.DOUBLE_TOLERANCE)};
            try (TableWriter writer = getWriter("t")) {
                for (int a = 0; a < values.length; a++) {
                    for (int b = 0; b < values.length; b++) {
                        final TableWriter.Row row = writer.newRow();
                        row.putInt(0, ints[a % ints.length]);
                        row.putInt(1, ints[b % ints.length]);
                        row.putLong(2, longs[a % longs.length]);
                        row.putLong(3, longs[b % longs.length]);
                        row.putFloat(4, (float) values[a]);
                        row.putFloat(5, (float) values[b]);
                        row.putDouble(6, values[a]);
                        row.putDouble(7, values[b]);
                        row.putBool(8, (a & 1) == 0);
                        row.putBool(9, (b & 1) == 0);
                        row.append();
                    }
                }
                writer.commit();
            }
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                final StringBuilder sql = new StringBuilder("SELECT i::long,i::double,l::double,f::double,b AND c,b OR c,NOT c");
                for (String pair : new String[]{"ij", "lm", "fg", "de"}) {
                    final char left = pair.charAt(0);
                    final char right = pair.charAt(1);
                    sql.append(",-").append(left);
                    for (String op : new String[]{"+", "-", "*", "/"}) {
                        sql.append(',').append(left).append(op).append(right);
                    }
                    if (left != 'f') {
                        for (String op : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                            sql.append(',').append(left).append(op).append(right);
                        }
                    }
                }
                sql.append(" FROM t");
                assertBatchMatchesLegacy(sql.toString());
                assertBatchMatchesLegacy(sql + " WHERE b OR c");
                assertBatchMatchesLegacy("SELECT i,d FROM t WHERE (i<j OR l>=m) AND NOT (d<e)");
            } finally {
                sqlExecutionContext.setJitMode(saved);
            }
        });
    }

    @Test
    public void testDirectColumnTextKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, v VARCHAR, w VARCHAR, a SYMBOL, b SYMBOL)");
            execute("INSERT INTO t VALUES ('','',NULL,'XY','βγ'), ('A😀','A😀','A😀','βγ','XY'), (NULL,NULL,NULL,NULL,NULL), ('βγ','βγ','βγ','XY','XY')");
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String op : new String[]{"=", "!=", "<>"}) {
                    assertBatchMatchesLegacy("SELECT v" + op + "w, a" + op + "b, s" + op + "a, a" + op + "s, "
                            + "v" + op + "v, a" + op + "'XY', v" + op + "NULL, s" + op + "NULL FROM t");
                }
                assertBatchMatchesLegacy("SELECT length(s) cs, length(v) cv, v=w vv, a=b kk, a=s ks, a='XY' c FROM t");
                assertBatchMatchesLegacy("SELECT length(s)+length(v) n, a!=b k FROM t WHERE v=w OR (a=s AND a!='XY')");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.setStr(0, "XY");
                try (RecordCursorFactory factory = select("SELECT length(s) n FROM t WHERE a=$1")) {
                    assertFactory("n\n0\n2\n", factory);
                    bindVariableService.setStr(0, "βγ");
                    assertFactory("n\n3\n", factory);
                    bindVariableService.setStr(0, null);
                    assertFactory("n\n-1\n", factory);
                }
            } finally {
                sqlExecutionContext.setJitMode(saved);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectKernelsWithRetainedRowErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000) + "\"},{\"x\":3,\"s\":\"last\"}]')");
            final String from = " FROM r, UNNEST(r.j COLUMNS(x INT, s VARCHAR)) u";
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertJoinMatchesLegacy("SELECT length(u.s)+1" + from + " WHERE u.x<>2");
                assertJoinMatchesLegacy("SELECT sum(length(u.s))" + from + " WHERE u.x<>2");
                assertJoinMatchesLegacy("SELECT u.x" + from + " WHERE u.x=2 OR length(u.s)>0");
                assertJoinMatchesLegacy("SELECT u.x" + from + " WHERE u.x<>2 AND length(u.s)>0");
                for (String sql : new String[]{"SELECT u.x, length(u.s)+1" + from, "SELECT u.x" + from + " WHERE length(u.s)>0"}) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select(sql)) {
                        printRowsBeforeError(factory, expected);
                    }
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < 2; i++) {
                            printRowsBeforeError(factory, actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(saved);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectProtocolResultCancellationAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "select x from long_sequence(4100)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertNull(ResultBatch.of(cursor));
            }
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = ResultBatch.of(cursor);
                    Assert.assertNotNull(batch);
                    Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                    final int firstBatchRows = batch.remaining();
                    Assert.assertTrue(firstBatchRows > 0 && firstBatchRows < 4100);
                    batch.skip(firstBatchRows - 1);
                    Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                    Assert.assertEquals(1, batch.remaining());
                    Assert.assertEquals(firstBatchRows, batch.nextRow().getLong(0));
                    breaker.cancel();
                    while (batch.poll() == ResultBatch.Status.READY) {
                        batch.skip(batch.remaining());
                    }
                    Assert.assertEquals(ResultBatch.Status.FAILED, batch.poll());
                    Assert.assertTrue(((CairoException) batch.getFailure()).isInterruption());
                    Assert.assertSame(batch.getFailure(), Assert.assertThrows(CairoException.class, batch::ensureRows));
                    cursor.setDeliveryBlocked(true);
                    cursor.setDeliveryBlocked(false);
                }
                breaker.reset();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = ResultBatch.of(cursor);
                    int count = 0;
                    while (batch.ensureRows()) {
                        final int rows = batch.remaining();
                        for (int i = 0; i < rows; i++) {
                            Assert.assertEquals(++count, batch.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(ResultBatch.Status.END, batch.poll());
                    Assert.assertEquals(4100, count);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectTextSearchAndByteLengths() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table text_input (s string, n string, v varchar, w varchar, k symbol, c char, b binary)");
            execute("insert into text_input values ('😀β','β','😀β','β','😀β','β',from_base64('YWJj')), "
                    + "('','','','','','X',null), (null,null,null,null,null,null,null), "
                    + "('a',null,'a',null,null,'b',from_base64('YQ=='))");
            assertBatchMatchesLegacy("select length(k), length(b), length_bytes(v), starts_with(s,n), starts_with(v,w), "
                    + "strpos(s,n), strpos(v,w), strpos(s,c), position(s,n), position(v,w) from text_input");
            assertBatch("select strpos(s,n) sc, strpos(v,w) vc, length_bytes(v) bytes, length(k) chars, length(b) binary_len "
                    + "from text_input limit 1", "sc\tvc\tbytes\tchars\tbinary_len\n3\t2\t6\t3\t3\n", null);
            assertBatchMatchesLegacy("select starts_with(s,w), strpos(v,n), strpos(k,v), length_bytes(s) from text_input");
        });
    }

    @Test
    public void testEmptyLimitReadsAndReservesNothingBelowIt() throws Exception {
        final AtomicLong builtRows = new AtomicLong();
        runParallel(4, (engine, compiler, context) -> {
            registerRowObserver(engine, "built_row", v -> {
                builtRows.incrementAndGet();
                return v;
            });
            engine.execute("CREATE TABLE hl AS (SELECT (x * 6_000)::INT id FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE hb AS (SELECT x::INT id, x * 2 a FROM long_sequence(" + MEMORY_FLOOR_NARROW_ROWS + "))", context);
            final String join = "SELECT hl.id, hb.a FROM hl LEFT JOIN (SELECT id, built_row(a) a FROM hb) hb ON hl.id = hb.id";
            final String window = "SELECT id, sum(a) OVER (PARTITION BY id % 10) w FROM (SELECT id, built_row(a) a FROM hb)";
            // holds no build of the rows of hb
            final long noBuildLimit = 1L << 20;
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext(), new BindVariableServiceImpl(configuration))) {
                // a LIMIT that keeps no row reads none of its input: the build reads no row of hb and holds none,
                // and neither does the window; the drivers of the probe read no morsel
                for (String limit : new String[]{" LIMIT 0", " LIMIT 5, 5", " LIMIT -0"}) {
                    for (String sql : new String[]{join + limit, window + limit}) {
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        Assert.assertEquals(sql, sql.startsWith(join) ? "id\ta\n" : "id\tw\n", expected);
                        builtRows.set(0);
                        final PlanAnalysis evidence = decodeEvidence(compiler, serial, sql, expected);
                        Assert.assertEquals(sql, 0, builtRows.get());
                        Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
                        final QueryEngine previousEngine = serial.getQueryEngine();
                        serial.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory()) {
                            final StringSink rows = new StringSink();
                            Assert.assertNotNull(sql, memoryFloorRows(factory, serial, noBuildLimit, rows));
                            TestUtils.assertEquals(sql, expected, rows);
                        } finally {
                            serial.setQueryEngine(previousEngine);
                        }
                    }
                }
                final String plan = explainBatch(compiler, serial, join + " LIMIT 0");
                TestUtils.assertContains(plan, "|  0 | Limit                |       |       1 |\n|  1 | └─Projection         |       |       1 |\n|* 2 |   └─Hash Left Join   |");
                // the same factory with a LIMIT that a bind variable gives: an execution of no row builds nothing, one of
                // rows builds and reserves the rows of hb, and one of no row again builds nothing
                final QueryEngine previousEngine3 = serial.getQueryEngine();
                serial.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(join + " LIMIT $1", serial).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{0, 3, 0}) {
                        serial.getBindVariableService().setLong(0, limit);
                        builtRows.set(0);
                        final PlanAnalysis evidence = memoryFloorRows(factory, serial, 0, rows);
                        Assert.assertNotNull(evidence);
                        Assert.assertEquals(limit == 0 ? 0 : MEMORY_FLOOR_NARROW_ROWS, builtRows.get());
                        // the limit fails the build that one of rows makes
                        Assert.assertEquals(limit == 0, memoryFloorRows(factory, serial, noBuildLimit, new StringSink()) != null);
                        withQueryEngine(QueryEngine.LEGACY, serial, () ->
                                TestUtils.assertEquals(printRows(compiler, serial, join + " LIMIT " + limit, QueryEngine.LEGACY), rows)
                        );
                    }
                } finally {
                    serial.setQueryEngine(previousEngine3);
                }
            }
            // the drivers of hb's scan, which would feed the lanes of the build, read no morsel either
            final String parallel = "SELECT hl.id, hb.a FROM hl LEFT JOIN hb ON hl.id = hb.id LIMIT 0";
            TestUtils.assertContains(explainBatch(compiler, context, parallel), "Hash Build");
            final PlanAnalysis evidence = decodeEvidence(compiler, context, parallel, "id\ta\n");
            Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
            // they read those of the build once the LIMIT keeps a row
            final PlanAnalysis oneRow = decodeEvidence(compiler, context, "SELECT hl.id, hb.a FROM hl LEFT JOIN hb ON hl.id = hb.id LIMIT 1", "id\ta\n6000\t12000\n");
            Assert.assertTrue(oneRow.getMetric(PlanAnalysis.Metric.MORSELS) > 0);
        });
    }

    @Test
    public void testEmptyScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, rnd_symbol('x', 'y') s, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatch("SELECT a, ts FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", "a\tts\n", "ts");
            assertBatch("SELECT count() FROM t WHERE ts > '2025' AND ts < '2024'", "count\n0\n", null);
            assertBatch("SELECT a FROM t WHERE s = 'x' AND s = 'y'", "a\n", null);
            assertBatch("SELECT s, sum(a) FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", "s\tsum\n", null);
            assertBatch("SELECT a FROM t WHERE ts > '2025' AND ts < '2024' UNION ALL SELECT a FROM t WHERE a = 7", "a\n7\n", null);
            assertExplain("SELECT a, ts FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Empty Scan | t     |       1 |
                    -------------------------------------
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT a FROM t WHERE ts > '2025' AND ts < '2024' UNION ALL SELECT a FROM t WHERE a = 7", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Union All      |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Empty Scan | t     |       1 |
                    |* 3 | └─Table Scan   | t     |       1 |
                    -----------------------------------------
                    
                      1 - columns: [a]
                      3 - filter: a = 7
                    """);
            assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts = NULL OR ts = '2024-01-01T05:00'", "ts");
            assertBatchMatchesLegacy("SELECT a, ts FROM t WHERE ts IN (NULL, '2024-01-01T05:00')", "ts");
            assertExplain("SELECT a, ts FROM t WHERE ts = NULL OR ts = '2024-01-01T05:00'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in null, 2024-01-01T05:00:00Z
                    
                    Note
                      - output ordered by ts
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select("SELECT s FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(cursor.hasNext());
                Assert.assertNull(cursor.getSymbolTable(0).valueOf(0));
                Assert.assertNull(cursor.newSymbolTable(0).valueOf(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testEmptyScanAuthorizesTheRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_rows (id INT, active BOOLEAN, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_rows VALUES (3, true, 'c', '2020-01-01T00:00:00Z'), (1, false, 'a', '2020-01-01T00:00:01Z')");
            final StringSink authorized = new StringSink();
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorized.put(tableToken.getTableName()).put(columnNames).put('\n');
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    authorized.put(tableToken.getTableName()).put("[*]\n");
                    if (isDenied[0]) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                // a read the plan proves empty still reads the table, as far as the caller's rights go
                for (String sql : new String[]{
                        "SELECT label FROM lp_rows WHERE id = 'abc'",
                        "SELECT label FROM lp_rows WHERE 1 = 2",
                        "SELECT count() FROM lp_rows WHERE 1 = 2",
                        "SELECT label FROM lp_rows WHERE ts > '2030-01-01' AND ts < '2020-01-01'",
                        "SELECT label FROM lp_rows WHERE id > 0"
                }) {
                    final StringSink expected = new StringSink();
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(queryEngine);
                        isDenied[0] = false;
                        authorized.clear();
                        try (RecordCursorFactory factory = engine.select(sql, context)) {
                            factory.getCursor(context).close();
                            // legacy also authorizes when it compiles; the distinct reads must agree
                            if (queryEngine == QueryEngine.LEGACY) {
                                expected.put(distinctLines(authorized));
                                continue;
                            }
                            TestUtils.assertEquals(sql, expected, distinctLines(authorized));
                            // every opening checks the read, a reused factory's too
                            isDenied[0] = true;
                            final CairoException denied = Assert.assertThrows(sql, CairoException.class, () -> factory.getCursor(context).close());
                            TestUtils.assertContains(denied.getFlyweightMessage(), "permission denied");
                        }
                    }
                    Assert.assertTrue(sql, expected.length() > 0);
                }
            }
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatch("SELECT ts, a + 1 AS b, v FROM t WHERE a > 0", "ts\tb\tv\n", "ts");
        });
    }

    @Test
    public void testExpressionHygieneSubqueryKeysReadADeferredResult() throws Exception {
        // a result whose projection calls a random function computes its rows as they are read, so the batches of the
        // sub-query of keys a symbol filter reads defer their projection: the reader of the keys reads them through
        // it, as STRING, SYMBOL and VARCHAR, both for an index scan of the keys and for the set a filter matches
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hyg_keys (s SYMBOL INDEX, v SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO hyg_keys VALUES
                        ('a', 'a', 1, '2024-01-01T00:00:00'), ('b', 'b', 2, '2024-01-01T00:01:00'), ('c', 'c', 3, '2024-01-01T00:02:00')""");
            for (String keys : new String[]{"rnd_str('b')", "rnd_symbol('b')", "rnd_str('b')::VARCHAR"}) {
                for (String column : new String[]{"s", "v"}) {
                    final String sql = "SELECT x FROM hyg_keys WHERE " + column + " IN (SELECT " + keys + " FROM long_sequence(2))";
                    assertBatchMatchesLegacy(sql);
                    assertBatch(sql, "x\n2\n", null);
                }
            }
        });
    }

    @Test
    public void testFilterUnderLimitEvaluatesOnlyTheRowsTheLimitReads() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the n-th kept row, v % 3 <> 0, is v = 3n/2 - 1 for an even n and 3(n+1)/2 - 2 for an odd one; the
            // predicate counts each row it evaluates and waits at v = wait
            final String[] limits = {"10", "1400", "10", "2, 5", "5, 1_400"};
            final int[] waits = {4_000, 4_000, 5, 7, 2_090};
            final int[] evaluated = {14, 2_099, 14, 7, 2_099};
            for (int i = 0; i < limits.length; i++) {
                final String sql = "SELECT v FROM w WHERE test_latched_counter() AND v % 3 <> 0 AND (v <> " + waits[i]
                        + " OR wait_wal_table('waiting')) LIMIT " + limits[i];
                // legacy waits in place, so it reads the table once its WAL is applied, and its parallel filter
                // evaluates whole frames
                execute("INSERT INTO waiting VALUES (" + i + ")");
                drainWalQueue();
                final StringSink expected = new StringSink();
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setParallelFilterEnabled(false);
                try {
                    printSql(sql, expected);
                } finally {
                    sqlExecutionContext.setParallelFilterEnabled(true);
                }
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                execute("INSERT INTO waiting VALUES (" + i + ")");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, waits[i] <= evaluated[i] ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testFilterUnderLimitSkipsTheWaitOfARowItDoesNotRead() throws Exception {
        // the sink fails on any wait, which an asynchronous read would register
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE suspended (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("suspended")).setSuspended(ErrorTag.NONE, "test");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO waiting VALUES (1)");
            // v = 4 waits for the transaction above; a consumer of rows and one of batches read three rows
            final String sql = "SELECT v FROM w WHERE v <> 4 OR wait_wal_table('waiting') LIMIT ";
            withQueryEngine(QueryEngine.BATCH, () -> {
                TaskWait.Sink previous = TaskWait.enter(wait -> Assert.fail("the wait of v = 4 is past the LIMIT"));
                try {
                    for (String limited : new String[]{sql + 3,
                            "SELECT v FROM (SELECT ts, v FROM w WHERE v <> 4 OR wait_wal_table('waiting') ORDER BY ts) LIMIT 3"}) {
                        for (boolean isCursor : new boolean[]{false, true}) {
                            try (RecordCursorFactory factory = select(limited); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                if (isCursor) {
                                    for (int v = 1; v <= 3; v++) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                                    }
                                    Assert.assertFalse(cursor.hasNext());
                                } else {
                                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                                    Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                                    Assert.assertEquals(3, result.remaining());
                                    while (result.remaining() > 0) {
                                        result.nextRow();
                                    }
                                    Assert.assertEquals(ResultBatch.Status.END, result.poll());
                                }
                            }
                        }
                    }
                } finally {
                    TaskWait.enter(previous);
                }
                // a cursor that reads a fourth row reads the first three, and waits at the fourth, as legacy does
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                previous = TaskWait.enter(registered::set);
                try (RecordCursorFactory factory = select(sql + 4); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int v = 1; v <= 3; v++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(v, cursor.getRecord().getLong(0));
                        Assert.assertNull(registered.get());
                    }
                    Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                    Assert.assertNotNull(registered.get());
                } finally {
                    TaskWait.enter(previous);
                }
            });
            // nor does the wait of a row past the LIMIT for a transaction a suspended table never applies fail the query;
            // legacy's parallel filter evaluates whole frames
            final String suspended = "SELECT v FROM w WHERE v <> 4 OR wait_wal_table('suspended', 5) LIMIT 3";
            assertBatch(suspended, "v\n1\n2\n3\n", null);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertBatchMatchesLegacy(suspended);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testFilteredTailReadsNoRowThatFailsBeforeIt() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x a, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.changePageFrameSizes(100, 100);
            context.setQueryEngine(QueryEngine.BATCH);
            // the predicate of row 5_000 fails, and that of any other row holds
            final String filtered = "SELECT a FROM t WHERE (CASE WHEN a = 5_000 THEN 100_000 ELSE 1 END)::DECIMAL(4,0) > 0";
            final String computed = "SELECT a, (CASE WHEN a = 5_000 THEN 100_000 ELSE 1 END)::DECIMAL(4,0) d FROM t WHERE a % 2 = 0";
            for (String limit : new String[]{" LIMIT -3", " LIMIT -4_000, -3_997"}) {
                final long last = limit.equals(" LIMIT -3") ? 10_000 : 6_003;
                final StringSink rows = new StringSink();
                TestUtils.printSql(compiler, context, filtered + limit, rows);
                TestUtils.assertEquals("a\n" + (last - 2) + '\n' + (last - 1) + '\n' + last + '\n', rows);
            }
            final StringSink rows = new StringSink();
            TestUtils.printSql(compiler, context, computed + " LIMIT -2", rows);
            TestUtils.assertEquals("a\td\n9998\t1\n10000\t1\n", rows);
            for (String sql : new String[]{filtered + " LIMIT -5_001", filtered + " LIMIT -20_000", computed + " LIMIT -2_501"}) {
                try {
                    TestUtils.printSql(compiler, context, sql, rows);
                    Assert.fail("expected cast failure: " + sql);
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 100000");
                }
            }
        });
    }

    @Test
    public void testFinanceColumnFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table book (bid double, ask double, sizes double[], prices double[])");
            execute("insert into book values (1,2,array[1.0,2.0],array[2.0,3.0]), "
                    + "(0,-0.5,array[1.0],array[0.0]), (null,1,null,null), (2,null,array[1.0],null)");
            assertBatchMatchesLegacy("select mid(bid,ask), spread(bid,ask), spread_bps(bid,ask), "
                    + "wmid(ask,bid,ask,bid), l2price(ask,sizes,prices), l2price(bid,ask,12.5) from book");
            assertBatchMatchesLegacy("select l2price(x,1,-0.0,1,-0.0),l2price(x,1,-0.0,1,-0.0,1,0,1,0,1,0,1,0) from long_sequence(2)");
            assertBatchMatchesLegacy("select l2price(x,1,7,1,6,1,5,1,4,1,3,1,2) from long_sequence(8)");
            assertSameRandomResult("select l2price(x,2,rnd_double(),2,rnd_double(),2,rnd_double()), rnd_long() from long_sequence(8)");
        });
    }

    @Test
    public void testFirstAndLastOfAllRowsReadOneRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fl AS (SELECT x, CASE WHEN x % 10 IN (0, 1) THEN NULL ELSE x * 1.5 END d, ('s' || x % 4)::SYMBOL s, 'v' || x v,"
                    + " (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE fle (x LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            for (int pass = 0; pass < 2; pass++) {
                // each query with its LIMIT, or null where the aggregate reads all rows of its input
                final String[] queries = {
                        "SELECT first(x) FROM fl", "1",
                        "SELECT last(x) FROM fl", "-1",
                        "SELECT first(x) a, first(d) b, first(v) c, first(s) e, first(x + d) f FROM fl", "1",
                        "SELECT last(x) a, last(d) b, last(v) c, last(s) e, last(x + d) f FROM fl", "-1",
                        "SELECT first(d) a, first(x) b FROM fl WHERE x % 7 = 3 AND x > 9_000", "1",
                        "SELECT last(d) a, last(x) b FROM fl WHERE x % 7 = 3 AND x < 9_000", "-1",
                        "SELECT first(x) FROM fl WHERE s IN ('s3', 's2', 's1')", "1",
                        "SELECT last(x) FROM fl WHERE s IN ('s1', 's2', 's3')", "-1",
                        "SELECT first(y) FROM (SELECT x * 2 y FROM fl WHERE d > 100) WHERE y > 500", "1",
                        "SELECT first(x) FROM (SELECT x FROM fl ORDER BY v DESC)", "1",
                        "SELECT last(x) FROM (SELECT x FROM fl ORDER BY v DESC)", "-1",
                        "SELECT first(x) FROM long_sequence(100) WHERE x > 60", "1",
                        "SELECT first(x) FROM fl WHERE x < 0", "1",
                        "SELECT last(x) FROM fl WHERE x < 0", "-1",
                        "SELECT first(x) a, first(d) b FROM fle", "1",
                        "SELECT last(x) a, last(d) b FROM fle", "-1",
                        // the values come from no row, from two rows, from the rows that pass a filter, or from each group
                        "SELECT first(x) a, last(x) b FROM fl", null,
                        "SELECT first(x) a, count() b FROM fl", null,
                        "SELECT first_not_null(d) FROM fl", null,
                        "SELECT last_not_null(d) FROM fl", null,
                        "SELECT last(x) FROM long_sequence(100) WHERE x < 60", null,
                        "SELECT first(x) FILTER (WHERE x > 100) FROM fl", null,
                        "SELECT s, first(x) FROM fl GROUP BY s ORDER BY s", null
                };
                for (int i = 0; i < queries.length; i += 2) {
                    final String sql = queries[i];
                    assertBatchMatchesLegacy(sql);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final String plan = getPlanSink(sql).getSink().toString();
                        if (queries[i + 1] == null) {
                            TestUtils.assertNotContains(sql, plan, "limit: ");
                            TestUtils.assertNotContains(sql, plan, "Limit");
                        } else {
                            TestUtils.assertContains(sql, plan, "limit: " + queries[i + 1]);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                // a value of a row that the aggregate does not report fails no query
                assertBatch("SELECT first(CASE WHEN x = 1 THEN 7 ELSE x + 100_000 END::DECIMAL(4, 0)) f FROM fl", "f\n7\n", null);
                assertBatch("SELECT last(CASE WHEN x = 20_000 THEN 7 ELSE x + 100_000 END::DECIMAL(4, 0)) f FROM fl", "f\n7\n", null);
                execute("ALTER TABLE fl CONVERT PARTITION TO PARQUET WHERE ts > 0");
            }
        });
    }

    @Test
    public void testFrameGatherConvertedColumnsAndRepeatedWinners() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table q(ts timestamp, k int, n int, v varchar) timestamp(ts) partition by day bypass wal");
            execute("insert into q select timestamp_sequence('1970-01-02', 1000000), (100-x)::int, x::int, (x*2)::varchar from long_sequence(50)");
            execute("alter table q add column b byte");
            execute("insert into q values ('1970-01-02T00:01:00',0,61,'122',0), ('1970-01-03T00:00:00',101,62,'124',7)");
            execute("alter table q convert partition to parquet list '1970-01-02'");
            execute("alter table q alter column n type string");
            execute("alter table q alter column v type int");
            execute("alter table q alter column b type varchar");
            assertBatchMatchesLegacy("select k,n,v,b from q order by k limit 3");
            execute("create table m as (select x, timestamp_sequence('1970-01-01T23:59:59',250000) ts from long_sequence(253))"
                    + " timestamp(ts) partition by day bypass wal");
            assertBatchMatchesLegacy("select m.x,q.k,q.n,q.v,q.b from m asof join q");
        });
    }

    @Test
    public void testFrameKeepCapacityWakesOnlyWhatItAdmits() throws Exception {
        // at 16 and 24 MiB only the head of the ordered gather of an ASOF and a HORIZON JOIN over q's Parquet frames may
        // hold the decode pages of its lookup's frames, and the other drivers wait for them. A release of capacity wakes
        // a waiting driver only when its pages fit beside those of the others, in the order the drivers began to wait,
        // and a driver whose pages do not fit waits on, for its morsel to become the head. So the drivers wait about
        // once a morsel, and a wake that the share then refuses again comes only from a driver whose lookup had not
        // measured its frames, at most one for each driver. Before, every release woke every waiting driver, each of
        // which was refused again and waited again: about 360 futile wakes and 430 waits for 83 morsels
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String[] shape : SEGMENT_FRAME_LOOKUP_SHAPES) {
                final String sql = shape[0];
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{16L << 20, 24L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final String counts = sql + ": " + evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) + " waits, " + evidence.getMetric(PlanAnalysis.Metric.FUTILE_WAKES)
                                + " futile wakes, " + evidence.getMetric(PlanAnalysis.Metric.MORSELS) + " morsels";
                        // the drivers of 4 workers and that of the query's thread
                        Assert.assertTrue(counts, evidence.getMetric(PlanAnalysis.Metric.FUTILE_WAKES) <= 5);
                        Assert.assertTrue(counts, evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) <= evidence.getMetric(PlanAnalysis.Metric.MORSELS) + 5);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFrameKeepDriversLetGoOfTheirFramesAsTheyEnd() throws Exception {
        // at 100 MiB every driver of an ASOF and a HORIZON JOIN over q's Parquet frames holds the frames of its lookup
        // under its reservation, at most what the reservation measured, and keeps them from one morsel to the next. Once
        // the consumer has read the rows and the drivers have ended, none holds a frame or a reservation: a driver lets
        // go of them as its claim finds no morsel left, before the execution ends
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String[] shape : SEGMENT_FRAME_LOOKUP_SHAPES) {
                final String sql = shape[0];
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    final AtomicLong heldPages = new AtomicLong(-1);
                    final PlanAnalysis evidence = memoryFloorRowsAround(factory, context, 100L << 20, rows, tracker -> {
                    }, tracker -> {
                        awaitDriversParked(pool);
                        heldPages.set(tracker.getBudget().getDecodePageBytes());
                    });
                    TestUtils.assertEquals(sql, expected, rows);
                    // a driver lets go of its frames with their reservation, which four drivers would hold, 38 MB
                    Assert.assertEquals(sql, 0, heldPages.get());
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.FRAME_BYTES) > 0 && evidence.getMetric(PlanAnalysis.Metric.FRAME_BYTES) < evidence.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFrameKeepFailedMorselLetsGoOfItsDecodedStorage() throws Exception {
        // the shape of testMemoryAccountFailedMorselLetsGoOfItsPages: two drivers of the hash build over t's 2 MB Parquet
        // days take turns on the decompressed pages under 3.5 MiB. The first row a driver evaluates fails its morsel once
        // the other driver waits for pages, and the other then decodes its own morsel. A driver that leaves its morsel by
        // failure lets go of what its source decoded, and the query raises the failing row's error, never that of the
        // other driver, whose decode would fail the limit next to storage that the failed driver kept
        runParallel(2, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rpad(x::VARCHAR, 2_000, 's')::VARCHAR s, timestamp_sequence('2024-01-01', 86_400_000) ts"
                    + " FROM long_sequence(2_001)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("CREATE TABLE x AS (SELECT 1L k FROM long_sequence(1))", context);
            final AtomicBoolean isArmed = new AtomicBoolean();
            // a latch per execution, so the failing row of each waits until the other driver claimed its morsel and
            // parked for pages: a failure before that claim would leave the other morsel unclaimed
            final AtomicReference<CountDownLatch> waited = new AtomicReference<>();
            final AtomicBoolean isWaitSeen = new AtomicBoolean();
            final AtomicLong failedId = new AtomicLong();
            registerRowObserver(engine, "fail_once_waited", id -> {
                if (isArmed.compareAndSet(true, false)) {
                    try {
                        isWaitSeen.set(waited.get().await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    failedId.set(id);
                    throw CairoException.nonCritical().put("morsel fails at ").put(id);
                }
                return id;
            });
            final String sql = "SELECT x.k, t.id FROM x LEFT JOIN (SELECT id, fail_once_waited((id + length(s) - 2_000)::INT) v FROM t) t ON x.k = t.v";
            assertPlanLine(compiler, context, sql, "Hash Build", 2);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 7L << 19);
                engine.getBatchTestHooks().setPageWaitObserver(() -> waited.get().countDown());
                for (int i = 0; i < 4; i++) {
                    waited.set(new CountDownLatch(1));
                    isWaitSeen.set(false);
                    isArmed.set(true);
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.fail("no row survives the failure");
                            }
                        }
                    });
                    TestUtils.assertContains(failure.getFlyweightMessage(), "morsel fails at " + failedId.get());
                    Assert.assertTrue("no driver waited for the pages of the failing morsel", isWaitSeen.get());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            } finally {
                engine.getBatchTestHooks().setPageWaitObserver(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
                engine.getFunctionFactoryCache().getFactories().remove("fail_once_waited");
            }
        });
    }

    @Test
    public void testGatherKeepsLimitBatchOfFrameCompletedAfterStop() throws Exception {
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts, ('v' || x)::VARCHAR v FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (0, '1970-01-02', 'v0')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            // Both workers stay in a job until the consumer has the batch of the frame: the consumer runs the first driver,
            // which claims the frame, offers its only batch and yields. The workers then run both drivers to their check of
            // the breaker, the first driver past its offer, and hold them there until the limit has stopped the gather.
            final TestWorkerPool pool = new TestWorkerPool("gather-stop", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final CountDownLatch delivered = new CountDownLatch(1);
            pool.assign(context -> {
                awaitLatch(delivered);
                return false;
            });
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            final Thread consumer = Thread.currentThread();
            final CountDownLatch held = new CountDownLatch(2);
            final CountDownLatch stopped = new CountDownLatch(1);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 2)
            ) {
                context.with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public int getState(long millis, long fd) {
                        if (Thread.currentThread() != consumer && delivered.getCount() == 0) {
                            held.countDown();
                            awaitLatch(stopped);
                        }
                        return super.getState(millis, fd);
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        if (Thread.currentThread() == consumer && delivered.getCount() > 0 && StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()
                                .filter(f -> f.getClassName().equals("io.questdb.griffin.batch.BatchPipeline") && f.getMethodName().equals("driveStages"))
                                .isPresent())) {
                            delivered.countDown();
                            awaitLatch(held);
                        }
                        super.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                });
                final long before = Unsafe.getMemUsedByTag(tag);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT x, ts, v FROM t WHERE x % 2 = 1 LIMIT 10", context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    stopped.countDown();
                    awaitDriversParked(pool);
                    Assert.assertTrue("the frame of the batch the cursor reads stays decoded",
                            Unsafe.getMemUsedByTag(tag) - before >= 1_000L * Long.BYTES);
                    final Record record = cursor.getRecord();
                    for (long x = 1; x < 20; x += 2) {
                        Assert.assertEquals(x, record.getLong(0));
                        Assert.assertEquals(x, record.getTimestamp(1));
                        TestUtils.assertEquals("v" + x, record.getVarcharA(2));
                        Assert.assertEquals(x < 19, cursor.hasNext());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            } finally {
                delivered.countDown();
                stopped.countDown();
                pool.halt();
            }
        });
    }

    @Test
    public void testGatherReleasesFinishedParquetFrames() throws Exception {
        // the drivers the test awaits park as the gather is full, not for a read
        readOnTheDriver();
        final int frameRows = 8192;
        final int rowCount = 16 * frameRows;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("gather-owner", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long limit = configuration.getQueryMemoryLimitBytes();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final long before = Unsafe.getMemUsedByTag(tag);
                // a backward scan decodes descending windows, whose batches keep their packed rows: what a paused batch
                // leaves is the memory of a released window, at most a frame of x, each parked driver keeps for its next
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 8192 = 1 ORDER BY ts DESC", context).getRecordCursorFactory()) {
                    for (boolean earlyClose : new boolean[]{true, false}) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            awaitDriversParked(pool);
                            final long retained = Unsafe.getMemUsedByTag(tag) - before;
                            Assert.assertTrue("decoded bytes with one paused batch: " + retained, retained < 5L * frameRows * Long.BYTES);
                            Assert.assertEquals(rowCount - frameRows + 1, cursor.getRecord().getLong(0));
                            if (!earlyClose) {
                                for (long expected = rowCount - 2L * frameRows + 1; expected > 0; expected -= frameRows) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                    }
                }
                assertCompactedParquetPin(compiler, context, pool, frameRows, rowCount);
                long denseBytes = 0;
                for (boolean computed : new boolean[]{true, false}) {
                    try (RecordCursorFactory factory = compiler.compile("SELECT " + (computed ? "x+1" : "x") + " FROM t", context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        Assert.assertTrue(batch.ensureRows());
                        awaitDriversParked(pool);
                        final long retained = Unsafe.getMemUsedByTag(tag) - before;
                        if (computed) {
                            // the batches keep no decoded frame: what stays is the memory each of the four drivers
                            // keeps to decode its next window into, a window of at most a frame of x and the
                            // descriptors of its column
                            Assert.assertTrue("decoded bytes with computed batches: " + retained, retained < 4L * 2 * frameRows * Long.BYTES);
                        } else {
                            denseBytes = retained;
                            Assert.assertTrue("dense frames released while queued: " + retained, retained >= (long) frameRows * Long.BYTES);
                        }
                        Assert.assertEquals(computed ? 2 : 1, batch.nextRow().getLong(0));
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final long retained = Unsafe.getMemUsedByTag(tag) - before;
                    Assert.assertTrue("dense bytes [unlimited=" + denseBytes + ", bounded=" + retained + ']',
                            retained + frameRows * Long.BYTES < denseBytes);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testGenerateSeriesCancellation() throws Exception {
        assertMemoryLeak(() -> {
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String series : new String[]{
                        "generate_series(1, 9_000_000_000_000_000_000)",
                        "generate_series(0.0, 1e300, 1.0)",
                        "generate_series(0::timestamp, 9_000_000_000_000_000_000::timestamp, 1)",
                        "generate_series(0::timestamp, 9_000_000_000_000_000_000::timestamp, '1M')"
                }) {
                    try (RecordCursorFactory factory = select("SELECT * FROM " + series)) {
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation of " + series);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertEquals(series, 2_047, rowCount);
                        }
                        breaker.reset();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int i = 0; i < 3 * BATCH_ROW_COUNT; i++) {
                                Assert.assertTrue(cursor.hasNext());
                            }
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testGeoColumnPredicatesAndDistance() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table points (lat double, lon double, cx double, cy double, r double)");
            execute("insert into points values (0,0,0,0,0), (52,-2,51,-1,100), (0,0,1,2,-1), "
                    + "(null,1,2,3,0), (2,1,null,0,null)");
            assertBatchMatchesLegacy("select within_box(lat,lon,0,0,cx,cy), within_radius(lat,lon,cx,cy,r), "
                    + "geo_distance_meters(lat,lon,cx,cy), geo_distance_meters(51,-1,lat,lon), "
                    + "geo_within_radius_latlon(lat,lon,cx,cy,r), geo_within_radius_latlon(lat,lon,51,-1,100) from points");
            assertSameRandomResult("select within_radius(rnd_double(),rnd_double(),0,0,r), "
                    + "geo_within_radius_latlon(rnd_double(),rnd_double(),0,0,r), rnd_long() from points");
            execute("create table positions (lat double, lon double)");
            execute("insert into positions values (0,0),(91,0)");
            assertRowsBeforeErrorOnBothEngines("select geo_within_radius_latlon(lat,lon,0,0,1) from positions",
                    "true\n", "latitude must be between -90 and 90 [value=91.0]");
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEveryFrameTable() throws Exception {
        // the time frames of a lookup table, which the frame lookup of each driver holds open, and of a window join's
        // slave, which its shared rows hold open
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            hashSplitAssertOpenFailuresReleaseSharedObjects(engine, compiler, context,
                    "SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k ASOF JOIN (s WHERE v > 2) s ON (j) JOIN w ON t.id = w.lo",
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (k) LIST (-5s, 0s, 5s) AS h",
                    "SELECT m.id, sum(q.id) s FROM m WINDOW JOIN q ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING"
            );
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEverySetDirectory() throws Exception {
        // the partitions of a set operation's directory, which the lane of each driver holds open, in the drivers of
        // its branches' scans or behind a fan-out over function scans
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            final String left = "SELECT x % 37 % 5 g, x % 37 k FROM long_sequence(20_000)";
            final String right = "SELECT x % 13 % 5 g, x % 13 k FROM long_sequence(10_000)";
            hashSplitAssertOpenFailuresReleaseSharedObjects(engine, compiler, context,
                    "SELECT g, count() n, sum(k) s FROM (" + left + " UNION " + right + ") GROUP BY g ORDER BY g",
                    "SELECT g, count() n, sum(k) s FROM (" + left + " INTERSECT " + right + ") GROUP BY g ORDER BY g",
                    "SELECT k, count() n FROM (SELECT k FROM t EXCEPT SELECT k FROM u) GROUP BY k ORDER BY k"
            );
        });
    }

    @Test
    public void testIPv4MathColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ips (a ipv4, b ipv4, n int)");
            execute("insert into ips values ('255.255.255.255','0.0.0.1',1), ('192.0.0.1','128.0.0.2',-1), "
                    + "('0.0.0.1','0.0.0.1',0), (null,'0.0.0.2',5), ('0.0.0.2',null,null)");
            final String select = "select a&b, a|b, ~a, a-b, a-n, a+n, n+a from ips";
            assertBatchMatchesLegacy(select);
            assertBatchMatchesLegacy(select + " where n != 0");
        });
    }

    @Test
    public void testIndexEstimateBoundsBitmapBlockSeeks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX CAPACITY 8, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT timestamp_sequence(0, 1), CASE WHEN x % 4 = 0 THEN 'A' ELSE 'B' END, x FROM long_sequence(100_000)");
            final String sql = "SELECT v FROM t WHERE k = 'A' AND ts >= 40_000L::timestamp AND ts < 60_000L::timestamp";
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Frame Scan");
                TestUtils.assertContains(plan, "index count unavailable within the sample budget");
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexFetchMixedNativeAndParquet() throws Exception {
        // a mixed native and Parquet table exercises ScanRows.Fetch.isMapped on batches lying strictly in mapped native
        // frames (fast readPages path, zero fetch decodes), batches spanning native and Parquet frames, and native
        // batches after an unmapped Parquet frame
        keepWideFileValues();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            CASE
                                WHEN x <= 2_500 THEN CASE WHEN x <= 2_000 THEN 0 ELSE 1 END
                                WHEN x <= 5_000 THEN CASE WHEN x <= 3_000 THEN 0 WHEN x <= 4_500 THEN 1 ELSE 3 END
                                WHEN x <= 7_500 THEN CASE WHEN x <= 6_000 THEN 1 ELSE 3 END
                                WHEN x <= 10_000 THEN 2
                                ELSE 3
                            END::INT k,
                            x,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE rpad('v_' || x, 600, 'p') END::VARCHAR v,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE x * 1.5 END d,
                            timestamp_sequence('2024-01-01', 34_560_000) ts
                        FROM long_sequence(13_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // 6 daily partitions: Day 0 native, Day 1 native, Day 2 Parquet, Day 3 native, Day 4 Parquet, Day 5 active native
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-03', '2024-01-05'");
            // k = 0 lies strictly in mapped frames (Day 0 & Day 1) -> zero Parquet fetch decodes
            final String nativeOnly = "SELECT k, ts, x, v, d FROM t WHERE k = 0 ORDER BY k, ts";
            assertBatchMatchesLegacy(nativeOnly);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(nativeOnly)) {
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                    evidence = metrics.metrics();
                }
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // k = 0 (mapped Day 0..1), k = 1 (spans Day 0..1 + Parquet Day 2), k = 2 (mapped Day 3 past unmapped Day 2),
            // and k = 3 (spans mapped Day 1 + Parquet Day 2 + Parquet Day 4 + native Day 5)
            final String mixed = "SELECT k, ts, x, v, d FROM t ORDER BY k, ts";
            assertBatchMatchesLegacy(mixed);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(mixed)) {
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                    evidence = metrics.metrics();
                }
                Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES) >= 2);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testIndexScanCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 50_000);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                for (String sql : new String[]{"SELECT * FROM bt WHERE sym IN ('AA', 'C') AND v % 2 = 0", "SELECT * FROM pt WHERE sym != 'AB'",
                        "SELECT DISTINCT sym FROM pt"}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        assertFactory(expected, factory);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testIndexScanCompileFailuresReleaseEverything() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, sym SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1, 'A'), ('2024-01-02', 2, 'B')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT a FROM t WHERE sym ~ '['", 29, "Unclosed character class");
            assertException("SELECT a FROM t WHERE sym !~ '['", 30, "Unclosed character class");
        });
    }

    @Test
    public void testIndexScanExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE keys (k SYMBOL)");
            assertExplain("SELECT * FROM t WHERE sym = 'A'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN ('A', 'B') AND v > 0 AND ts IN '2024-01-02'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym IN ('A', 'B')
                          intervals: ts in [2024-01-02, 2024-01-03)
                          filter: v > 0
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym != 'A'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym != 'A'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym NOT IN ('A', NULL)", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym NOT IN ('A', null)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN (SELECT k FROM keys)", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Index Scan     | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | keys  |       1 |
                    -----------------------------------------
                    
                      0 - keys: sym IN (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym LIKE 'A%'", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym LIKE 'A%'
                          filter: sym LIKE 'A%'
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' ORDER BY ts DESC", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
            assertExplain("SELECT * FROM t WHERE sym IN ('A', 'B') AND ts IN '2024-01-02' ORDER BY sym, ts DESC", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym IN ('A', 'B')
                          intervals: ts in [2024-01-02, 2024-01-03)
                          order: sym, ts desc
                    """);
            assertExplain("SELECT * FROM t WHERE ts IN '2024-01-02' ORDER BY sym DESC, ts", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - intervals: ts in [2024-01-02, 2024-01-03)
                          order: sym desc, ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' AND ts > now()", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          intervals: ts > now()
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE sym = 'A' AND ts IN ('2024-01-02', '2024-01-04')", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Index Scan | t     |       1 |
                    -------------------------------------
                    
                      0 - keys: sym = 'A'
                          intervals: ts in 2024-01-02T00:00:00Z, 2024-01-04T00:00:00Z
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT DISTINCT sym FROM p WHERE ts IN '2024-01-02'", """
                    ----------------------------------------------
                    | Id | Operation           | Table | Workers |
                    ----------------------------------------------
                    |* 0 | Distinct Index Scan | p     |       1 |
                    ----------------------------------------------
                    
                      0 - keys: [sym]
                          intervals: ts in [2024-01-02, 2024-01-03)
                    """);
            execute("CREATE TABLE bounds (lo TIMESTAMP)");
            assertExplain("SELECT DISTINCT sym FROM p WHERE ts >= (SELECT lo FROM bounds)", """
                    -----------------------------------------------
                    | Id | Operation           | Table  | Workers |
                    -----------------------------------------------
                    |* 0 | Distinct Index Scan | p      |       1 |
                    |  1 | └─Subquery #1       |        |       1 |
                    |  2 |   └─Table Scan      | bounds |       1 |
                    -----------------------------------------------
                    
                      0 - keys: [sym]
                          intervals: ts >= (subquery #1)
                    """);
        });
    }

    @Test
    public void testIndexScanFallsBackToFrameScan() throws Exception {
        assertMemoryLeak(() -> {
            final boolean[] isIndexUnreadable = {true};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    // a read through the index opens the index of a partition past the frames the estimate probes
                    return isIndexUnreadable[0] && Utf8s.containsAscii(name, "2024-01-12") && Utf8s.containsAscii(name, "sym.k");
                }
            };
            execute("""
                    CREATE TABLE f AS (
                        SELECT timestamp_sequence('2024-01-01', 600_000_000) ts, CASE WHEN x % 10 = 0 THEN 'S' || (x / 10 % 300) ELSE 'Q' END::SYMBOL sym, x v
                        FROM long_sequence(3_000)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE g AS (SELECT * FROM f) TIMESTAMP(ts) PARTITION BY DAY");
            // the keys select most rows, or are more than the estimate counts, and the frames are filtered instead
            for (String keys : new String[]{"sym = 'Q'", "sym IN ('Q', 'S10')", "sym NOT LIKE 'S1%'", "sym LIKE 'S1%'", "sym LIKE 'S%'"}) {
                final StringSink expected = new StringSink();
                printSql("SELECT * FROM g WHERE " + keys, expected);
                engine.releaseAllReaders();
                assertBatch("SELECT * FROM f WHERE " + keys, expected.toString(), "ts");
            }
            // few rows, or the keys of a sub-query: the index is read
            for (String keys : new String[]{"sym = 'S10'", "sym IN ('S10', 'S20')", "sym LIKE 'S10%'", "sym IN (SELECT 'Q'::VARCHAR FROM long_sequence(1))"}) {
                final StringSink expected = new StringSink();
                printSql("SELECT * FROM g WHERE " + keys, expected);
                engine.releaseAllReaders();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT * FROM f WHERE " + keys)) {
                    assertFactoryFails(factory, "could not open");
                    isIndexUnreadable[0] = false;
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    isIndexUnreadable[0] = true;
                }
            }
        });
    }

    @Test
    public void testIndexScanFiltersFramesByKeysOfAnyNumber() throws Exception {
        // the keys have most of the rows, so the scan reads the symbols of all rows in place of the index: it compares them
        // with up to 16 keys, and looks for more in the bits of the keys
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT CASE WHEN x % 101 = 0 THEN NULL WHEN x % 97 = 0 THEN 'rare' || x % 5 ELSE 's' || x % 40 END::SYMBOL s, x,"
                    + " timestamp_sequence('2024-01-01', 17_280_000) ts FROM long_sequence(20_003)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            // symbols that the first partitions do not know
            execute("INSERT INTO t SELECT 'new' || x % 3, x, timestamp_sequence('2024-01-05T12', 17_280_000) FROM long_sequence(3_000)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
            for (int count : new int[]{12, 15, 16, 17, 31, 40}) {
                for (String others : new String[]{"", ", NULL, 'new1'"}) {
                    final StringSink keys = new StringSink();
                    for (int i = 40 - count; i < 40; i++) {
                        keys.put(i > 40 - count ? ", 's" : "'s").put(i).put('\'');
                    }
                    final String where = " FROM t WHERE s IN (" + keys + others + ")";
                    for (String sql : new String[]{"SELECT s, x, ts" + where, "SELECT s, x, ts" + where + " ORDER BY ts DESC", "SELECT count(*) c, sum(x) x" + where}) {
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            assertIndexUsage(false, sql, expected, factory);
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testIndexScanFindsKeysOfAnyNumber() throws Exception {
        // the set of the keys has a bit for each of them behind that of NULL, in words of 64
        assertMemoryLeak(() -> {
            for (int count : new int[]{1, 62, 63, 64, 65, 127, 128}) {
                execute("CREATE TABLE w AS (SELECT x, ('s' || x)::SYMBOL sym, x::TIMESTAMP ts FROM long_sequence(" + count + ")), INDEX(sym)"
                        + " TIMESTAMP(ts) PARTITION BY DAY");
                for (boolean hasNull : new boolean[]{false, true}) {
                    if (hasNull) {
                        execute("INSERT INTO w VALUES (0, NULL, 1_000_000)");
                    }
                    for (int excluded : new int[]{1, count, count + 1}) {
                        final StringSink expected = new StringSink();
                        expected.put("x\n");
                        for (int x = 1; x <= count; x++) {
                            if (x != excluded) {
                                expected.put(x).put('\n');
                            }
                        }
                        expected.put(hasNull ? "0\n" : "");
                        assertBatch("SELECT x FROM w WHERE sym != 's" + excluded + "'", expected.toString(), null);
                        if (excluded > count) {
                            // each key has one row, which is its latest
                            assertBatch("SELECT x FROM (SELECT * FROM w LATEST ON ts PARTITION BY sym)", expected.toString(), null);
                        }
                    }
                }
                execute("DROP TABLE w");
            }
        });
    }

    @Test
    public void testIndexScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            bindVariableService.clear();
            bindVariableService.setStr(0, "Z");
            for (String table : INDEX_TABLES) {
                final ObjList<String> queries = indexQueries(table);
                for (int i = 0, n = queries.size(); i < n; i++) {
                    assertBatchMatchesLegacy(queries.getQuick(i));
                }
            }
            for (String table : INDEX_TABLES) {
                assertBatchMatchesLegacy("SELECT ts, first(v), last(v) FROM " + table + " WHERE sym = 'AB' SAMPLE BY 1d");
                assertBatchMatchesLegacy("SELECT * FROM " + table + " WHERE sym IN (SELECT k::STRING FROM keys)");
                assertBatchMatchesLegacy("SELECT * FROM " + table + " WHERE sym IN (SELECT k::VARCHAR FROM keys)");
                assertBatchMatchesLegacy("SELECT * FROM " + table + " WHERE sym = 'AB' LIMIT 0");
                assertBatchMatchesLegacy("SELECT * FROM " + table + " WHERE sym = 'AB' ORDER BY ts DESC LIMIT 0");
                assertBatchMatchesLegacy("SELECT * FROM " + table + " WHERE sym IN ('Z1', 'Z2') AND ts IN '2024-01-04' ORDER BY sym, ts");
            }
            // the posting index lists its keys in symbol key order, NULL last; legacy groups the bitmap column in a map
            assertBatchMatchesLegacy("SELECT DISTINCT sym FROM pt");
            assertBatchMatchesLegacy("SELECT DISTINCT sym FROM pt WHERE ts >= '2024-01-04' AND ts < '2024-01-06T12'");
            assertBatchMatchesLegacy("SELECT DISTINCT sym FROM pc WHERE ts > '2024-01-03T21'");
            assertBatchMatchesLegacy("SELECT DISTINCT sym FROM pt WHERE ts >= (SELECT '2024-01-04'::TIMESTAMP FROM long_sequence(1))");
            assertBatchMatchesLegacyUnordered("SELECT DISTINCT sym FROM bt");
        });
    }

    @Test
    public void testIndexScanNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nk AS (SELECT NULL::SYMBOL k FROM long_sequence(1))");
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                execute("CREATE TABLE n (ts TIMESTAMP, sym SYMBOL " + index + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                assertBatch("SELECT v FROM n WHERE sym = 'A'", "v\n", null);
                assertBatch("SELECT DISTINCT sym FROM n", "sym\n", null);
                execute("INSERT INTO n VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2), ('2024-01-02', 'A', 3)");
                // the column holds no NULL, so excluding values reads no NULL key
                assertBatch("SELECT v FROM n WHERE sym != 'A'", "v\n2\n", null);
                assertBatch("SELECT v FROM n WHERE sym != 'Z'", "v\n1\n2\n3\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT LIKE 'A%'", "v\n2\n", null);
                assertBatch("SELECT v FROM n WHERE sym = NULL", "v\n", null);
                execute("INSERT INTO n VALUES ('2024-01-02T01', NULL, 4)");
                assertBatch("SELECT v FROM n WHERE sym != 'A'", "v\n2\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT IN ('A', 'B')", "v\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym NOT LIKE 'A%'", "v\n2\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym = NULL", "v\n4\n", null);
                assertBatch("SELECT v FROM n WHERE sym IN (SELECT k FROM nk)", "v\n4\n", null);
                assertBatchMatchesLegacy("SELECT v FROM n WHERE sym != 'A'");
                assertBatchMatchesLegacy("SELECT v FROM n WHERE sym = NULL");
                execute("DROP TABLE n");
            }
            execute("CREATE TABLE n (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO n VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2), ('2024-01-02', NULL, 3)");
            // the keys in symbol key order, NULL last
            assertBatch("SELECT DISTINCT sym FROM n", "sym\nA\nB\n\n", null);
        });
    }

    @Test
    public void testIndexScanParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createIndexTables(engine, context, 60_000);
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "Z");
            for (int pageFrameMaxRows : new int[]{1_000_000, 1_000}) {
                context.changePageFrameSizes(100, pageFrameMaxRows);
                for (String table : INDEX_TABLES) {
                    final ObjList<String> queries = indexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        assertParallelMatchesLegacy(compiler, context, queries.getQuick(i));
                    }
                }
                // the drivers hand on the keys they found, NULL apart from the symbols, in any order
                for (String keys : new String[]{"SELECT DISTINCT sym FROM pt", "SELECT DISTINCT sym FROM pc WHERE ts >= '2024-01-04' AND ts < '2024-01-06T12'"}) {
                    assertParallelSetRowsMatchLegacy(compiler, context, keys);
                    assertParallelMatchesLegacy(compiler, context, keys + " ORDER BY sym");
                    assertParallelMatchesLegacy(compiler, context, keys + " ORDER BY sym DESC LIMIT 5");
                }
            }
            context.restoreToDefaultPageFrameSizes();
        });
    }

    @Test
    public void testIndexScanReadsInTheOrderOfTheTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            bindVariableService.clear();
            bindVariableService.setStr(0, "AB");
            for (String table : INDEX_TABLES) {
                for (String keys : new String[]{"sym = 'AB'", "sym = $1", "sym = NULL", "sym IN ('AA', 'C', $1)", "sym IN ('AA', NULL)", "sym != 'Q'",
                        "sym NOT IN ('Q', NULL)", "sym IN (SELECT k FROM keys)", "sym LIKE 'A%'"}) {
                    final String rows = "SELECT ts, sym, v FROM " + table + " WHERE " + keys;
                    for (String tail : new String[]{" ORDER BY ts", " ORDER BY ts DESC", " ORDER BY ts DESC LIMIT 5, 20", " ORDER BY ts LIMIT -7",
                            " AND v % 3 = 0 ORDER BY ts DESC LIMIT 5"}) {
                        assertBatchDoesNotSort(rows + tail);
                    }
                    assertBatchDoesNotSort("SELECT * FROM (" + rows + " ORDER BY ts) m SPLICE JOIN bt s ON (m.sym = s.sym)");
                }
            }
        });
    }

    @Test
    public void testIndexScanReadsItsSnapshotWhileTheTableGrows() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            // the last partition in frames of 100 rows, whose index the first frame publishes
            sqlExecutionContext.changePageFrameSizes(100, 100);
            for (String table : new String[]{"bt", "pt"}) {
                // C has no row in the last partition yet
                final String sql = "SELECT * FROM " + table + " WHERE sym IN ('AA', 'C') AND ts IN '2024-01-09'";
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        // rows of both keys past the rows the cursor reads, C's in index blocks past the published index
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-09T20', 1_000_000) ts, "
                                + "rnd_symbol('AA', 'C') sym, x v, x::INT w FROM long_sequence(1_000)");
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        CursorPrinter.println(factory.getMetadata(), actual);
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals(expected, actual);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    expected.clear();
                    printSql(sql, expected);
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testIndexScanRejectsAStalePlanOfExcludedKeysInKeyOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 3);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES ('2024-01-01', 'A', 1), ('2024-01-01T01', 'B', 2)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory keyOrder = select("SELECT * FROM x WHERE sym != 'A' AND ts IN '2024-01-01' ORDER BY sym DESC, ts");
                    RecordCursorFactory tableOrder = select("SELECT * FROM x WHERE sym != 'A'")
            ) {
                assertFactory("ts\tsym\tv\n2024-01-01T01:00:00.000000Z\tB\t2\n", keyOrder);
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                execute("INSERT INTO x VALUES ('2024-01-01T02', 'C', 3), ('2024-01-01T03', 'D', 4)");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // past the limit legacy plans a sort, so the read in key order is out of date
                try (RecordCursor ignored = keyOrder.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "x");
                }
                assertFactory("""
                        ts\tsym\tv
                        2024-01-01T01:00:00.000000Z\tB\t2
                        2024-01-01T02:00:00.000000Z\tC\t3
                        2024-01-01T03:00:00.000000Z\tD\t4
                        """, tableOrder);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexScanReversedOpenTailManyPartitions() throws Exception {
        // Exercises IndexScan.findCountedFrame binary search in descending order (openTail) over 24 partitions
        // for both posting and bitmap indexes, ensuring zero duplicate match counts and exact LEGACY results.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tp_rev (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX TYPE POSTING INCLUDE (id, ts),
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO tp_rev
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 86_400_000L)::TIMESTAMP,
                        CASE WHEN x % 700 = 0 THEN 'hit1' WHEN x % 700 = 1 THEN 'hit2' ELSE 's' || (x % 97) END,
                        x::INT
                    FROM long_sequence(24_000)""");
            execute("""
                    CREATE TABLE tb_rev (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX,
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO tb_rev SELECT ts, sym, id FROM tp_rev");

            // 25 partitions (days 2024-01-01..2024-01-25) x 2 keys = 50 single-pass match counts when findCountedFrame
            // hits every cached partition (a miss in findCountedFrame would re-probe openFrame and double to 100).
            final String[][] queries = {
                    {"SELECT ts, id FROM tp_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC", "50"},
                    {"SELECT ts, id FROM tp_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC LIMIT 5", "6"},
                    {"SELECT ts, id FROM tp_rev WHERE sym IN ('hit1', 'hit2') LIMIT -5", "50"},
                    {"SELECT ts, id FROM tp_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC LIMIT -5", "50"},
                    {"SELECT ts, id FROM tb_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC", "50"},
                    {"SELECT ts, id FROM tb_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC LIMIT 5", "6"},
                    {"SELECT ts, id FROM tb_rev WHERE sym IN ('hit1', 'hit2') LIMIT -5", "50"},
                    {"SELECT ts, id FROM tb_rev WHERE sym IN ('hit1', 'hit2') ORDER BY ts DESC LIMIT -5", "50"}
            };
            for (String[] entry : queries) {
                final String sql = entry[0];
                final long maxProbes = Long.parseLong(entry[1]);
                assertBatchMatchesLegacy(sql);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final PlanAnalysis evidence;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                        evidence = metrics.metrics();
                    }
                    final long counts = evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS);
                    Assert.assertTrue(sql + " expected indexMatchCounts > 0 and <= " + maxProbes + ", got " + counts,
                            counts > 0 && counts <= maxProbes);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testIndexUsageFollowsTheLimitOfThisExecution() throws Exception {
        // the first partition has a common symbol in one row of a hundred, the others in nine rows of ten, so a read that
        // ends in the first one takes the index and any other the frames
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT CASE WHEN x <= 10_000 AND x % 100 = 0 OR x > 10_000 AND x % 10 > 0 THEN 'common' ELSE 'other' END::SYMBOL s, x,"
                    + " timestamp_sequence('2024-01-01', 8_640_000) ts FROM long_sequence(50_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            bindVariableService.setStr("s", "common");
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("n", 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String filter : new String[]{"s = :s", "s = :s AND x % 2 = 0"}) {
                    final String sql = "SELECT x, ts FROM t WHERE " + filter + " LIMIT ";
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql + ":lo, :n")) {
                        for (long[] bounds : new long[][]{{0, 5}, {0, 1_000_000}, {0, 2_048}, {0, 2_049}, {10_000, 10_005}, {5, 10}, {-5, 0}}) {
                            bindVariableService.setLong("lo", bounds[0]);
                            bindVariableService.setLong("n", bounds[1]);
                            final String constant = sql + bounds[0] + ", " + bounds[1];
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            final StringSink expected = new StringSink();
                            printSql(constant, expected);
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            final boolean isIndexed = bounds[0] >= 0 && bounds[1] <= 2_048;
                            assertIndexUsage(isIndexed, constant, expected, factory);
                            try (RecordCursorFactory other = select(constant)) {
                                assertIndexUsage(isIndexed, constant, expected, other);
                            }
                        }
                    }
                    // the open of the LIMIT waits for the bound, and the scan does not know it
                    final String waiting = sql + "CASE WHEN wait_wal_table('w') THEN 5 END";
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    printSql(sql + "5", expected);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(waiting)) {
                        assertIndexUsage(false, waiting, expected, factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexUsageReportsTheAccessChosenForThisExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (sym symbol index, ts timestamp) timestamp(ts) partition by day");
            execute("insert into t select case when x = 1 then 'rare' else 'common' end, x::timestamp from long_sequence(2048)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String value : new String[]{"rare", "common"}) {
                    try (RecordCursorFactory factory = select("select ts from t where sym = '" + value + "'");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(value, value.equals("rare"), cursor.isUsingIndex());
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(value, value.equals("rare") ? 1 : 2047, rows);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testInsertValueKernelsReadCurrentParameters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (v long, s string, u boolean)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong("n", -2);
            bindVariableService.setStr("s", null);
            bindVariableService.setUuid("u", 0, 0);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    InsertOperation insert = compiler.compile("insert into t values(abs(:n), concat(:n, upper(:s)), "
                            + ":u = '00000000-0000-0000-0000-000000000000'::uuid)", sqlExecutionContext).popInsertOperation()
            ) {
                try (RecordCursorFactory reused = compiler.compile("select x+99 z from long_sequence(2)", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals("z\n100\n101\n", print(reused));
                }
                try (var method = insert.createMethod(sqlExecutionContext)) {
                    method.execute(sqlExecutionContext);
                    bindVariableService.setLong("n", 9);
                    bindVariableService.setStr("s", "two");
                    bindVariableService.setUuid("u", 1, 2);
                    method.execute(sqlExecutionContext);
                    method.commit();
                }
                try (RecordCursorFactory rows = select("select * from t")) {
                    Assert.assertEquals("v\ts\tu\n2\t-2\ttrue\n9\t9TWO\tfalse\n", print(rows));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIntervalColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE x::INT END a, (x % 3)::INT k, timestamp_sequence('2024-01-01', 60_000_000) ts,
                            timestamp_sequence('2024-01-01', 60_000)::TIMESTAMP_NS tn
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final String intervals = "(SELECT CASE WHEN a IS NULL THEN NULL ELSE interval(ts, dateadd('m', k, ts)) END i, interval(tn, tn) n, a, k, ts FROM t)";
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : new String[]{
                        "SELECT * FROM " + intervals,
                        "SELECT i, a FROM " + intervals + " WHERE i <> interval(0, 1) AND k = 1",
                        "SELECT coalesce(i, interval(0, 1)) c FROM " + intervals,
                        "SELECT i FROM " + intervals + " LIMIT -3",
                        "SELECT i, a FROM " + intervals + " WHERE a = 1",
                        "SELECT i, a FROM " + intervals + " WHERE a < 0",
                        "SELECT i FROM " + intervals + " WHERE a < 3 UNION ALL SELECT interval(0, 1) FROM t WHERE a = 2",
                        "SELECT i FROM " + intervals + " WHERE a < 3 UNION ALL SELECT 'x' FROM t WHERE a = 2",
                        "SELECT i FROM " + intervals + " WHERE a < 30 UNION SELECT interval(0, k) FROM t WHERE a < 30",
                        "SELECT l.i, r.a FROM (SELECT interval(0, k) i FROM t WHERE a < 4) l JOIN (SELECT interval(0, k) i, a FROM t WHERE a < 9) r ON l.i = r.i",
                        "SELECT ts, interval(0, k) i, count() c FROM t WHERE a < 10 SAMPLE BY 1m FILL(PREV)",
                        "SELECT i, n, count() c FROM (SELECT interval(0, k) i, interval(0, k) n FROM t) ORDER BY c",
                        "SELECT i, count() FROM (SELECT interval(100_000, 200_000) i UNION ALL SELECT interval(100_000, 200_000) i UNION ALL SELECT NULL::INTERVAL i)"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
                assertBatchMatchesLegacyUnordered("SELECT i, count() c FROM (SELECT interval(timestamp_floor('h', ts), timestamp_floor('h', ts)) i FROM t WHERE a > 10)");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-02T23:00:00.000000Z', 3),
                    ('2024-01-03T00:00:00.000000Z', 4)
                    """);
            assertBatch(
                    "SELECT ts, a FROM t WHERE ts IN '2024-01-02'",
                    """
                            ts\ta
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-02T23:00:00.000000Z\t3
                            """,
                    "ts"
            );
            assertBatch("SELECT a FROM t WHERE ts > '2024-01-02T12:00:00' AND a % 2 = 0", "a\n4\n", null);
            assertBatch("SELECT a FROM t WHERE ts IN '2025'", "a\n", null);
            assertBatchMatchesLegacy("SELECT ts, a + 1 AS b FROM t WHERE ts BETWEEN '2024-01-01T12' AND '2024-01-03'", "ts");
        });
    }

    @Test
    public void testJitFilterBindsFoldedOperandColumnsInParallel() throws Exception {
        runParallel(4, AbstractBatchEngineTest::assertJitFilterBindsFoldedOperandColumns);
    }

    @Test
    public void testJitFilterBindsFoldedOperandColumnsSerially() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertJitFilterBindsFoldedOperandColumns(engine, compiler, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testKeyOrderedReadFiltersInDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 10 = 0 THEN NULL ELSE 'k' || (x % 10) END::SYMBOL s, "
                    + "timestamp_sequence(0, 3_000_000) ts FROM long_sequence(90_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            final String[] queries = {
                    // a read of one partition takes the order from the index
                    "SELECT id, s FROM t WHERE ts IN '1970-01-02' AND s != 'k1' AND id % 7 = 3 ORDER BY s",
                    "SELECT id, s FROM t WHERE ts IN '1970-01-02' AND s IN ('k2', 'k7', 'k5') AND id % 7 = 3 ORDER BY s DESC, ts DESC",
            };
            for (String query : queries) {
                final String expected = printRows(compiler, context, query, QueryEngine.LEGACY);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + query, plan);
                    TestUtils.assertContains(plan, "Index Scan");
                    TestUtils.assertContains(plan, "filter: id % 7 = 3");
                    assertRunsInDrivers(plan.toString(), 4, "Ordered Gather");
                    TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    // over a Parquet partition one driver fetches the rows of all keys, so the plan holds for native ones alone
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'", context);
                    final var error = Assert.assertThrows(TableReferenceOutOfDateException.class, () -> printFactoryRows(factory, context));
                    TestUtils.assertContains(error.getFlyweightMessage(), "table partition format has changed");
                    TestUtils.assertEquals(expected, printRows(compiler, context, query, QueryEngine.BATCH));
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO NATIVE LIST '1970-01-02'", context);
                }
            }
        });
    }

    /**
     * A sort over a LIMIT over a read in key order, whose rows one driver fetches where a partition is Parquet. Rows of
     * equal keys come in the order of the table in either format, and the drivers sort the rows of a large LIMIT.
     */
    @Test
    public void testKeyOrderedReadUnderALimitIsSortedAgain() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 10))::SYMBOL s, (x * 7_919) % 90_001 v, x % 37 w, 'text of ' || x n, "
                    + "timestamp_sequence(0, 3_000_000) ts FROM long_sequence(90_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            final String read = "SELECT id, s, v, w, n FROM t WHERE ts IN '1970-01-02' AND s IN ('k2', 'k7')";
            final String[] queries = {
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 100) ORDER BY v",
                    "SELECT * FROM (" + read + " AND id % 7 = 3 ORDER BY s, ts LIMIT 500) ORDER BY v DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY v LIMIT 10, 40",
                    "SELECT * FROM (" + read + " ORDER BY s DESC, ts DESC LIMIT 5_000) ORDER BY v LIMIT -10",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 100) ORDER BY s DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY s DESC",
                    "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000) ORDER BY w",
                    "SELECT * FROM (" + read + " AND id % 7 = 3 ORDER BY s DESC, ts LIMIT 5_000) ORDER BY w DESC, s",
                    "SELECT * FROM (" + read + " ORDER BY s DESC, ts DESC LIMIT 5_000) ORDER BY w DESC, s",
            };
            for (String format : new String[]{"NATIVE", "PARQUET"}) {
                if (format.equals("PARQUET")) {
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'", context);
                }
                for (String query : queries) {
                    TestUtils.assertContains(printRows(compiler, context, "EXPLAIN " + query, QueryEngine.BATCH), "Index Scan");
                    TestUtils.assertEquals(format + ": " + query, printRows(compiler, context, query, QueryEngine.LEGACY),
                            printRows(compiler, context, query, QueryEngine.BATCH));
                }
                assertPlanLine(compiler, context, "SELECT * FROM (" + read + " ORDER BY s, ts LIMIT 5_000_000) ORDER BY v", "Sort", 4);
            }
        });
    }

    @Test
    public void testMaterializeFixedColumnsOwnDenseAndMappedValues() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int[] types = {ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.UUID, ColumnType.LONG256};
            final int[] positions = {1, 2, 3, 4, 1, 1, 0, 3, 2};
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int c = 0; c < types.length; c++) {
                metadata.add(new TableColumnMetadata("c" + c, types[c]));
            }
            final BatchCopier copy = new BatchCopier(metadata);
            try (BatchView output = new BatchView(types.length)) {
                output.open(null);
                copy.clear(output);
                final long pages = Unsafe.malloc(5 * 32L * types.length, MemoryTag.NATIVE_DEFAULT);
                try (BatchView input = new BatchView(types.length)) {
                    input.open(null);
                    input.setRowCount(5);
                    for (int c = 0; c < types.length; c++) {
                        final int width = ColumnType.sizeOf(types[c]);
                        final long page = pages + c * 5 * 32L;
                        for (int i = 0; i < 5 * width; i++) {
                            Unsafe.putByte(page + i, (byte) (i + c));
                        }
                        input.getColumn(c).of(ColumnView.LAYOUT_FIXED, page, 5L * width, 0, 0, null);
                    }
                    copy.append(input, 1, 4, output);
                    final DirectIntList indexes = input.getIntList(0);
                    for (int i = 3; i < 7; i++) {
                        indexes.add(positions[i]);
                    }
                    for (int c = 0; c < types.length; c++) {
                        input.getColumn(c).mapIndexed(indexes, 4, 5);
                    }
                    copy.append(input, 0, 4, output);
                    for (int c = 0; c < types.length; c++) {
                        input.getColumn(c).mapIdentity(4, -1);
                    }
                    copy.append(input, 1, 3, output);
                } finally {
                    Unsafe.free(pages, 5 * 32L * types.length, MemoryTag.NATIVE_DEFAULT);
                }
                Assert.assertEquals(positions.length, output.getRowCount());
                for (int c = 0; c < types.length; c++) {
                    final int width = ColumnType.sizeOf(types[c]);
                    final ColumnView column = output.getColumn(c);
                    Assert.assertTrue(column.isIdentity());
                    for (int r = 0; r < positions.length; r++) {
                        for (int b = 0; b < width; b++) {
                            Assert.assertEquals((byte) (positions[r] * width + b + c), Unsafe.getByte(column.getDataAddress() + (long) r * width + b));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMaterializeSymbolDictionaryRollsBackOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            metadata.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
            final BatchCopier copier = new BatchCopier(metadata);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView source = new BatchView(2)) {
                final ColumnBuffer symbols = source.getBuffer(0, ColumnType.SYMBOL);
                final ColumnBuffer payloads = source.getBuffer(1, ColumnType.VARCHAR);
                for (String payload : new String[]{"small", "x".repeat(2 << 20)}) {
                    symbols.append(SymbolConstant.TRUE, null);
                    payloads.append(new VarcharConstant(payload), null);
                }
                symbols.publish(source.getColumn(0), SymbolConstant.TRUE);
                payloads.publish(source.getColumn(1), null);
                source.setRowCount(2);
                // Reserve two fixed-width keys so the charge below measures dictionary rollback.
                try (BatchView target = new BatchView(2, 2); BatchRecord record = new BatchRecord()) {
                    target.open(tracker);
                    copier.append(source, 0, 1, target);
                    final long capacity = tracker.getUsed();
                    for (int i = 0; i < 8; i++) {
                        symbols.publish(source.getColumn(0), SymbolConstant.fromValue("z".repeat(8192) + i));
                        Assert.assertTrue(Assert.assertThrows(CairoException.class, () -> copier.append(source, 1, 2, target)).isOutOfMemory());
                        Assert.assertEquals(1, target.getRowCount());
                        Assert.assertEquals(capacity, tracker.getUsed());
                        Assert.assertNull(target.getColumn(0).getSymbolTable().valueOf(1));
                    }
                    symbols.publish(source.getColumn(0), SymbolConstant.FALSE);
                    copier.append(source, 0, 1, target);
                    record.of(target);
                    record.setRow(0);
                    TestUtils.assertEquals("true", record.getSymA(0));
                    record.setRow(1);
                    Assert.assertEquals(1, record.getInt(0));
                    TestUtils.assertEquals("false", record.getSymA(0));
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testMembershipColumnSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE listed (c CHAR, s STRING, v VARCHAR, k SYMBOL INDEX, ip IPv4, id UUID, h LONG256)");
            execute("INSERT INTO listed VALUES ('x','猫','猫','10','255.255.255.255','00000000-0000-0000-0000-000000000001',0x01),"
                    + "('y','','','猫','127.0.0.1','00000000-0000-0000-0000-000000000002',0x02),(null,null,null,null,null,null,null)");
            final String sql = "SELECT c IN ('x','',null),s IN ('猫','x',null), v IN ('猫','x',null),k IN (10, '猫', null),"
                    + "ip IN ('255.255.255.255','10.0.0.1',null),id IN ('00000000-0000-0000-0000-000000000001',null),"
                    + "h IN ('0x01',null) FROM listed";
            assertBatchMatchesLegacy(sql);
            bindVariableService.setStr(0, "猫");
            final String boundSql = "SELECT s IN ($1,'y'), v IN ($1,'y'), k IN ($1,'y') FROM listed";
            try (RecordCursorFactory legacy = select(boundSql)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(boundSql)) {
                    for (String key : new String[]{"猫", "", null}) {
                        bindVariableService.setStr(0, key);
                        Assert.assertEquals(outcome(legacy), outcome(batch));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMixedColumnMappingsAndRepeatedRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (BatchView input = new BatchView(4); BatchView joined = new BatchView(4); BatchRecord record = new BatchRecord()) {
                final ColumnBuffer price = input.getBuffer(0, ColumnType.LONG);
                final ColumnBuffer payload = input.getBuffer(1, ColumnType.VARCHAR);
                final ColumnBuffer currency = input.getBuffer(3, ColumnType.VARCHAR);
                currency.append(new VarcharConstant("USD"), null);
                currency.publish(input.getColumn(3), null);
                input.getColumn(3).mapConstant();
                for (int i = 0; i < 10; i++) {
                    price.appendLong(100 + i);
                }
                final DirectIntList positions = input.getIntList(0);
                for (int i : new int[]{2, 7, 9}) {
                    positions.add(i);
                    payload.append(new VarcharConstant("row-" + i), null);
                }
                price.publish(input.getColumn(0), null);
                payload.publish(input.getColumn(1), null);
                input.getColumn(0).mapIndexed(positions, 3, 10);
                input.getColumn(2).copyFrom(input.getColumn(0));
                input.getColumn(2).ofAbsent();
                input.setRowCount(3);

                final BatchMapping duplicates = joined.getIntList(0);
                for (int row : new int[]{2, 0, 2, 1}) {
                    duplicates.add(row);
                }
                final LongList mappingKeys = new LongList();
                BatchView.select(input, duplicates, joined, mappingKeys);
                record.of(joined);
                Assert.assertEquals(4, joined.getRowCount());
                Assert.assertTrue(joined.getColumn(2).isIdentity());
                Assert.assertTrue(joined.getColumn(3).isConstant());
                Assert.assertEquals(input.getColumn(3).getAuxAddress(), joined.getColumn(3).getAuxAddress());
                final int[] expected = {9, 2, 9, 7};
                for (int row = 0; row < expected.length; row++) {
                    record.setRow(row);
                    Assert.assertEquals(100 + expected[row], record.getLong(0));
                    TestUtils.assertEquals("row-" + expected[row], record.getVarcharA(1).asAsciiCharSequence());
                    Assert.assertEquals(Numbers.LONG_NULL, record.getLong(2));
                    TestUtils.assertEquals("USD", record.getVarcharA(3));
                }
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> input.getColumn(1).mapIndexed(positions, 3, 3)).getFlyweightMessage(), "index=7, physicalRows=3");
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> input.getColumn(0).mapIndexed(positions, 4, 10)).getFlyweightMessage(), "rows=4, indexes=3");
                for (int invalid : new int[]{-1, 3}) {
                    duplicates.set(1, invalid);
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                                    () -> BatchView.select(input, duplicates, joined, mappingKeys)).getFlyweightMessage(),
                            "index=" + invalid + ", physicalRows=3");
                }
                duplicates.clear();
                BatchView.select(input, duplicates, joined, mappingKeys);
                Assert.assertEquals(0, joined.getRowCount());
                input.getColumn(0).mapIndexed(duplicates, 0, 10);
                Assert.assertTrue(input.getColumn(0).isIdentity());
            }
        });
    }

    @Test
    public void testNativeTablePagePinKeepsItsSnapshotFromTheNextExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pinned (x LONG)");
            execute("INSERT INTO pinned VALUES (1), (2), (3)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x FROM pinned")) {
                final long address;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(result.ensureRows());
                    address = result.contiguousAddress(0, 3);
                    pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData());
                }
                // the plan opens another snapshot while the pin reads the first, and the same one once nothing reads it
                final int pinnedReaders = isExplicitRead() ? 0 : 1;
                for (int rows = 4; rows <= 6; rows++) {
                    execute("INSERT INTO pinned VALUES (" + rows + ")");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int x = 1; x <= rows; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(x, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(rows == 6 ? 0 : pinnedReaders, engine.getBusyReaderCount());
                    if (rows == 5) {
                        Assert.assertEquals(3, Unsafe.getLong(address + 16));
                        pin = Misc.free(pin);
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                }
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNonPartitionedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, b STRING, c BINARY)");
            execute("INSERT INTO t VALUES (1, 'x', NULL), (2, NULL, NULL), (3, '', NULL)");
            assertBatch(
                    "SELECT a, b, b IS NULL AS n FROM t WHERE a <> 2 OR b IS NULL",
                    """
                            a\tb\tn
                            1\tx\tfalse
                            2\t\ttrue
                            3\t\tfalse
                            """,
                    null
            );
        });
    }

    @Test
    public void testNullSymbolsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x % 2 = 0 b, (x % 3)::STRING::SYMBOL y FROM long_sequence(7))");
            // SYMBOLs without a dictionary, and with one in some rows
            for (String symbol : new String[]{"NULL::SYMBOL", "CASE WHEN b THEN NULL::SYMBOL END", "CASE WHEN b THEN NULL::SYMBOL ELSE y END"}) {
                final String from = " FROM (SELECT x, b, y, " + symbol + " r FROM t)";
                for (String sql : new String[]{
                        "SELECT r, x" + from,
                        "SELECT r, x" + from + " ORDER BY r, x",
                        "SELECT x" + from + " WHERE r IS NULL",
                        "SELECT x" + from + " WHERE r = '1'",
                        "SELECT x" + from + " WHERE r = y",
                        "SELECT r || 'x' v, r::VARCHAR w" + from,
                        "SELECT r, count() c" + from,
                        "SELECT DISTINCT r" + from,
                        "SELECT first(r) f, last(r) l, count_distinct(r) c" + from,
                        "SELECT x, row_number() OVER (PARTITION BY r ORDER BY x) n, first_value(x) OVER (PARTITION BY r ORDER BY x) f" + from,
                        "SELECT r" + from + " UNION SELECT y FROM t",
                        "SELECT r" + from + " EXCEPT SELECT y FROM t",
                        "SELECT l.x, t.x z FROM (SELECT x, r" + from + ") l JOIN t ON l.r = t.y",
                        "SELECT l.x, z.x z FROM (SELECT x, r" + from + ") l LEFT JOIN (SELECT x, r" + from + ") z ON l.r = z.r"
                }) {
                    assertBatchMatchesLegacyUnordered(sql);
                }
            }
        });
    }

    @Test
    public void testNumericExtremaColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table extremes (b byte, h short, i int, l long, d double, f float, dt date, t timestamp, n timestamp_ns,"
                    + "a decimal(38,2), z decimal(76,5), small decimal(2,1))");
            execute("insert into extremes values (-1,8,3,9,-0.0,0.0,4,-2,3,-99.98m,-99.98001m,3.5m),"
                    + "(0,0,null,null,null,null,null,null,null,null,null,null),"
                    + "(1,2,3,4,2.2,-1.4,-2,4,-3,1234567890123456789012345678.25m,2.04001m,-9.9m)");
            for (String fn : new String[]{"greatest", "least"}) {
                for (String args : new String[]{"b,b", "h,b", "b,i,null", "l,i,null", "dt,t,l", "dt,n,t,i", "dt,l", "d,f,null",
                        "f,z,i", "z,a,i", "a,small,b", "small,small", "i,d", "null,null",
                        "n,small", "small,n", "n,a", "a,n", "z,n", "n,z", "small,t", "a,dt"}) {
                    assertBatchMatchesLegacy("select " + fn + "(" + args + ") from extremes");
                }
                for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                    final String dec = "small::decimal(" + precision + ",1)";
                    assertBatchMatchesLegacy("select " + fn + "(n," + dec + ")," + fn + "(" + dec + ",n) from extremes");
                }
                assertBatchMatchesLegacy("select case when l is null then " + fn + "(i,('bad'||i)::decimal(5,1)) else a end from extremes where l is not null");
                assertBatchFailsLikeLegacy("select " + fn + "(z::decimal(76,73),l*100000) from extremes", "inconvertible");
                assertBatchMatchesLegacy("select " + fn + "(rnd_double(),rnd_double(),rnd_double()) from long_sequence(8,42,7)");
            }
            bindVariableService.setLong(0, -5);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select greatest($1,l) x, least($1,l) y from extremes where i=3 limit 1")) {
                assertFactory("x\ty\n9\t-5\n", factory);
                bindVariableService.setLong(0, 14);
                assertFactory("x\ty\n14\t9\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNumericMembershipColumnLists() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE numbered (n LONG, d DOUBLE, i INT, t VARCHAR)");
            execute("INSERT INTO numbered VALUES (1,1.0,2,'1'),(null,null,null,'bad'),(3,3.5,3,null),(9007199254740993,4.0,0,'猫')");
            for (String items : new String[]{"1,2,3,4,null", "t,i,1,null", "i,1,2,3,t", "$1,3,4,null"}) {
                bindVariableService.setStr(0, "1");
                assertBatchMatchesLegacy("SELECT n IN (" + items + "), d IN (" + items + "), d NOT IN (" + items + ") FROM numbered");
            }
            bindVariableService.setStr(0, "bad");
            assertBatchFailsLikeLegacy("SELECT n IN ($1,3,4) FROM numbered", "invalid LONG value");
            assertBatchFailsLikeLegacy("SELECT d IN ($1,3,4) FROM numbered", "invalid DOUBLE value");
        });
    }

    @Test
    public void testOperandFixedCastReadsOperandAsItsOverloadDeclares() throws Exception {
        // a cast whose overload declares its operand as text casts a CHAR as text, and one that declares an INT reads
        // a narrower integer as an INT
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_cast AS (
                        SELECT (CASE x % 4 WHEN 0 THEN '7' WHEN 1 THEN 'a' WHEN 2 THEN NULL ELSE '0' END)::CHAR c, (x * 1_000)::SHORT h, x::BYTE b
                        FROM long_sequence(8)
                    )""");
            for (String sql : new String[]{
                    "SELECT c, c::IPv4 a, c::STRING s FROM operand_cast",
                    "SELECT h, h::IPv4 a, b::IPv4 v, (h::IPv4)::INT i FROM operand_cast",
                    "SELECT c, c::INT i, c::LONG l, c::DOUBLE d FROM operand_cast WHERE c IN ('7', '0')"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testOperandTextColumnReadersReadEveryLayout() throws Exception {
        // a text column reads alike in each layout a batch holds it in: native STRING, VARCHAR, BINARY and SYMBOL
        // columns, VARCHAR decoded from a Parquet partition, whose long values the slice layout holds out of line, and a
        // column added after a day was written, which that day holds as absent; and the rows of UNION ALL branches, which a
        // filter above the union reads
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_layout AS (
                        SELECT x, CASE WHEN x % 7 = 0 THEN NULL ELSE 's' || x END s, CASE WHEN x % 5 = 0 THEN NULL ELSE ('vé' || x || '-of-a-longer-value')::VARCHAR END vc,
                            CASE WHEN x % 6 = 0 THEN NULL ELSE 'k' || (x % 3) END::SYMBOL sym, rnd_bin(1, 4, 2) b, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE operand_text_layout CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE operand_text_layout ADD COLUMN s2 STRING, vc2 VARCHAR, sym2 SYMBOL, b2 BINARY");
            execute("""
                    INSERT INTO operand_text_layout (x, s, vc, sym, b, ts, s2, vc2, sym2, b2)
                    SELECT x, 'n' || x, ('ñ' || x)::VARCHAR, 'k' || (x % 3), rnd_bin(1, 4, 2), timestamp_sequence('2024-01-04', 60_000_000),
                        CASE WHEN x % 2 = 0 THEN NULL ELSE 'm' || x END, ('ü' || x)::VARCHAR, 'n' || (x % 2), rnd_bin(1, 4, 1)
                    FROM long_sequence(300)""");
            for (String sql : new String[]{
                    """
                    SELECT x, length(s) a, upper(s) b, s = 's7' c, s IS NULL d, length(vc) e, vc LIKE 'vé1%' f, vc = 'vé12' g, vc IS NULL h,
                        sym = 'k1' i, length(sym) j, sym IN ('k0', 'k2') k, length(b) l, b IS NULL m, s2 IS NULL n, length(s2) o, vc2 IS NULL p,
                        upper(vc2) q, sym2 = 'n1' r, length(b2) t, concat(s, vc, sym, s2, vc2, sym2) u, length_bytes(vc) v, length_bytes(vc2) w
                    FROM operand_text_layout""",
                    """
                    SELECT x, us, tv, b FROM (
                        SELECT x, upper(s) us, ltrim(vc) tv, b FROM operand_text_layout
                        UNION ALL SELECT x, s2, vc2, b2 FROM operand_text_layout
                    ) WHERE length(us) > 3 AND tv LIKE '%-of-%' AND length_bytes(tv) > 20 AND length(b) > 1 AND us <> 'S10'""",
                    "SELECT x, s2, vc2 FROM (SELECT x, s2, vc2 FROM operand_text_layout UNION ALL SELECT x, s, vc FROM operand_text_layout) WHERE s2 IS NULL OR vc2 = 'ü3'",
                    "SELECT x, k FROM (SELECT x, sym k FROM operand_text_layout UNION ALL SELECT x, sym2 FROM operand_text_layout) WHERE k = 'k1' OR length(k) > 2"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testOperandTextSymbolComparisonsMatchLegacy() throws Exception {
        // a SYMBOL column compares by key with a constant, a CHAR and a bind variable, by key with a column of its own
        // dictionary, and by text with a column of another dictionary or of another table, with and without JIT; a factory
        // run again after the dictionary grows translates its constant into the new dictionary
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_sym AS (
                        SELECT x, CASE WHEN x % 4 = 0 THEN NULL ELSE 'k' || (x % 5) END::SYMBOL a, ('k' || (x % 3))::SYMBOL b, 'k' || (x % 5) s,
                            CASE x % 3 WHEN 0 THEN 'k' WHEN 1 THEN NULL ELSE 'z' END::SYMBOL c
                        FROM long_sequence(40)
                    )""");
            execute("CREATE TABLE operand_text_sym2 AS (SELECT x, ('k' || (x % 4))::SYMBOL a FROM long_sequence(20))");
            final int jit = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String sql : new String[]{
                            "SELECT x, a = 'k1' e, 'k2' = a f, a <> 'k3' g, a = NULL h, a = 'zz' i, a = s j, a = b k, a = a l, c = 'k' m, c <> 'z' n, s = 'k' o, s = 'kk' p FROM operand_text_sym",
                            "SELECT x FROM operand_text_sym WHERE a = 'k1' OR c = 'z'",
                            "SELECT x FROM operand_text_sym WHERE a <> 'k2' AND b = 'k1'",
                            "SELECT t.x, t.a = u.a e, u.a = 'k3' f FROM operand_text_sym t JOIN operand_text_sym2 u ON t.x = u.x"
                    }) {
                        assertBatchMatchesLegacy(sql);
                    }
                    for (String sql : new String[]{"SELECT x FROM operand_text_sym WHERE a = $1", "SELECT x, a = $1 e, $1 <> a f FROM operand_text_sym"}) {
                        assertOperandFixedRebinds(sql,
                                bindings -> bindings.setStr(0, "k1"),
                                bindings -> bindings.setStr(0, "k4"),
                                bindings -> bindings.setStr(0, null));
                    }
                    final String added = "g" + mode;
                    final String sql = "SELECT x, a FROM operand_text_sym WHERE a = '" + added + "'";
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(sql)) {
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        TestUtils.assertEquals("x\ta\n", print(batch));
                        execute("INSERT INTO operand_text_sym (x, a) VALUES (100, '" + added + "'), (101, 'h'), (102, '" + added + "')");
                        TestUtils.assertEquals(sql, "x\ta\n100\t" + added + "\n102\t" + added + "\n", print(batch));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jit);
            }
        });
    }

    @Test
    public void testOperandWideArraySliceBoundsReadEverySource() throws Exception {
        // a slice bound that is not a constant reads its interval through the reader of its source: the kernel of its
        // call, a column, a bind variable or a function
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_slice AS (
                        SELECT x, x::INT i, ((x % 3) + 1)::SHORT h, ((x % 4) + 1)::BYTE b, ((x % 3) + 1)::STRING::CHAR c, ((x % 3) + 1)::SYMBOL s,
                            ((x % 3) + 1)::VARCHAR v, ((x % 3) + 1)::STRING t, ARRAY[1.0, 2.0, 3.0, 4.0] a, ARRAY[[1.0, 2.0], [3.0, 4.0]] m
                        FROM long_sequence(6)
                    )""");
            for (String sql : new String[]{
                    "SELECT x, a[1:i] r FROM operand_slice",
                    "SELECT x, a[h:] r FROM operand_slice",
                    "SELECT x, a[b:i + 1] r FROM operand_slice",
                    "SELECT x, a[1:c] r, a[1:s] q, a[1:v] p, a[1:t] o FROM operand_slice",
                    "SELECT x, a[(i % 2) + 1:i::SHORT] r FROM operand_slice",
                    "SELECT x, a[1:NULL] r, a[2:3] q FROM operand_slice",
                    "SELECT x, m[1:i, 2] r, m[h:, 1:2] q FROM operand_slice",
                    "SELECT x, a[1:i][1] r FROM operand_slice"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertOperandFixedRebinds("SELECT x, a[$1:i] r FROM operand_slice",
                    bindings -> bindings.setInt(0, 2),
                    bindings -> bindings.setInt(0, Numbers.INT_NULL));
        });
    }

    @Test
    public void testOperandWideComparisonBuildsNoReaderItDoesNotRead() throws Exception {
        // a comparison of wide values reads each operand through the reader of its source, a cast bind variable's
        // included, and builds no other: the function of an operand whose kernel is that function is built as often as
        // legacy builds it
        assertMemoryLeak(() -> {
            registerOperandWideCounter("operand_wide_uuid(L)", ColumnType.UUID);
            registerOperandWideCounter("operand_wide_long256(L)", ColumnType.LONG256);
            execute("CREATE TABLE operand_wide_eq AS (SELECT x FROM long_sequence(6))");
            for (String sql : new String[]{
                    "SELECT x, operand_wide_uuid(x) = $1::UUID e FROM operand_wide_eq",
                    "SELECT x, operand_wide_long256(x) = $2::LONG256 e, $2::LONG256 < operand_wide_long256(x) l FROM operand_wide_eq"
            }) {
                bindVariableService.clear();
                bindVariableService.setUuid(0, 3, -3);
                bindVariableService.setLong256(1, 4, 8, 12, -4);
                OPERAND_WIDE_CONSTRUCTIONS.set(0);
                final String expected = printed(sql);
                final int legacy = OPERAND_WIDE_CONSTRUCTIONS.getAndSet(0);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, printed(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(sql, legacy, OPERAND_WIDE_CONSTRUCTIONS.get());
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testOrdinaryBooleanColumnFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table flags (ts timestamp, id int, sym symbol index) timestamp(ts) partition by day bypass wal");
            execute("insert into flags values ('2024-01-01', 0, 'a')");
            execute("alter table flags add column keep boolean");
            execute("insert into flags select ('2024-01-02'::timestamp + x)::timestamp, x::int, "
                    + "case when x % 2 = 0 then 'a' else 'b' end, x % 3 = 0 from long_sequence(12)");
            final QueryEngine savedEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory scan = select("select id from flags where keep");
                 RecordCursorFactory indexed = select("select id from flags where sym = 'a' and keep order by ts desc")) {
                assertFactory("id\n3\n6\n9\n12\n", scan);
                assertFactory("id\n12\n6\n", indexed);
            } finally {
                sqlExecutionContext.setQueryEngine(savedEngine);
            }
        });
    }

    @Test
    public void testOrdinaryFilterIndexedAndBackwardMappings() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (ts timestamp, sym symbol index, i int) timestamp(ts) partition by day bypass wal");
            execute("insert into jf select x::timestamp, case when x % 2 = 0 then 'ok' else 'no' end, x::int from long_sequence(7)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory indexed = select("select i from jf where sym = 'ok' and i > 2")) {
                    assertFactory("i\n4\n6\n", indexed);
                }
                try (RecordCursorFactory backward = select("select i from jf where i > 2 order by ts desc limit 3")) {
                    assertFactory("i\n7\n6\n5\n", backward);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrdinaryFilterSymbolDictionaryRebind() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (i int, sym symbol)");
            execute("insert into jf values (1, 'ax'), (2, 'bx'), (3, null)");
            bindVariableService.setStr(0, "bx");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select i from jf where sym = $1 or sym = 'new'")) {
                assertFactory("i\n2\n", factory);
                execute("insert into jf values (4, 'new')");
                bindVariableService.setStr(0, "ax");
                assertFactory("i\n1\n4\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsAfterPrepassMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, x::INT j, (x % 5)::VARCHAR v, ('s' || (x % 3))::SYMBOL s, CAST(x / 4.0 AS FLOAT) f,
                            timestamp_sequence('2024-01-01', 7_200_000_000) ts
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE LONG");
            assertParquetPartitions("t", 1);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            // the file stores INT, which reads as VARCHAR otherwise than LONG does: the partition becomes native first
            execute("ALTER TABLE t ALTER COLUMN i TYPE VARCHAR");
            assertParquetPartitions("t", 0);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN j TYPE SYMBOL");
            assertParquetPartitions("t", 0);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN v TYPE SYMBOL");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN f TYPE DECIMAL(10,2)");
            assertParquetPartitions("t", 0);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            // the file stores the SYMBOL columns as SYMBOL, so these stay lazy
            execute("ALTER TABLE t ALTER COLUMN j TYPE INT");
            execute("ALTER TABLE t ALTER COLUMN v TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN s TYPE VARCHAR");
            assertParquetPartitions("t", 1);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            assertBatchMatchesLegacy("SELECT j, v, s, count() c FROM t GROUP BY j, v, s ORDER BY j, v, s", null);
        });
    }

    @Test
    public void testParquetConvertedColumnsCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, (x % 100)::VARCHAR v, timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE INT");
            final String sql = "SELECT i, v, ts FROM t WHERE v % 2 = 0";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                assertFactory(expected, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsIndexReadsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('A', 'B', 'C', NULL) sym, x::INT a, (x % 7)::VARCHAR v, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(500)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE keys (k SYMBOL)");
            execute("INSERT INTO keys VALUES ('A'), ('C')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            execute("ALTER TABLE t ALTER COLUMN a TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE LONG");
            for (String sql : new String[]{
                    "SELECT * FROM t WHERE sym = 'A'",
                    "SELECT * FROM t WHERE sym IN ('A', 'C')",
                    "SELECT * FROM t WHERE sym IN (SELECT k FROM keys)",
                    "SELECT * FROM t WHERE sym != 'B' AND v > 2",
                    "SELECT * FROM t WHERE sym IN ('A', 'C') ORDER BY ts DESC",
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsMatchLegacyAndNative() throws Exception {
        // a day of Parquet holds several frames, each converted on its own
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5);
        assertMemoryLeak(() -> {
            final String columns = createConvertedTable();
            assertParquetPartitions("t", 1);
            assertBatchMatchesLegacy("SELECT * FROM t", "ts");
            assertBatchMatchesLegacy("SELECT * FROM t ORDER BY ts DESC");
            assertParquetRowsMatchNative(columns);
            assertBatchMatchesLegacy("SELECT * FROM t LIMIT 3", "ts");
            assertBatchMatchesLegacy("SELECT * FROM t LIMIT -3", "ts");
            assertBatchMatchesLegacy("SELECT * FROM t LIMIT 4, 9", "ts");
            // a pushdown condition on a converted column must not prune by the statistics of the stored type
            assertBatch("SELECT ts, varchar_int FROM t WHERE varchar_int >= 12", """
                    ts	varchar_int
                    2024-01-01T06:00:00.000000Z	12
                    2024-01-01T12:00:00.000000Z	1000
                    2024-01-02T06:00:00.000000Z	12
                    2024-01-02T12:00:00.000000Z	1000
                    """, "ts");
            assertBatchMatchesLegacy("SELECT ts, varchar_int, int_string FROM t WHERE varchar_int > 10 OR int_string = '0'", "ts");
            assertBatchMatchesLegacy("SELECT ts, symbol_int, varchar_double FROM t WHERE symbol_int IS NULL AND varchar_double IS NOT NULL", "ts");
            assertBatchMatchesLegacy("SELECT varchar_int, count() c, sum(string_long) s, min(double_varchar) m FROM t GROUP BY varchar_int ORDER BY varchar_int", null);
        });
    }

    @Test
    public void testParquetConvertedColumnsNullsAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, i INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00', NULL, NULL, NULL),
                        ('2024-01-01T01', '', 0, '12'),
                        ('2024-01-01T02', 'abc', -1, 'x')""");
            execute("ALTER TABLE t ADD COLUMN b BYTE");
            execute("ALTER TABLE t ADD COLUMN f BOOLEAN");
            execute("ALTER TABLE t ADD COLUMN sh SHORT");
            execute("ALTER TABLE t ADD COLUMN c CHAR");
            execute("ALTER TABLE t ADD COLUMN w BYTE");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T03', '1_000', 2_147_483_647, NULL, 0, false, 0, 'a', 0),
                        ('2024-01-01T04', '-2147483648', -2_147_483_647, '-5', -128, true, -32_768, 'é', -128),
                        ('2024-01-02T00', '5', 5, '5', 5, true, 5, 'z', 5)""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ADD COLUMN late SHORT");
            // BYTE, BOOLEAN, SHORT and CHAR have no NULL: a row that leaves them out stores 0
            execute("INSERT INTO t (ts, late) VALUES ('2024-01-02T01', 7)");
            for (String change : new String[]{"v TYPE INT", "i TYPE STRING", "s TYPE INT", "b TYPE VARCHAR", "f TYPE STRING",
                    "sh TYPE VARCHAR", "c TYPE STRING", "w TYPE INT", "late TYPE VARCHAR"}) {
                execute("ALTER TABLE t ALTER COLUMN " + change);
            }
            assertParquetPartitions("t", 1);
            assertBatch(
                    "SELECT ts, v, i, s, b, f, sh, c, w, late FROM t",
                    """
                            ts\tv\ti\ts\tb\tf\tsh\tc\tw\tlate
                            2024-01-01T00:00:00.000000Z\tnull\t\tnull\t\t\t\t\tnull\t
                            2024-01-01T01:00:00.000000Z\tnull\t0\t12\t\t\t\t\tnull\t
                            2024-01-01T02:00:00.000000Z\tnull\t-1\tnull\t\t\t\t\tnull\t
                            2024-01-01T03:00:00.000000Z\t1000\t2147483647\tnull\t0\tfalse\t0\ta\t0\t
                            2024-01-01T04:00:00.000000Z\tnull\t-2147483647\t-5\t-128\ttrue\t-32768\té\t-128\t
                            2024-01-02T00:00:00.000000Z\t5\t5\t5\t5\ttrue\t5\tz\t5\t
                            2024-01-02T01:00:00.000000Z\tnull\t\tnull\t0\tfalse\t0\t\t0\t7
                            """,
                    "ts"
            );
            assertBatch("SELECT i, b, f, sh FROM t WHERE i IN ('-1', '2147483647') ORDER BY ts DESC",
                    "i\tb\tf\tsh\n2147483647\t0\tfalse\t0\n-1\t\t\t\n", null);
            assertBatch("SELECT v, i, b, f, sh, c FROM t LIMIT 2,4",
                    "v\ti\tb\tf\tsh\tc\nnull\t-1\t\t\t\t\n1000\t2147483647\t0\tfalse\t0\ta\n", null);
            assertBatchMatchesLegacy("SELECT * FROM t ORDER BY ts DESC LIMIT 3,6");
            assertBatchMatchesLegacy("SELECT * FROM t ORDER BY ts DESC");
        });
    }

    @Test
    public void testParquetConvertedColumnsParallelMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 5_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_int(-1_000, 1_000, 5) i, rnd_varchar('1', '-7', '1_000', 'x', NULL) v, rnd_double(5) d,
                            rnd_symbol('1.5', '2', 'x', NULL) s, rnd_short() sh, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T20'", context);
            for (String change : new String[]{"i TYPE VARCHAR", "v TYPE INT", "d TYPE STRING", "s TYPE DOUBLE", "sh TYPE STRING"}) {
                engine.execute("ALTER TABLE t ALTER COLUMN " + change, context);
            }
            for (String sql : new String[]{
                    "SELECT * FROM t",
                    "SELECT ts, i, v, s FROM t WHERE v > 0 OR i = '7'",
                    "SELECT v, count() c, sum(s) s, min(i) i FROM t GROUP BY v ORDER BY v",
                    "SELECT ts, d, sh FROM t ORDER BY ts DESC",
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsReusedFactoryMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT i, (x * 10)::VARCHAR v, timestamp_sequence('2024-01-01', 7_200_000_000) ts FROM long_sequence(36)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE STRING");
            execute("ALTER TABLE t ALTER COLUMN v TYPE INT");
            final String sql = "SELECT i, v FROM t WHERE ts IN $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                // each execution reads its first frame at the same frame index
                for (String day : new String[]{"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-01"}) {
                    bindVariableService.setStr(0, day);
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetFilterDecodesSelectedPayload() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicLong predicateBytes = new AtomicLong();
            final AtomicLong payloadBytes = new AtomicLong();
            final AtomicInteger rowGroupSize = new AtomicInteger(40_960);
            final CairoConfiguration tracking = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return rowGroupSize.get();
                }

                @Override
                public ParquetPartitionDecoder newParquetPartitionDecoder() {
                    return new ParquetPartitionDecoder() {
                        @Override
                        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int group, int lo, int hi) {
                            final int count = super.decodeRowGroup(buffers, columns, group, lo, hi);
                            predicateBytes.addAndGet(buffers.sumChunkBytes(0, (int) (columns.size() / 2)));
                            return count;
                        }

                        @Override
                        public void decodeRowGroupWithRowFilter(RowGroupBuffers buffers, int offset, DirectIntList columns,
                                                                int group, int lo, int hi, long rows, long count) {
                            super.decodeRowGroupWithRowFilter(buffers, offset, columns, group, lo, hi, rows, count);
                            payloadBytes.addAndGet(buffers.sumChunkBytes(offset, (int) (columns.size() / 2)));
                        }
                    };
                }
            };
            try (CairoEngine localEngine = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)) {
                localEngine.execute("create table t (ts timestamp, id int parquet(plain), v double) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into t select timestamp_sequence(0,1), (2*x-1)::int, x * 1.25 from long_sequence(40_960)", ctx);
                localEngine.execute("insert into t values ('1970-01-02', -3, 0)", ctx);
                localEngine.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                record Filter(String predicate, long expectedPredicateBytes, long expectedPayloadBytes, int... ids) {
                }
                final int[] all = new int[40_960];
                for (int i = 0; i < all.length; i++) {
                    all[i] = 2 * i + 1;
                }
                // Parquet page-index pruning decodes only the 256-row (1024-byte) INT data pages whose min/max match.
                // For id > 0 (100% selective), adaptive late-materialization switches to eager full-row decode after
                // sampling the first 8,192 rows (8,192 * 4 + 32,768 * 20 predicate/full bytes, 8,192 * 16 payload bytes).
                for (Filter filter : new Filter[]{
                        new Filter("id = 777", 256L * Integer.BYTES, 16L, 777),
                        new Filter("id = 778", 256L * Integer.BYTES, 0L),
                        new Filter("id = 777 or id = 6001", 512L * Integer.BYTES, 32L, 777, 6001),
                        new Filter("id = 777 or id = 6001 order by ts desc", 512L * Integer.BYTES, 32L, 6001, 777),
                        new Filter("id > 0", 8_192L * Integer.BYTES + 32_768L * 20L, 8_192L * 16L, all)
                }) {
                    final String sql = "select ts, id, v from t where " + filter.predicate();
                    predicateBytes.set(0);
                    payloadBytes.set(0);
                    try (RecordCursorFactory factory = localEngine.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int id : filter.ids()) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(1));
                            Assert.assertEquals((id - 1) / 2, cursor.getRecord().getTimestamp(0));
                            Assert.assertEquals((id + 1) / 2 * 1.25, cursor.getRecord().getDouble(2), 0);
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                    Assert.assertEquals(sql, filter.expectedPredicateBytes(), predicateBytes.get());
                    Assert.assertEquals(sql, filter.expectedPayloadBytes(), payloadBytes.get());
                }
                predicateBytes.set(0);
                payloadBytes.set(0);
                try (RecordCursorFactory factory = localEngine.select("select count() from t where id = 777", ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(256L * Integer.BYTES, predicateBytes.get());
                Assert.assertEquals(0, payloadBytes.get());
                rowGroupSize.set(4096);
                localEngine.execute("create table d as (select timestamp_sequence(0,1) ts, x::int id, x::double v "
                        + "from long_sequence(12288)) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into d values ('1970-01-02', -1, 0)", ctx);
                localEngine.execute("alter table d convert partition to parquet list '1970-01-01'", ctx);
                predicateBytes.set(0);
                payloadBytes.set(0);
                try (RecordCursorFactory factory = localEngine.select("select ts, id, v from d where id % 2 = 0", ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    for (int id = 2; id <= 12288; id += 2) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(id - 1, cursor.getRecord().getTimestamp(0));
                        Assert.assertEquals(id, cursor.getRecord().getInt(1));
                        Assert.assertEquals(id, cursor.getRecord().getDouble(2), 0);
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
                // the filter keeps half of the first row group, so the other two decode the three columns at once
                Assert.assertEquals(4096L * (4 + 20 + 20), predicateBytes.get());
                Assert.assertEquals(2048L * 16, payloadBytes.get());
            }
        });
    }

    @Test
    public void testParquetFilterPrefixAndRewind() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4096);
        assertMemoryLeak(() -> {
            execute("create table t as (select x, x*10 y, timestamp_sequence(0,1) ts from long_sequence(4096)) timestamp(ts) partition by day");
            execute("insert into t values (-1,-10,'1970-01-02')");
            execute("alter table t convert partition to parquet list '1970-01-01'");
            assertBatch("select x,y from t where x % 2 = 0 limit -3000,-2046", "x\ty\n2\t20\n4\t40\n", null);
            assertBatch("select x,y from t where ts >= 2044::timestamp and ts < 2099::timestamp and x % 4 = 0 order by ts desc limit 2",
                    "x\ty\n2096\t20960\n2092\t20920\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "select x,y from t where (case when x = 2051 then 1000 when x in (1,2) then 1 else 0 end)::decimal(3,0) > 0";
                assertRowsBeforeError(sql, "1\t10\n2\t20\n", "inconvertible value: 1000 [INT -> DECIMAL(3,0)]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetPartitionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            assertBatchMatchesLegacy("SELECT * FROM all_types", "ts");
            assertBatchMatchesLegacy("SELECT a_varchar, a_string, a_binary, a_array, a_symbol, a_long256 FROM all_types WHERE a_int > 0", null);
        });
    }

    @Test
    public void testParquetSortDecodesOnlyWinningPayload() throws Exception {
        assertMemoryLeak(() -> {
            final ParquetReadCounts tracking = new ParquetReadCounts(temp.newFolder().getAbsolutePath());
            try (CairoEngine db = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("create table t as (select x::int id, (x % 4096)::int k, lpad(x::varchar, 128, '0')::varchar payload, "
                        + "timestamp_sequence(0, 1) ts from long_sequence(8192)) timestamp(ts) partition by day bypass wal", ctx);
                db.execute("insert into t values(9000,9000,'active','1970-01-02')", ctx);
                db.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                for (String filter : new String[]{"", " where id > 0"}) {
                    tracking.clearCounts();
                    final String sql = "select id, payload from t" + filter + " order by k, id limit 4";
                    try (RecordCursorFactory plan = db.select(sql, ctx); RecordCursor cursor = plan.getCursor(ctx)) {
                        for (int id : new int[]{4096, 8192, 1, 4097}) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(0));
                            Assert.assertEquals(id, Integer.parseInt(cursor.getRecord().getVarcharA(1).toString()));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(sql, 8192L * 2 * Integer.BYTES, tracking.fullBytes.get());
                    Assert.assertEquals(sql, 4, tracking.selectedRows.get());
                    Assert.assertEquals(sql, 2, tracking.selectedFrames.get());
                }
            }
        });
    }

    @Test
    public void testParquetSymbolIndexDecodesOnlyMatchedRows() throws Exception {
        assertMemoryLeak(() -> {
            final ParquetReadCounts tracking = new ParquetReadCounts(temp.newFolder().getAbsolutePath());
            try (CairoEngine db = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("create table t (ts timestamp, k symbol index, v int, s varchar) timestamp(ts) partition by day bypass wal", ctx);
                db.execute("insert into t select timestamp_sequence(0,1), case when x in (5,997,2133) then 'B' else 'A' end,"
                        + "x::int,lpad(x::varchar,128,'0') from long_sequence(8192)", ctx);
                db.execute("insert into t values('1970-01-02','A',9000,'active')", ctx);
                db.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                for (boolean descending : new boolean[]{false, true}) {
                    final String sql = "select v,s from t where k='B' order by ts " + (descending ? "desc" : "asc");
                    for (QueryEngine selected : QueryEngine.values()) {
                        ctx.setQueryEngine(selected);
                        tracking.clearCounts();
                        try (RecordCursorFactory factory = db.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                            for (int id : descending ? new int[]{2133, 997, 5} : new int[]{5, 997, 2133}) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(id, cursor.getRecord().getInt(0));
                                Assert.assertEquals(id, Integer.parseInt(cursor.getRecord().getVarcharA(1).toString()));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        if (selected == QueryEngine.BATCH) {
                            Assert.assertEquals(sql, 3, tracking.selectedRows.get());
                            Assert.assertEquals(sql, 1, tracking.selectedFrames.get());
                            Assert.assertEquals(sql, 0, tracking.fullBytes.get());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPostingScanReleasesFrozenReaderAfterEarlyClose() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 12))::SYMBOL s, x::TIMESTAMP ts FROM long_sequence(100_000)), "
                    + "INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            context.changePageFrameSizes(1_000, 1_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT id FROM t WHERE s = 'k3'", context).getRecordCursorFactory()) {
                final AtomicReference<TableReader> borrowed = new AtomicReference<>();
                final ResourcePoolSupervisor<TableReader> previous = context.getReaderPoolSupervisor();
                context.setReaderPoolSupervisor(new ResourcePoolSupervisor<>() {
                    @Override
                    public void onResourceBorrowed(TableReader reader) {
                        borrowed.set(reader);
                    }

                    @Override
                    public void onResourceReturned(TableReader reader) {
                    }
                });
                final IndexReader posting;
                try (RecordCursor cursor = factory.getBaseFactory().getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3, cursor.getRecord().getLong(0));
                    posting = borrowed.get().getIndexReader(0, 1, IndexReader.DIR_FORWARD);
                    Assert.assertTrue(posting.isFrozen());
                    try (TableWriter writer = engine.getWriter(borrowed.get().getTableToken(), "test")) {
                        final TableWriter.Row row = writer.newRow(100_011);
                        row.putLong(0, 100_011);
                        row.putSym(1, "k3");
                        row.append();
                        writer.commit();
                    }
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(15, cursor.getRecord().getLong(0));
                } finally {
                    context.setReaderPoolSupervisor(previous);
                }
                Assert.assertFalse(posting.isFrozen());
                try (RecordCursor cursor = factory.getCursor(context)) {
                    long expected = 3;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                        expected += 12;
                    }
                    Assert.assertEquals(100_023, expected);
                }
                assertParallelMatchesLegacy(compiler, context, "SELECT id FROM t WHERE s = 'k3' AND id % 5 <> 0 ORDER BY ts DESC LIMIT -3_000,-17");
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPostingSelectionSurvivesProducerReadAhead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-read-ahead", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO p SELECT timestamp_sequence(0, 1), CASE x % 50 WHEN 1 THEN 'A' WHEN 2 THEN 'B' ELSE 'Z' END, x"
                    + " FROM long_sequence(800_000)", context);
            context.changePageFrameSizes(800_000, 800_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, "SELECT v FROM p WHERE k IN ('A','B')", context);
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                awaitDriversParked(pool);
                final Record record = cursor.getRecord();
                for (int i = 0; i < 32_000; i++) {
                    Assert.assertEquals(50L * (i / 2) + 1 + i % 2, record.getLong(0));
                    Assert.assertEquals(i < 31_999, cursor.hasNext());
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPostingTimestampLimitCompletesEqualTimestampRuns() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, id LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT (x / 100_000 * 86_400_000_000L)::timestamp,"
                    + " CASE x % 100 WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'Z' END, x FROM long_sequence(399_999)", context);
            context.changePageFrameSizes(40_000, 40_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // The rows of a day have one time, so nothing defines their order: legacy returns those of a frame first to
                // last, and the batch engine reads the index backward. From the last day back the keys have 2_000 rows a day
                // and 1_999 on the first, so each LIMIT starts or ends within the rows of one time.
                final long[] endOfDay = {7_999, 6_000, 4_000, 2_000};
                final long[][] rows = {{0, 1}, {43, 67}, {0, 2_001}, {7_982, 7_999}};
                final String[] limits = {"1", "43, 67", "2_001", "-17"};
                context.setQueryEngine(QueryEngine.BATCH);
                for (int i = 0; i < 2 * limits.length; i++) {
                    final boolean hasTime = i >= limits.length;
                    final int limit = i % limits.length;
                    final String sql = "SELECT id" + (hasTime ? ", ts" : "") + " FROM t WHERE k IN ('A', 'B') ORDER BY ts DESC LIMIT " + limits[limit];
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                    TestUtils.assertContains(plan, "order: ts desc");
                    TestUtils.assertNotContains(plan, "Sort");
                    TestUtils.assertNotContains(plan, "Top K");
                    try (RecordCursorFactory factory = select(compiler, sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final Record record = cursor.getRecord();
                        final LongHashSet ids = new LongHashSet();
                        for (long row = rows[limit][0]; row < rows[limit][1]; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long id = record.getLong(0);
                            final long day = id / 100_000;
                            Assert.assertTrue(sql + " returns " + id, id > 0 && id < 400_000 && id % 100 < 2 && ids.add(id));
                            if (hasTime) {
                                Assert.assertEquals(day * 86_400_000_000L, record.getTimestamp(1));
                            }
                            Assert.assertTrue(sql + " returns day " + day + " at " + row, row < endOfDay[(int) day] && (day == 3 || row >= endOfDay[(int) day + 1]));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPrimitiveMathColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x, (x % 255 - 127)::byte b, " +
                    "(x % 65536 - 32768)::short s, nullif((x % 9 - 4)::int,3) i, nullif(x % 7 - 3,2) l, " +
                    "((x % 21 - 10) / 4.0)::float4 f, nullif((x % 21 - 10) / 4.0, 1.0) d " +
                    "from long_sequence(4103))");
            final String projections = "select x,abs(i),abs(l),abs(s),abs(b),abs(d),-b,-s,sign(b),sign(s),sign(i),sign(l),sign(f),sign(d),"
                    + "i%i,l%l,f%f,d%d,~i,~l,i&i,l&l,i|i,l|l,i^i,l^l,ceil(d),ceil(f),ceiling(d),ceiling(f),floor(d),floor(f),"
                    + "acos(d),asin(d),atan(d),atan2(d,f),sin(d),cos(d),tan(d),cot(d),degrees(d),radians(d),exp(d),"
                    + "ln(d),log(d),power(d,2.0),sqrt(d),round(d),round(d,i),round(d,0),round(d,-1),round_down(d,i),"
                    + "round_half_even(d,i),round_up(d,i),round_up(d,19) from t";
            assertBatchMatchesLegacy(projections);
            assertBatchMatchesLegacy(projections + " where x%3 <> 0 order by x desc");
            assertBatch("select abs(s) a from t where x=1", "a\n32767\n", null);
        });
    }

    @Test
    public void testPrimitiveRandomColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final String all = "select x,rnd_boolean(),rnd_byte(),rnd_byte(-12,78),rnd_char(),rnd_short(),rnd_short(-100,10),"
                    + "rnd_int(),rnd_int(-10000,32767,2),rnd_long(),rnd_long(-100000,230040,0),rnd_float(),rnd_float(3),"
                    + "rnd_double(),rnd_double(1),rnd_date(),rnd_date('1969-12-31'::date,'1970-02-12'::date,3),"
                    + "rnd_timestamp('1969-12-31'::timestamp_ns,'1970-02-12'::timestamp,2),"
                    + "rnd_timestamp_ns('1969-12-31'::timestamp,'1970-02-12'::timestamp_ns,1),"
                    + "rnd_ipv4(),rnd_ipv4('10.0.0.0/20',1) from rng";
            assertSameRandomResult(all);
            assertSameRandomResult(all + " where x%3=1 limit 19");
            assertSameRandomResult("select case when rnd_boolean() then rnd_int(7,21,1) else rnd_short() end,"
                    + " rnd_int(),rnd_long() from rng where x%3=0 and rnd_boolean() limit 37");
            assertSameRandomResult("select rnd_int() r, r+r, rnd_long() from rng limit 42");
            assertBatchFailsLikeLegacy("select rnd_int(7,7,0) from rng", "invalid range");
            assertBatchFailsLikeLegacy("select rnd_short(-1,-2) from rng", "invalid range");
            assertBatchFailsLikeLegacy("select rnd_float(-1) from rng", "invalid NaN rate");
            assertBatchFailsLikeLegacy("select rnd_long(0,2,-3) from rng", "invalid NULL rate");
            assertBatchFailsLikeLegacy("select rnd_ipv4('bad',0) from rng", "invalid argument");
        });
    }

    @Test
    public void testPrimitiveRandomDemandAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final Rnd rng = new Rnd();
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            sqlExecutionContext.setRandom(rng);
            try {
                for (String sql : new String[]{
                        "select rnd_long(),rnd_int(1,7,2) from rng limit 0",
                        "select rnd_long(),rnd_int(1,7,2) from rng limit 3",
                        "select rnd_long() from rng where x%3=0 and rnd_boolean() limit 37",
                        "select case when x%2=0 then rnd_char() else 'z' end, rnd_long() from rng where x<32",
                        "select rnd_long(),case when x=7 then rnd_byte(-128,127) else rnd_byte() end,rnd_int() from rng"
                }) {
                    try (RecordCursorFactory legacy = select(sql)) {
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory batch = select(sql)) {
                            for (int seed : new int[]{17, 91}) {
                                rng.reset(seed, 7);
                                printRowsBeforeError(legacy, expected);
                                if (sql.contains("rnd_byte(-128,127)")) {
                                    TestUtils.assertContains(expected, "error: ");
                                    Assert.assertEquals(7, occurrences(expected.toString(), "\n"));
                                }
                                final long afterLegacy = rng.nextLong();
                                rng.reset(seed, 7);
                                printRowsBeforeError(batch, actual);
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertEquals(sql, afterLegacy, rng.nextLong());
                            }
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testProjectionReferencesToRandomValues() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                // a later column reads the value the earlier column has in the same row
                assertSameRandomResult("SELECT rnd_int() a, a + 1 b, a_int, rnd_long() c, c * 2 d, b + d e FROM all_types");
                assertSameRandomResult("SELECT rnd_double_array(1, 2) arr, arr[1] f, f * 2 d FROM all_types");
                assertSameRandomResult("SELECT rnd_str(1, 4, 1) r, r || r rr, length(rr) n FROM all_types");
                assertSameRandomResult("SELECT rnd_symbol('a', 'b', 'c') s, s || '-' t FROM all_types");
                assertSameRandomResult("SELECT rnd_int() + 1 k, k FROM all_types");
                // the stages above read the earlier column's value when they first read it
                assertSameRandomResult("SELECT * FROM (SELECT rnd_int() a, a % 10 b, a_int FROM all_types) WHERE b > 2");
                assertSameRandomResult("SELECT b, sum(a) s FROM (SELECT rnd_int() a, a % 4 b FROM all_types) ORDER BY b");
                assertSameRandomResult("SELECT a + 1 x, x * 2 y FROM (SELECT rnd_int() a, a_int FROM all_types) WHERE a_int > 0");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testRandomArrayDecimalAndCycle() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(2061))");
            assertSameRandomResult("select rnd_decimal(2,1,3),rnd_decimal(4,3,3),rnd_decimal(9,2,3),"
                    + "rnd_decimal(17,5,3),rnd_decimal(36,9,3),rnd_decimal(72,12,3),rnd_long() from rng");
            assertSameRandomResult("select rnd_double_array(1),rnd_double_array(2,3,4),rnd_double_array(2,0,0,2,3),"
                    + "rnd_double_array(0),rnd_long() from rng where x%2=0 limit 37");
            assertSameRandomResult("select array_sum(rnd_double_array(1,2,4)),list('a',null,'β','a'),"
                    + "rnd_decimal(8,2,3)::double,rnd_long() from rng limit 51");
            assertSameRandomResult("select s,s,s::string from (select list('a',null,'β') s from rng) limit 29");
            assertSameRandomResult("select rnd_log(1,0.0),rnd_long() from rng limit 3");
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            assertSameRandomResult("select rnd_log(1,0.0),rnd_long() from rng limit 3");
        });
    }

    @Test
    public void testRandomArrayQuotaAndLogPermission() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // the Rust engine evaluates the filter of a count, where a result column reads legacy's function
            try (RecordCursorFactory array = select("select count() from long_sequence(1) where array_sum(rnd_double_array(2,0,0,256,256)) > 0");
                 RecordCursorFactory log = select("select rnd_log(0,0.0) l from long_sequence(1)");
                 SqlExecutionContext denied = new SqlExecutionContextImpl(engine, 0).with(new AllowAllSecurityContext() {
                     @Override
                     public void authorizeSystemAdmin() {
                         throw CairoException.nonCritical().put("denied log generation");
                     }

                     @Override
                     protected SecurityContext newPrincipalContext(CharSequence principal) {
                         return this;
                     }
                 })) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                try (RecordCursor cursor = array.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the generated array to exceed the query memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                try (RecordCursor cursor = array.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                TestUtils.assertContains(outcome(log, denied), "denied log generation");
                Assert.assertEquals("l\ntrue\n", print(log));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomArrayRetainsConfiguredSubquery() throws Exception {
        assertMemoryLeak(() -> {
            final String array = "rnd_double_array(1, case when (select test_latched_counter() from long_sequence(1)) then 1 else 2 end, 0, 2)";
            final String projection = "dim_length(" + array + ",1)";
            for (String sql : new String[]{"select " + projection + " len from long_sequence(3)",
                    "select abs(" + projection + ") len from long_sequence(3)",
                    "select 2 len from long_sequence(3) where " + projection + "=2"}) {
                int baselineReads = -1;
                int baselineCloses = -1;
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final AtomicInteger closes = new AtomicInteger();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public void onClose() {
                            closes.incrementAndGet();
                        }
                    });
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try {
                        try (RecordCursorFactory factory = select(sql)) {
                            assertFactory("len\n2\n2\n2\n", factory);
                            assertFactory("len\n2\n2\n2\n", factory);
                        }
                        if (queryEngine == QueryEngine.LEGACY) {
                            baselineReads = TestLatchedCounterFunctionFactory.getCount();
                            baselineCloses = closes.get();
                            Assert.assertTrue(baselineCloses > 0);
                        } else {
                            Assert.assertEquals(sql, baselineReads, TestLatchedCounterFunctionFactory.getCount());
                            Assert.assertEquals(sql, baselineCloses, closes.get());
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        });
    }

    @Test
    public void testRandomBinaryPayloadFollowsResultReads() throws Exception {
        assertMemoryLeak(() -> {
            final String input = "select rnd_bin(10,16000,3) b, rnd_long() v from long_sequence(1300,42,17)";
            final String filtered = "select b,v from (" + input + ") where v<0";
            bindVariableService.setLong(0, 10);
            for (String sql : new String[]{input, input + " limit 2,12", input + " limit -9",
                    filtered + " limit $1", input + " union all " + input, filtered + " union all " + input}) {
                String expected = null;
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int pass = 0; pass < 2; pass++) {
                            final StringSink values = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = pass == 1 ? ResultBatch.of(cursor) : null;
                                if (pass == 1 && queryEngine == QueryEngine.BATCH) {
                                    Assert.assertNotNull(batch);
                                }
                                final Record row = cursor.getRecord();
                                int index = 0;
                                while (batch == null ? cursor.hasNext() : batch.advanceRow()) {
                                    values.put(row.getLong(1)).put(',');
                                    if (index % 3 == 0) {
                                        values.put(row.getBinLen(0));
                                    } else if (index % 3 == 1) {
                                        final var value = row.getBin(0);
                                        if (value != null) {
                                            values.put(value.length()).put(',').put(value.byteAt(0)).put(',').put(value.byteAt(1));
                                        }
                                    }
                                    values.put('\n');
                                    index++;
                                }
                            }
                            if (expected == null) {
                                expected = values.toString();
                            } else {
                                TestUtils.assertEquals(expected, values);
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
            bindVariableService.setLong(0, -10);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select b,v from (" + input + ") where v<0 limit $1");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (int i = 0; i < 10; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getLong(1) < 0);
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testRandomPredicatePerRowAndMatchedPair() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table six as (select x from long_sequence(6))");
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                for (String sql : new String[]{
                        "select x from six where rnd_boolean()",
                        "select a.x from six a join six b on a.x = b.x and rnd_boolean()"
                }) {
                    // one draw for each row, or pair, in order
                    final Rnd expected = new Rnd(42, 7);
                    final Rnd random = new Rnd(42, 7);
                    sqlExecutionContext.setRandom(random);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (long x = 1; x <= 6; x++) {
                            if (expected.nextBoolean()) {
                                Assert.assertTrue(sql, cursor.hasNext());
                                Assert.assertEquals(sql, x, cursor.getRecord().getLong(0));
                            }
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                        Assert.assertEquals(sql, expected.getSeed0(), random.getSeed0());
                        Assert.assertEquals(sql, expected.getSeed1(), random.getSeed1());
                    } finally {
                        sqlExecutionContext.setRandom(null);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testRandomSymbolKernelsAndDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            final String sql = "select rnd_symbol(31,1,5,3) a, rnd_symbol('β',null,'猫','β') b,"
                    + "rnd_symbol_weighted('one',1.5,'two',2.5) c,rnd_symbol_zipf('zero','one','two',1.25) d,"
                    + "rnd_symbol_zipf(13,1.5) e from rng";
            assertSameRandomResult(sql);
            assertSameRandomResult("select a,a,b,c,d,e,rnd_long() from (" + sql + ") limit 32");
            assertSameRandomResult("select length(rnd_symbol('ax',null,'β')),rnd_symbol(12,1,4,1)='XY',"
                    + "rnd_symbol_zipf(12,1.5)::string, rnd_long() from rng where x%2=1 limit 64");
            assertSameRandomResult("select rnd_symbol('a','b',null) s from rng where x<=5 union all "
                    + "select rnd_symbol('b','c',null) from rng where x<=10");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record record = cursor.getRecord();
                        final SymbolTable[] tables = new SymbolTable[5];
                        for (int i = 0; i < tables.length; i++) {
                            tables[i] = cursor.getSymbolTable(i);
                            Assert.assertTrue(tables[i].supportsKeyValueAccess());
                        }
                        final SymbolTable clone = cursor.newSymbolTable(0);
                        final CharSequence held = clone.valueOf(0);
                        final String original = held.toString();
                        int rows = 0;
                        do {
                            for (int i = 0; i < tables.length; i++) {
                                final int key = record.getInt(i);
                                final CharSequence text = record.getSymA(i);
                                Assert.assertEquals(key == SymbolTable.VALUE_IS_NULL, text == null);
                                if (text != null) {
                                    TestUtils.assertEquals(text, tables[i].valueBOf(key));
                                }
                            }
                            rows++;
                        } while (cursor.hasNext());
                        TestUtils.assertEquals(original, held);
                        Assert.assertEquals(4103, rows);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomTextColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(4103))");
            assertSameRandomResult("select rnd_str(),rnd_str(3,3,1),rnd_str(0,0,0),rnd_str(2,9,3),"
                    + "rnd_str(17,2,9,2),rnd_str('ab',null,'猫'),rnd_varchar(),rnd_varchar(4,4,1),"
                    + "rnd_varchar(2,9,2),rnd_varchar('β',null,'猫'),rnd_long() from rng");
            assertSameRandomResult("select case when x%2=1 then rnd_str(1,4,0) else rnd_str(4,2,6,1) end,"
                    + "length(rnd_varchar(2,8,2)), rnd_varchar(1,4,1)=rnd_varchar(1,4,1),rnd_long() from rng "
                    + "where x%3=0 and rnd_boolean() limit 51");
            assertSameRandomResult("select rnd_str(7,2,8,0) s, s=s, s, rnd_long() from rng where x%7=2 limit 29");
            assertSameRandomResult("select rnd_bin(),rnd_bin(3,3,0),rnd_bin(2,7,3),rnd_long() from rng limit 37");
            assertSameRandomResult("select length(rnd_bin(2,8,1)),sha256(rnd_bin()),rnd_long() from rng where x%3=2 limit 25");
        });
    }

    @Test
    public void testRandomWideColumnGenerators() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table rng as (select x from long_sequence(2117))");
            try (RecordCursorFactory single = select("select rnd_long256(1) v from rng limit 3")) {
                final String[] values = print(single).split("\n");
                Assert.assertEquals(4, values.length);
                Assert.assertEquals(values[1], values[2]);
                Assert.assertEquals(values[2], values[3]);
            }
            assertSameRandomResult("select rnd_geohash(5),rnd_geohash(14),rnd_geohash(20),rnd_geohash(58),rnd_long() from rng");
            assertSameRandomResult("select rnd_uuid4(),rnd_uuid4(2),rnd_interval(),rnd_long256(),rnd_long256(5),rnd_long() from rng");
            assertSameRandomResult("select rnd_uuid4()=rnd_uuid4(2),rnd_long256(2)=rnd_long256(),"
                    + "interval_start(rnd_interval()),rnd_long() from rng where x%3=1 limit 37");
            assertSameRandomResult("select case when x%2=0 then rnd_uuid4(2) else rnd_uuid4() end,rnd_long() from rng limit 71");
        });
    }

    @Test
    public void testReadParquetDecodesOnlySelectedPayload() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int id, lpad(x::varchar, 5, '0')::varchar payload from long_sequence(8192))");
            writeParquet(engine, "t", "sparse.parquet", 8192);
            final String sql = "select id, payload from read_parquet('sparse.parquet') where id = $1";
            bindVariableService.setInt(0, 4090);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
                for (int id : new int[]{4090, 31, 0}) {
                    bindVariableService.setInt(0, id);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (id > 0) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getInt(0));
                            TestUtils.assertEquals(id == 4090 ? "04090" : "00031", cursor.getRecord().getVarcharA(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetExternalSourceProperty() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory external = select("SELECT a_symbol, count() FROM read_parquet('all.parquet') GROUP BY a_symbol");
                 RecordCursorFactory internal = select("SELECT a_symbol, count() FROM all_types GROUP BY a_symbol")) {
                Assert.assertTrue(external.usesExternalDataSource());
                Assert.assertFalse(internal.usesExternalDataSource());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(3_000, 1_000);
            final boolean wasParallel = sqlExecutionContext.isParallelReadParquetEnabled();
            try {
                // legacy reads the file through one of two factories, chosen when the query compiles
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(isParallel);
                    for (String sql : new String[]{
                            "SELECT * FROM read_parquet('all.parquet')",
                            "SELECT a_symbol, a_varchar, a_int FROM read_parquet('all.parquet') WHERE a_int > 0",
                            "SELECT a_long + a_int s, upper(a_string) u FROM read_parquet('all.parquet') WHERE a_varchar IS NOT NULL",
                            "SELECT count(), sum(a_long), min(ts), max(a_double) FROM read_parquet('all.parquet')",
                            "SELECT a_symbol, count(), sum(a_int) FROM read_parquet('all.parquet') ORDER BY a_symbol",
                            "SELECT * FROM read_parquet('all.parquet') LIMIT 5",
                            "SELECT * FROM read_parquet('all.parquet') LIMIT -5",
                            "SELECT a_int, ts FROM read_parquet('all.parquet') LIMIT 995, 1_010",
                            "SELECT a_int, ts FROM read_parquet('all.parquet') ORDER BY a_int DESC, ts LIMIT 10",
                            "SELECT p.a_int, t.a_long FROM read_parquet('all.parquet') p JOIN all_types t ON p.ts = t.ts WHERE p.a_int > 990",
                            "SELECT a_int FROM read_parquet('all.parquet') WHERE a_int > 995 UNION ALL SELECT a_int FROM all_types WHERE a_int < -995",
                            "SELECT * FROM read_parquet('all.parquet') WHERE a_int = 7_777",
                            // a gate, which ends the input of its stage
                            "SELECT * FROM read_parquet('all.parquet') WHERE 1 = 2",
                            "SELECT a_int + 1 i FROM read_parquet('all.parquet') WHERE now() < '2000-01-01'"
                    }) {
                        assertBatchMatchesLegacy(sql);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelReadParquetEnabled(wasParallel);
            }
            assertBatchFailsLikeLegacy("SELECT * FROM read_parquet('missing.parquet')", "could not open");
        });
    }

    @Test
    public void testReadParquetParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "NONE"), context);
            writeParquet(engine, "all_types", "all.parquet", 1_000);
            for (String sql : new String[]{
                    "SELECT * FROM read_parquet('all.parquet')",
                    "SELECT a_symbol, a_varchar, a_long * 2 l FROM read_parquet('all.parquet') WHERE a_int % 3 = 0",
                    "SELECT count(), sum(a_long) FROM read_parquet('all.parquet') WHERE a_int > 0",
                    "SELECT a_int, ts FROM read_parquet('all.parquet') LIMIT 4_990, 5_010"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testReadParquetPlan() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            // the source reads only the columns of the query
            assertExplain("SELECT a_int, a_varchar FROM read_parquet('all.parquet') WHERE a_int > 0", """
                    -------------------------------------------------
                    | Id | Operation       | Table        | Workers |
                    -------------------------------------------------
                    |* 0 | Filter          |              |       1 |
                    |* 1 | └─Function Scan | read_parquet |       1 |
                    -------------------------------------------------
                    
                      0 - filter: a_int > 0
                      1 - path: 'all.parquet'
                          dictionary filter: a_int > 0
                    """);
            execute("DROP TABLE all_types");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(10, "NONE"), context);
            writeParquet(engine, "all_types", "all.parquet", 0);
            assertParallelMatchesLegacy(compiler, context, "SELECT count() FROM read_parquet('all.parquet') WHERE a_int > 0");
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT count() FROM read_parquet('all.parquet') WHERE a_int > 0", plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals("""
                    QUERY PLAN
                    -----------------------------------------------------------
                    | Id | Seg | Operation           | Table        | Workers |
                    -----------------------------------------------------------
                    |  0 | S0  | Group By            |              |       1 |
                    -----------------------------------------------------------
                    |  1 | S1  | └─Partial Group By  |              |       4 |
                    |* 2 | S1  |   └─Filter          |              |       4 |
                    |* 3 | S1  |     └─Function Scan | read_parquet |       4 |
                    -----------------------------------------------------------
                    
                      0 - values: [count()]
                      2 - filter: a_int > 0
                      3 - path: 'all.parquet'
                          dictionary filter: a_int > 0
                    
                    Note
                      - operation 0 merges partial groups
                    """, plan);
        });
    }

    @Test
    public void testReadParquetReusedFactorySeesFileChanges() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(3_000, 1_000);
            final String[] queries = {
                    "SELECT * FROM read_parquet('all.parquet')",
                    "SELECT count(), sum(a_int) FROM read_parquet('all.parquet')"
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
                assertReusedFactoriesMatch(queries, batch, legacy);
                // more rows of the same columns
                execute("CREATE TABLE more AS (SELECT * FROM all_types UNION ALL SELECT * FROM all_types)");
                writeParquet(engine, "more", "all.parquet", 2_500);
                assertReusedFactoriesMatch(queries, batch, legacy);
                TestUtils.assertContains(outcome(batch.getQuick(1)), "6000\t");
                // other columns
                execute("CREATE TABLE other AS (SELECT a_long, ts FROM all_types)");
                writeParquet(engine, "other", "all.parquet", 0);
                for (int i = 0; i < queries.length; i++) {
                    final String failure = referenceOutOfDate(legacy.getQuick(i));
                    // a failed open frees the file it opened, so another open finds none left over
                    TestUtils.assertEquals(failure, referenceOutOfDate(batch.getQuick(i)));
                    TestUtils.assertEquals(failure, referenceOutOfDate(batch.getQuick(i)));
                }
                Assert.assertTrue(Files.remove(Path.getThreadLocal(inputRoot).concat("all.parquet").$()));
                assertReusedFactoriesMatch(queries, batch, legacy);
                TestUtils.assertContains(outcome(batch.getQuick(0)), "could not open");
            } finally {
                Misc.freeObjList(batch);
                Misc.freeObjList(legacy);
            }
        });
    }

    @Test
    public void testReadParquetUpdateExternalSourceProperty() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(10, 0);
            execute("CREATE TABLE dst (v INT, sym SYMBOL)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String template : new String[]{
                        "UPDATE dst SET v = s.a_int FROM (SELECT a_int FROM %s) s WHERE dst.v = s.a_int",
                        "UPDATE dst SET v = 1 WHERE sym IN (SELECT a_symbol FROM %s)",
                        "UPDATE dst SET v = 1 WHERE sym IN (SELECT sym FROM dst WHERE sym IN (SELECT a_symbol FROM %s))"
                }) {
                    for (String source : new String[]{"read_parquet('all.parquet')", "all_types"}) {
                        final String sql = template.formatted(source);
                        try (UpdateOperation update = compiler.compile(sql, sqlExecutionContext).getUpdateOperation()) {
                            Assert.assertEquals(sql, !source.equals("all_types"), update.getFactory().usesExternalDataSource());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadyGatherEvictsParkedPagesForLaterSegment() throws Exception {
        runParallel(4, (engine, compiler, context) ->
                BatchWhiteBoxVerifiers.verifyReadyGatherEvictsParkedPagesForLaterSegment(engine, context)
        );
    }

    @Test
    public void testReplaceIdentityKeepsSymbolDictionary() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table terms as (select x, case x%3 when 0 then 'z' when 1 then 'a' end::symbol s, "
                    + "rnd_uuid4() u from long_sequence(4097))");
            final String expression = "replace(s,'',u::string)";
            assertBatchMatchesLegacy("select " + expression + " v, count() n from terms group by v order by v");
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select " + expression + " v from terms "
                    + "where replace(s,'',test_latched_counter()::string) = 'a' order by x")) {
                Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(0));
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable table = cursor.getSymbolTable(0);
                        final SymbolTable clone = cursor.newSymbolTable(0);
                        int n = 0;
                        while (cursor.hasNext()) {
                            final Record record = cursor.getRecord();
                            final int key = record.getInt(0);
                            TestUtils.assertEquals("a", record.getSymA(0));
                            TestUtils.assertEquals("a", table.valueOf(key));
                            TestUtils.assertEquals("a", clone.valueBOf(key));
                            n++;
                        }
                        Assert.assertEquals(1366, n);
                        Assert.assertEquals(0, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRetainedColumnKeepsQueryTrackerUntilLastRelease() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table retained as (select x from long_sequence(4096))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final ObjList<QuietCloseable> pins = new ObjList<>();
            try (RecordCursorFactory factory = select("select abs(x) from retained")) {
                final MemoryTracker first;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    first = sqlExecutionContext.getMemoryTracker();
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                    final ColumnView column = Objects.requireNonNull(result.denseColumn(0));
                    pins.add(Objects.requireNonNull(column.retainData()));
                    pins.add(Objects.requireNonNull(column.retainData()));
                }
                final long pinned = first.getUsed();
                Assert.assertTrue(pinned > 0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final MemoryTracker second = sqlExecutionContext.getMemoryTracker();
                    Assert.assertNotSame(first, second);
                    Assert.assertTrue(cursor.hasNext());
                    final long used = second.getUsed();
                    Assert.assertTrue(used > 0);
                    final QuietCloseable firstPin = pins.popLast();
                    firstPin.close();
                    firstPin.close();
                    Assert.assertEquals(pinned, first.getUsed());
                    final QuietCloseable last = pins.popLast();
                    CompletableFuture.runAsync(last::close).get();
                    Assert.assertEquals(0, first.getUsed());
                    Assert.assertEquals(used, second.getUsed());
                    try (MemoryTracker next = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 3, MemoryTrackerWorkload.QUERY)) {
                        Assert.assertSame(first, next);
                    }
                }
            } finally {
                Misc.freeObjListAndClear(pins);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessParquetFramesPublishCopiesOfTheirRows() throws Exception {
        // each driving row joins three rows of each of 16 Parquet frames, so the drivers publish a batch per frame they
        // pass and move on while the ordered gather holds the batches: a frame's decoded storage takes the next frame
        // the reader decodes once four are decoded, so a batch reads a copy of the rows, never the storage
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(200))", context);
            engine.execute("CREATE TABLE r AS (SELECT x::INT y, ('value of row ' || x)::VARCHAR v, timestamp_sequence(0, 6_000_000) ts "
                    + "FROM long_sequence(10_200)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE r CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T16'", context);
            final StringSink partitions = new StringSink();
            TestUtils.printSql(compiler, context, "SELECT count() FROM table_partitions('r') WHERE isParquet", partitions);
            TestUtils.assertEquals("count\n16\n", partitions);
            final String sql = "SELECT l.x, c.y, c.v FROM l LEFT JOIN r c ON c.y % 200 <= l.x % 200 AND c.y % 200 >= l.x % 200";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowAccessBlockJoin(compiler, context, sql);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testRunningFirstIgnoreReadsEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x, ((x-1)%2)::INT k, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    final int partitions = keyed ? 2 : 1;
                    for (String frame : new String[]{"ROWS", "RANGE"}) {
                        final String window = " OVER (" + (keyed ? "PARTITION BY k " : "") + "ORDER BY ts " + frame + " UNBOUNDED PRECEDING)";
                        for (String type : new String[]{"DECIMAL(18,0)", "DECIMAL(24,0)", "DECIMAL(76,0)"}) {
                            final String value = "CASE WHEN x > 2 THEN x::" + type + " END";
                            final String template = "SELECT x,first_value($) IGNORE NULLS" + window + " result FROM w LIMIT 6";
                            final StringSink expected = new StringSink();
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            printSql(template.replace("$", value), expected);
                            final boolean readsAll = !keyed && "ROWS".equals(frame) && !type.equals("DECIMAL(18,0)");
                            final int draws = readsAll ? 6 : 2 + partitions;
                            final String settled = template.replace("$", "CASE WHEN rnd_long(1,20,0)>0 AND test_latched_counter() THEN " + value + " END");
                            final Rnd reference = new Rnd(421, 17);
                            sqlExecutionContext.setRandom(reference);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink legacy = new StringSink();
                            printSql(settled, legacy);
                            TestUtils.assertEquals(settled, expected, legacy);
                            Assert.assertEquals(settled, draws, TestLatchedCounterFunctionFactory.getCount());
                            final Rnd random = new Rnd(421, 17);
                            sqlExecutionContext.setRandom(random);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink ordinary = new StringSink();
                            Assert.assertEquals(settled, 0, pollFilterBatches(settled, new IntList(), ordinary));
                            TestUtils.assertEquals(settled, expected, ordinary);
                            Assert.assertTrue(settled, TestLatchedCounterFunctionFactory.getCount() <= 8);
                            for (int badRow : new int[]{5, 7}) {
                                final String text = "CASE WHEN x <= 2 THEN NULL WHEN x = " + badRow
                                        + " THEN 'bad_decimal' ELSE x::VARCHAR END";
                                final String check = template.replace("$", "(" + text + ")::" + type);
                                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                                if (readsAll && badRow <= 6) {
                                    // no result takes the value that fails, but this function of legacy reads it
                                    TestUtils.assertContains(failure(check), "bad_decimal");
                                    assertBatch(check, expected.toString(), null);
                                } else {
                                    assertBatchMatchesLegacy(check);
                                }
                            }
                            for (int trigger : new int[]{2, 4, 5, 7}) {
                                final String guarded = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                        + " OR wait_wal_table('waiting')) THEN " + value + " END";
                                final String sql = template.replace("$", guarded);
                                execute("INSERT INTO waiting VALUES (" + trigger + ")");
                                TestLatchedCounterFunctionFactory.reset(null);
                                final StringSink actual = new StringSink();
                                final int waits = pollFilterBatches(sql, new IntList(), actual);
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertTrue(sql, waits == 1 || waits == 0 && trigger > 2 + partitions);
                                Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                                drainWalQueue();
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testScalarSubqueriesInAnyPositionRunInTheScanDrivers() throws Exception {
        // the drivers of a scan evaluate a filter that reads the value of a scalar sub-query, a DECIMAL of any width, a
        // BOOLEAN, or a value another type compares with, wherever the predicate reads it; the first of them reads the
        // sub-query, once an execution, and the others share its value
        final String[] decimals = {"d8", "d16", "d32", "d64", "d128", "d256"};
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE dq AS (SELECT x id, (x % 7)::INT k, x % 3 = 0 b, (x * 1_000_000)::TIMESTAMP t, "
                    + "CASE WHEN x % 11 != 0 THEN x % 90 END::DECIMAL(2, 0) d8, CASE WHEN x % 11 != 0 THEN (x % 900) / 10.0 END::DECIMAL(4, 1) d16, "
                    + "CASE WHEN x % 11 != 0 THEN x % 5_000 END::DECIMAL(9, 2) d32, CASE WHEN x % 11 != 0 THEN x - 3_000 END::DECIMAL(18, 3) d64, "
                    + "CASE WHEN x % 11 != 0 THEN x * 7 END::DECIMAL(38, 4) d128, CASE WHEN x % 11 != 0 THEN -x END::DECIMAL(76, 5) d256 "
                    + "FROM long_sequence(6_000))", context);
            writeParquet(engine, "dq", "dq.parquet", 512);
            context.changePageFrameSizes(512, 512);
            final ObjList<String> predicates = new ObjList<>();
            for (String column : decimals) {
                final String value = "(SELECT max(" + column + ") FROM dq WHERE id < 40 AND test_latched_counter())";
                predicates.add("k = 3 AND " + column + " > " + value);
                predicates.add(value + " > " + column + " AND k = 3");
                predicates.add(column + " = " + value);
                predicates.add("NOT (" + column + " <= " + value + ")");
                predicates.add("k = 3 OR " + column + " != " + value);
                predicates.add(column + "::DECIMAL(76, 5) - " + value + " > 1");
                predicates.add(column + " BETWEEN " + value.replace("max", "min") + " AND " + value);
                predicates.add("CASE WHEN k = 3 THEN " + column + " >= " + value + " ELSE b END");
                // a sub-query whose value is NULL, and one that yields no row
                for (String empty : new String[]{"(SELECT max(" + column + ") FROM dq WHERE id < 0 AND test_latched_counter())",
                        "(SELECT " + column + " FROM dq WHERE id = 11 AND test_latched_counter())",
                        "(SELECT " + column + " FROM dq WHERE id < 0 AND test_latched_counter())"}) {
                    predicates.add(column + " > " + empty);
                    predicates.add(column + " >= " + empty);
                    predicates.add(column + " = " + empty);
                    predicates.add(column + " != " + empty);
                }
            }
            for (String value : new String[]{"(SELECT b FROM dq WHERE id = 3 AND test_latched_counter())", "(SELECT b FROM dq WHERE id = 4 AND test_latched_counter())",
                    "(SELECT b FROM dq WHERE id < 0 AND test_latched_counter())"}) {
                predicates.add("b = " + value);
                predicates.add("k = 3 AND (b OR " + value + ")");
                predicates.add("k = 3 AND NOT (b AND " + value + ")");
            }
            predicates.add("k = 3 OR id > (SELECT max(id) - 500 FROM dq WHERE test_latched_counter())");
            predicates.add("(SELECT max(id) - 500 FROM dq WHERE test_latched_counter()) < id");
            predicates.add("NOT (k + 0.5 < (SELECT 3.5 FROM long_sequence(1) WHERE test_latched_counter()))");
            predicates.add("t BETWEEN (SELECT t FROM dq WHERE id = 700 AND test_latched_counter()) AND (SELECT t FROM dq WHERE id = 90 AND test_latched_counter())");
            predicates.add("k = 3 AND t NOT BETWEEN '1970-01-01T00:00:01' AND (SELECT t FROM dq WHERE id = 90 AND test_latched_counter())");
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)) {
                serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String source : new String[]{"dq", "read_parquet('dq.parquet')"}) {
                    for (int i = 0, n = predicates.size(); i < n; i++) {
                        final String predicate = predicates.getQuick(i);
                        final String sql = "SELECT count() c, sum(id) s FROM " + source + " WHERE " + predicate;
                        final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                        final boolean isLiftedScalarJoin = predicate.contains(" - (SELECT")
                                || (predicate.contains(" BETWEEN ") && !predicate.startsWith("t ") && !predicate.contains(" t NOT BETWEEN "));
                        if (isLiftedScalarJoin) {
                            TestUtils.assertContains(sql, plan, "| 1 | S1 | └─Partial Group By | | 4 |");
                            TestUtils.assertContains(sql, plan, "└─Cross Join | | 4 |");
                            Assert.assertEquals(plan, 1, plan.split("Subquery #", -1).length);
                        } else {
                            TestUtils.assertContains(sql, plan, "| 1 | S1 | └─Partial Group By | | 4 |\n" + (source.equals("dq")
                                    ? "|* 2 | S1 | └─Table Scan | dq | 4 |" : "|* 2 | S1 | └─Filter | | 4 |"));
                            // the execution reads each sub-query once, in the first driver, and EXPLAIN shows the one read
                            Assert.assertEquals(plan, predicate.split("SELECT", -1).length, plan.split("Subquery #", -1).length);
                        }
                        TestUtils.assertNotContains(sql, plan, "serial order");
                        // legacy builds NOT over a comparison of doubles with a sub-query as the opposite comparison, which
                        // the plan checks of the tests reject; k is never NULL, so the opposite comparison is equivalent
                        final String reference = sql.replace("NOT (k + 0.5 < ", "(k + 0.5 >= ");
                        final String expected = printRows(compiler, context, reference, QueryEngine.LEGACY);
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                        final int reads = TestLatchedCounterFunctionFactory.getCount();
                        assertParallelMatchesLegacyOf(compiler, context, sql, reference);
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertEquals(sql, reads, TestLatchedCounterFunctionFactory.getCount());
                    }
                    // a model of the rows a DECIMAL(9, 2) keeps against the largest of the first ones
                    long count = 0;
                    long sum = 0;
                    for (long id = 1; id <= 6_000; id++) {
                        if (id % 11 != 0 && id % 7 == 3 && id % 5_000 > 39) {
                            count++;
                            sum += id;
                        }
                    }
                    final String modeled = "SELECT count() c, sum(id) s FROM " + source + " WHERE k = 3 AND d32 > (SELECT max(d32) FROM dq WHERE id < 40)";
                    Assert.assertEquals(modeled, "c\ts\n" + count + "\t" + sum + "\n", printRows(compiler, context, modeled, QueryEngine.BATCH));
                    // more than one row fails as the filter opens, at the sub-query, whichever drivers the execution builds first
                    for (String predicate : new String[]{"k = 3 AND d8 > (SELECT d8 FROM dq WHERE id < 3)", "(SELECT d256 FROM dq WHERE id < 3) = d256 OR k = 3",
                            "b = (SELECT b FROM dq WHERE id < 3)"}) {
                        final String failing = "SELECT count() c, sum(id) s FROM " + source + " WHERE " + predicate;
                        for (boolean isReversed : new boolean[]{false, true}) {
                            engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                try {
                                    printRows(compiler, context, failing, queryEngine);
                                    Assert.fail(failing);
                                } catch (SqlException e) {
                                    Assert.assertEquals(failing, "[" + (failing.indexOf("(SELECT") + 1) + "] scalar sub-query returned more than one row", e.getMessage());
                                }
                            }
                        }
                    }
                    engine.getBatchTestHooks().setLaneOrderReversed(true);
                    assertParallelMatchesLegacy(compiler, context, "SELECT count() c, sum(id) s FROM " + source + " WHERE k = 3 AND d128 > (SELECT avg(d128) FROM dq)");
                    engine.getBatchTestHooks().setLaneOrderReversed(false);
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubqueriesThatBoundIntervalsFilterInTheScanDrivers() throws Exception {
        // the scan's intervals read a sub-query that bounds a function of the timestamp, and the drivers of the scan filter
        // its rows by the value the intervals read, once an execution, whichever driver the execution builds first
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE it AS (SELECT x id, (x % 7)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            final String lo = "(SELECT ts FROM it WHERE id = 903 AND test_latched_counter())";
            final String hi = "(SELECT ts FROM it WHERE id = 5_003 AND test_latched_counter())";
            // the predicate, then the first and the last id that satisfies it
            final Object[][] cases = {
                    {"dateadd('s', 3, ts) > " + lo, 901, 6_000},
                    {"dateadd('s', 3, ts) >= " + lo, 900, 6_000},
                    {"dateadd('s', 3, ts) < " + hi, 1, 4_999},
                    {hi + " >= dateadd('s', 3, ts)", 1, 5_000},
                    {"dateadd('s', 3, ts) BETWEEN " + lo + " AND " + hi, 900, 5_000},
                    {"dateadd('s', 3, ts) BETWEEN " + hi + " AND " + lo, 900, 5_000},
                    {"dateadd('s', 3, ts) > (SELECT ts FROM it WHERE id < 0 AND test_latched_counter())", 1, 0}
            };
            try {
                for (Object[] row : cases) {
                    final String predicate = (String) row[0];
                    final String sql = "SELECT count() c, sum(id) s FROM it WHERE k = 3 AND " + predicate;
                    long count = 0;
                    long sum = 0;
                    for (int id = (int) row[1]; id <= (int) row[2]; id++) {
                        if (id % 7 == 3) {
                            count++;
                            sum += id;
                        }
                    }
                    final String expected = "c\ts\n" + count + "\t" + (count > 0 ? sum : "null") + "\n";
                    final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                    TestUtils.assertContains(sql, plan, "|* 2 | S1 | └─Interval Scan | it | 4 |");
                    final int subqueries = predicate.split("SELECT", -1).length;
                    Assert.assertEquals(plan, subqueries, plan.split("Subquery #", -1).length);
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.LEGACY));
                    final int reads = TestLatchedCounterFunctionFactory.getCount();
                    for (boolean isReversed : new boolean[]{false, true}) {
                        engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertEquals(sql, reads, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubqueryConjunctionsRunInTheScanDrivers() throws Exception {
        // the drivers of a scan evaluate a filter that compares with a scalar sub-query, also as a conjunct of a larger
        // predicate and over the page frames of a table function, and read the value that one of them loads, once an
        // execution
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sq AS (SELECT x id, (x % 7)::INT k FROM long_sequence(20_000))", context);
            writeParquet(engine, "sq", "sq.parquet", 512);
            context.changePageFrameSizes(512, 512);
            long count = 0;
            long sum = 0;
            for (long id = 9_001; id <= 20_000; id++) {
                if (id % 7 == 3) {
                    count++;
                    sum += id;
                }
            }
            final String expected = "c\ts\n" + count + "\t" + sum + "\n";
            final String subquery = "(SELECT x + 9_000 FROM long_sequence(1) WHERE test_latched_counter())";
            // the residual of a table's scan and the filter over a table function's scan
            final String[][] sources = {
                    {"sq", "|* 2 | S1  |   └─Table Scan            | sq            |       4 |"},
                    {"read_parquet('sq.parquet')", "|* 2 | S1  |   └─Filter                |               |       4 |"}
            };
            try {
                for (String[] source : sources) {
                    for (String predicate : new String[]{"k = 3 AND id > " + subquery, "id > " + subquery + " AND k = 3"}) {
                        final String sql = "SELECT count() c, sum(id) s FROM " + source[0] + " WHERE " + predicate;
                        final String plan = explainBatch(compiler, context, sql);
                        TestUtils.assertContains(sql, plan, "|  1 | S1  | └─Partial Group By        |               |       4 |\n" + source[1]);
                        // the first driver reads the sub-query, so the plan shows one read, whatever the number of drivers
                        TestUtils.assertContains(sql, plan, "Subquery #1 ");
                        TestUtils.assertNotContains(sql, plan, "Subquery #2");
                        TestUtils.assertContains(sql, plan, "2 - filter: " + predicate.replace("_", "").replace(subquery.replace("_", ""), "(subquery #1)"));
                        for (int execution = 0; execution < 2; execution++) {
                            TestLatchedCounterFunctionFactory.reset(null);
                            Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                            Assert.assertEquals(sql, 1, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                    // the drivers raise the error of the sub-query that one of them loads
                    final String failing = "SELECT count() c, sum(id) s FROM " + source[0] + " WHERE k = 3 AND id > (SELECT x FROM long_sequence(2))";
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        try {
                            printRows(compiler, context, failing, queryEngine);
                            Assert.fail(failing);
                        } catch (SqlException | CairoException e) {
                            Assert.assertEquals(failing, "[" + (failing.indexOf("(SELECT") + 1) + "] scalar sub-query returned more than one row",
                                    "[" + (e instanceof SqlException sql ? sql.getPosition() : ((CairoException) e).getPosition()) + "] " + e.getFlyweightMessage());
                        }
                    }
                    final String failingPlan = explainBatch(compiler, context, failing);
                    TestUtils.assertContains(failing, failingPlan, "2 - filter: k = 3 AND id > (subquery #1)");
                    TestUtils.assertContains(failing, failingPlan.replaceAll(" +", " "), source[1].replaceAll(" +", " "));
                }
                // the drivers of the scan find the buckets of a SAMPLE BY that aligns to its first observation too, which
                // one thread reads before they start; the filter of that read shares the sub-query's value with theirs
                engine.execute("CREATE TABLE sqt AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                        + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                final String sampled = "SELECT ts, count() c, sum(id) s FROM sqt WHERE k = 3 AND id > " + subquery
                        + " SAMPLE BY 1d ALIGN TO FIRST OBSERVATION";
                TestLatchedCounterFunctionFactory.reset(null);
                final String sampledRows = printRows(compiler, context, sampled, QueryEngine.LEGACY);
                Assert.assertEquals(sampled, 1, TestLatchedCounterFunctionFactory.getCount());
                final String sampledPlan = explainBatch(compiler, context, sampled);
                TestUtils.assertContains(sampledPlan.replaceAll(" +", " "), "| 1 | S1 | └─Sample By | | 4 |\n|* 2 | S1 | └─Table Scan | sqt | 4 |");
                TestLatchedCounterFunctionFactory.reset(null);
                Assert.assertEquals(sampled, sampledRows, printRows(compiler, context, sampled, QueryEngine.BATCH));
                Assert.assertEquals(sampled, 1, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testScalarSubquerySharesOuterTableSnapshot() throws Exception {
        assertTableSnapshot("SELECT a.x v FROM t a WHERE a.x != (SELECT max(b.x) FROM t b)", "v\n", "v\n1\n");
    }

    @Test
    public void testScanDirectionMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT a, ts FROM t",
                    "SELECT ts, count() c FROM t SAMPLE BY 1h",
                    "SELECT ts, count() c FROM t SAMPLE BY 1h ORDER BY ts DESC",
                    "SELECT ts, count() c FROM t SAMPLE BY 1h ORDER BY ts DESC LIMIT 2",
                    "SELECT a FROM t ORDER BY a DESC",
                    "SELECT a, count() c FROM t"
            }) {
                final int legacyDirection;
                final int legacyTimestamp;
                try (RecordCursorFactory factory = select(sql)) {
                    legacyDirection = factory.getScanDirection();
                    legacyTimestamp = factory.getMetadata().getTimestampIndex();
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(sql, legacyTimestamp, factory.getMetadata().getTimestampIndex());
                    if (legacyTimestamp >= 0) {
                        Assert.assertEquals(sql, legacyDirection, factory.getScanDirection());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testScanLocalCandidatesBoundPayloadAndRebind() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-top-k", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("create table top_scan as (select x, case when x % 9 = 0 then null else (x % 13)::int end k, "
                    + "lpad(x::varchar, 2048, 'z') v from long_sequence(20000))", context);
            context.changePageFrameSizes(64, 128);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // explicit reads leave the candidates the windows they were read into, where mapped pages keep the payload
                // in place: rows of top_scan, which the windows of reads of all of it hold
                final long limit = explicitReadLimit(engine, "top_scan", 2L * 1024 * 1024, 4);
                for (String order : new String[]{"k asc", "k desc", "x desc"}) {
                    final String sql = "select * from top_scan where x % 5 != 1 order by " + order + " limit $1,$2";
                    assertSortRebindings(compiler, context, sql,
                            new long[][]{{4, 21}, {-21, -4}, {0, 0}, {21, 4}}, limit);
                }
                assertSortRebindings(compiler, context, "select x,k from top_scan order by k limit $1,$2",
                        new long[][]{{17, 4100}, {2, -5}, {2045, 2048}, {-2048, -2045}, {-4100, -4080}, {7, 13}}, 0);
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testScanRowsPassThroughRowPreservingOperators() throws Exception {
        // the operators between a scan and the consumers that read its row ids pass the ids on through the view
        // operations they make their rows with, and code nothing of their own for them: a filter, a projection that
        // computes a column, and a LIMIT, under a sort and a Top K that rank equal keys by row id over a backward scan,
        // the latest rows of an ASOF JOIN, LATEST ON, and the first and last values of a parallel GROUP BY and SAMPLE BY
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, rpad((x % 11)::VARCHAR, 12, '.')::VARCHAR v, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE m AS (
                        SELECT x id, (x % 7)::INT k, (x * 3_000_000 + 1)::TIMESTAMP ts FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String[] operators = {
                    "SELECT * FROM %s WHERE id %% 3 <> 0",
                    "SELECT id, k, v, ts, id * 2 d FROM %s",
                    "SELECT * FROM %s LIMIT 15_000"
            };
            for (int i = 0; i < operators.length; i++) {
                final String forward = String.format(operators[i], "t");
                final ObjList<String> shapes = new ObjList<>();
                if (i < 2) {
                    // over a LIMIT of a backward scan the tie order differs from legacy's on the base branch as well
                    final String backward = String.format(operators[i], "(SELECT * FROM t ORDER BY ts DESC)");
                    shapes.add("SELECT id, k FROM (" + backward + ") ORDER BY k");
                    shapes.add("SELECT id, k FROM (" + backward + ") ORDER BY k LIMIT 10");
                    shapes.add("SELECT id, k FROM (" + backward + ") ORDER BY k LIMIT -10");
                }
                shapes.add("SELECT m.id, s.id, s.v FROM m ASOF JOIN (" + forward + ") s ON (k)");
                shapes.add("SELECT id, k, v FROM (" + forward + ") LATEST ON ts PARTITION BY k ORDER BY k");
                shapes.add("SELECT k, first(id), last(id), first(v), last(v) FROM (" + forward + ") GROUP BY k ORDER BY k");
                shapes.add("SELECT ts, first(id), last(v) FROM (" + forward + ") SAMPLE BY 1h");
                for (int j = 0, n = shapes.size(); j < n; j++) {
                    assertParallelMatchesLegacy(compiler, context, shapes.getQuick(j));
                }
            }
        });
    }

    @Test
    public void testScanRowsSortPublishesNativePagesWithTheScanSnapshot() throws Exception {
        // a sort that keeps scan row ids reads the native pages of the rows it emits with the owner of the scan's
        // snapshot, as the scan's own batches carry it, and copies none of their VARCHAR values: the outer sort, whose
        // input is no scan, copies those of its 3_000 rows. Over explicit reads, which keep no pages, the inner sort copies
        // v too, whose 40-byte values a read-back would read at a cost above their bytes, see
        // IoRetainedRows.LOCATED_MIN_WIDTH, its 5_000 candidates
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, rnd_long() r, rpad(x::VARCHAR, 40, '.')::VARCHAR v FROM long_sequence(5_000))");
            final String sql = "SELECT id, v FROM (SELECT id, r, v FROM t ORDER BY r LIMIT 3_000) ORDER BY id DESC";
            assertBatchMatchesLegacy(sql);
            Assert.assertEquals(columnBytes(engine, "t", "v") / 5_000 * (isExplicitRead() ? 8_000 : 3_000), retainedCopyBytes(sql));
        });
    }

    @Test
    public void testSelectedAndRenamedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x'), ('2024-01-02T00:00:00.000000Z', 2, 'y')");
            assertBatch(
                    "SELECT * FROM t",
                    """
                            ts\ta\ts
                            2024-01-01T00:00:00.000000Z\t1\tx
                            2024-01-02T00:00:00.000000Z\t2\ty
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT s, a, ts FROM t",
                    """
                            s\ta\tts
                            x\t1\t2024-01-01T00:00:00.000000Z
                            y\t2\t2024-01-02T00:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT s AS sym, a, ts AS t2, a AS b FROM t",
                    """
                            sym\ta\tt2\tb
                            x\t1\t2024-01-01T00:00:00.000000Z\t1
                            y\t2\t2024-01-02T00:00:00.000000Z\t2
                            """,
                    "t2"
            );
        });
    }

    @Test
    public void testSleepDefersNestedOpenAndRetiresCancelledTimer() throws Exception {
        assertMemoryLeak(() -> {
            final IntList calls = new IntList();
            final ObjList<Function> args = new ObjList<>();
            args.add(new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    calls.add(1);
                    return calls.size() <= 2 ? 0.02 : 0;
                }
            });
            final IntList indexes = IntList.createWithValues(0);
            final SleepFunctionFactory sleep = new SleepFunctionFactory();
            final BatchSource left = ((BatchSourceProvider) sleep.newInstance(0, args, indexes, configuration, sqlExecutionContext)
                    .getRecordCursorFactory()).newBatchSource(indexes);
            final BatchSource right = ((BatchSourceProvider) sleep.newInstance(0, args, indexes, configuration, sqlExecutionContext)
                    .getRecordCursorFactory()).newBatchSource(indexes);
            setCurrentMicros(1_000);
            try (BatchPipeline pipeline = new BatchPipeline(new BatchUnionAllSource(new ObjList<>(left, right)), new ObjList<>());
                 BatchRecord record = new BatchRecord()) {
                final BatchOpen cancelled = new BatchOpen(sqlExecutionContext);
                pipeline.beginOpen(cancelled);
                Assert.assertTrue(cancelled.isPending());
                Assert.assertEquals(1, calls.size());
                // the open holds the wait of the timer, which registers once its consumer arms it
                Assert.assertEquals(0, engine.getTimerShards().size());
                CairoException.rethrowCleanupFailure(pipeline.release(null));
                cancelled.close();
                Assert.assertFalse(cancelled.isPending());
                Assert.assertEquals(0, engine.getTimerShards().size());

                final BatchOpen reopened = new BatchOpen(sqlExecutionContext);
                pipeline.beginOpen(reopened);
                Assert.assertTrue(reopened.isPending());
                Assert.assertEquals(2, calls.size());
                setCurrentMicros(85_000);
                // without a consumer that parks, the open waits in place for the deadline, then opens the second branch
                reopened.finish();
                Assert.assertFalse(reopened.isPending());
                Assert.assertEquals(0, engine.getTimerShards().size());
                Assert.assertEquals(3, calls.size());
                setCurrentMicros(95_000);
                for (int i = 0; i < 2; i++) {
                    record.of(pipeline.next());
                    Assert.assertEquals(85_000, record.getTimestamp(0));
                }
                Assert.assertNull(pipeline.next());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStreamedWaitingRunningOrdinalsReadEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x, ((x-1)%2)::INT k, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            for (String key : new String[]{"", "PARTITION BY k ", "PARTITION BY (x-1)%2 "}) {
                final int partitions = key.isEmpty() ? 1 : 2;
                for (String frame : new String[]{"ROWS", "RANGE"}) {
                    final String window = " OVER (" + key + "ORDER BY ts " + frame + " UNBOUNDED PRECEDING)";
                    for (String call : new String[]{"first_value($)", "nth_value($,2)"}) {
                        final boolean nth = call.startsWith("nth_value");
                        final String value = nth ? "x::DECIMAL(24,2)" : "x";
                        final String template = "SELECT x," + call + window + " result FROM w LIMIT 6";
                        final StringSink expected = new StringSink();
                        printSql(template.replace("$", value), expected);
                        for (int trigger : new int[]{1, 2, 3, 4, 5, 8}) {
                            final String guarded = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                    + " OR wait_wal_table('waiting')) THEN " + value + " END";
                            final String sql = template.replace("$", guarded);
                            final boolean selected = nth ? trigger > partitions && trigger <= 2 * partitions : trigger <= partitions;
                            execute("INSERT INTO waiting VALUES (" + trigger + ")");
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink actual = new StringSink();
                            final int waits = pollFilterBatches(sql, new IntList(), actual);
                            Assert.assertTrue(sql, waits == 1 || waits == 0 && !selected);
                            TestUtils.assertEquals(sql, expected, actual);
                            Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                            drainWalQueue();
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSubnetColumnComparisons() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table subnets (ip ipv4, s string, v varchar)");
            execute("insert into subnets values ('10.0.0.1','10.0.0.0/8','10.0.0.0/8'), "
                    + "('10.0.0.1','10.0.0.1','10.0.0.1/32'), ('128.0.0.1','0.0.0.0/0','0.0.0.0/0'), "
                    + "(null,'bad/200','bad/200'), (null,null,null)");
            assertBatchMatchesLegacy("select ip<<s, ip<<=s, ip<<v, ip<<=v, s>>ip, v>>ip, "
                    + "s>>=ip, v>>=ip, ip<<'10.0.0.1', ip<<='10.0.0.0/8' from subnets");
            bindVariableService.setStr(0, "0.0.0.0/0");
            assertBatchMatchesLegacy("select ip<<=$1, $1>>ip from subnets");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select ip<<=$1 cover from subnets limit 1")) {
                assertFactory("cover\ntrue\n", factory);
                bindVariableService.setStr(0, "bad/200");
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                bindVariableService.setStr(0, null);
                assertFactory("cover\nfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSupportArrayBindColumnsMatchLegacy() throws Exception {
        // PG defines an array bind with open dimensions at PARSE and binds its value after the compilation, which reads
        // a VARCHAR[] value, a NULL, or a value its text parses into, whatever the element type it declared
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x id, x::varchar v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            final VarcharArrayParser varchars = new VarcharArrayParser();
            try (io.questdb.cairo.arr.DirectArray longs = new io.questdb.cairo.arr.DirectArray()) {
                longs.setType(ColumnType.encodeArrayType(ColumnType.LONG, 2, false));
                longs.setDimLen(0, 2);
                longs.setDimLen(1, 2);
                longs.applyShape();
                longs.putLong(0, Long.MAX_VALUE);
                longs.putLong(1, Numbers.LONG_NULL + 1);
                longs.putLong(2, Numbers.LONG_NULL);
                longs.putLong(3, 0);
                final int weakVarchar = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false);
                final ObjList<TestUtils.LeakProneCode> beforeCompile = new ObjList<>();
                final ObjList<TestUtils.LeakProneCode> afterCompile = new ObjList<>();
                for (String value : new String[]{"{x,NULL,\"\",\"a,b\",❤️,多字节,𝄞z}", "{}", null}) {
                    beforeCompile.add(() -> bindVariableService.define(0, weakVarchar, 0));
                    afterCompile.add(() -> {
                        if (value != null) {
                            varchars.of(value);
                            bindVariableService.setArray(0, varchars);
                        }
                    });
                }
                beforeCompile.add(() -> {
                    varchars.of("{β,NULL,\"\"}");
                    bindVariableService.setArray(0, varchars);
                });
                afterCompile.add(() -> {
                });
                beforeCompile.add(() -> bindVariableService.setArray(0, longs));
                afterCompile.add(() -> {
                });
                for (short elementType : new short[]{ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT,
                        ColumnType.FLOAT, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.UUID}) {
                    beforeCompile.add(() -> bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(elementType, false), 0));
                    afterCompile.add(() -> {
                    });
                    // the text of the bind parses into a DOUBLE[] value
                    beforeCompile.add(() -> bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(elementType, false), 0));
                    afterCompile.add(() -> bindVariableService.setStr(0, "{{1,-2.5},{1e308,0}}"));
                }
                for (String sql : new String[]{
                        "SELECT $1 arr FROM a",
                        "SELECT $1 arr",
                        "SELECT $1 arr, count() c FROM a",
                        "SELECT id % 2 k, $1 arr, count() c FROM a GROUP BY k, arr ORDER BY k",
                        "SELECT DISTINCT $1 arr FROM a",
                        "SELECT first($1) f FROM a",
                        "SELECT id, $1 arr FROM a ORDER BY id DESC",
                        "SELECT id, $1 arr FROM a ORDER BY id DESC LIMIT 2",
                        "SELECT id, $1 arr FROM a LIMIT -2",
                        "SELECT id, $1 arr, row_number() OVER (ORDER BY id DESC) rn FROM a",
                        "SELECT id, $1 arr, sum(id) OVER (PARTITION BY id % 2) s FROM a",
                        "SELECT $1 arr FROM a UNION ALL SELECT $1 FROM a",
                        "SELECT * FROM (SELECT id, $1 arr FROM a) WHERE id > 1",
                        "WITH x AS (SELECT id, $1 arr FROM a) SELECT * FROM x WHERE id < 3",
                        "SELECT * FROM (SELECT id, $1 arr FROM a ORDER BY id DESC LIMIT 2) ORDER BY id",
                        "SELECT x.id, x.arr, y.v FROM (SELECT id, $1 arr FROM a) x JOIN a y ON x.id = y.id",
                        "SELECT y.id, x.arr FROM a y JOIN (SELECT id, $1 arr FROM a) x ON x.id = y.id",
                        "SELECT x.arr, y.id FROM (SELECT id, $1 arr FROM a) x CROSS JOIN a y WHERE y.id = 1",
                        "SELECT x.arr, y.ts FROM (SELECT ts, $1 arr FROM a) x ASOF JOIN a y",
                        "SELECT ts, count() c, $1 arr FROM a SAMPLE BY 2s",
                        "SELECT * FROM (SELECT ts, v, $1 arr FROM a) LATEST ON ts PARTITION BY v",
                        "SELECT id, CASE WHEN id > 1 THEN $1 END arr FROM a ORDER BY id DESC",
                }) {
                    for (int i = 0, n = beforeCompile.size(); i < n; i++) {
                        assertSupportArrayBindMatchesLegacy(sql, beforeCompile.getQuick(i), afterCompile.getQuick(i));
                    }
                }
                // legacy copies these values into a chain of records, which fails for any value but a DOUBLE[] of known
                // dimensions; the value of each row is the value of the bind, as legacy prints it
                for (String[] query : new String[][]{
                        {"SELECT id, arr FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a) ORDER BY id DESC",
                                "id\tarr\n13\t%1$s\n12\t%1$s\n11\t%1$s\n3\t%1$s\n2\t%1$s\n1\t%1$s\n"},
                        {"SELECT id, arr FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a) ORDER BY id LIMIT 4",
                                "id\tarr\n1\t%1$s\n2\t%1$s\n3\t%1$s\n11\t%1$s\n"},
                        {"SELECT id, arr, lag(id) OVER (ORDER BY id) l FROM (SELECT id, $1 arr FROM a UNION ALL SELECT id + 10, $1 FROM a)",
                                "id\tarr\tl\n1\t%1$s\tnull\n2\t%1$s\t1\n3\t%1$s\t2\n11\t%1$s\t3\n12\t%1$s\t11\n13\t%1$s\t12\n"},
                        {"SELECT y.id, x.arr FROM a y LEFT JOIN (SELECT id + 1 id, $1 arr FROM a) x ON x.id = y.id",
                                "id\tarr\n1\tnull\n2\t%1$s\n3\t%1$s\n"}
                }) {
                    for (int i = 0, n = beforeCompile.size(); i < n; i++) {
                        assertSupportArrayBindReturnsValue(query[0], query[1], beforeCompile.getQuick(i), afterCompile.getQuick(i));
                    }
                }
            } finally {
                varchars.close();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testSupportSourceDynamicSymbolMatchesLegacy() throws Exception {
        // a SYMBOL function with a dictionary of its own and no key access keys a GROUP BY, a DISTINCT and a join on its
        // text, as legacy's does, and sorts, aggregates and samples as legacy's, serially and on four workers
        final String[] queries = {
                "SELECT support_dynamic_symbol(s) k, count() c FROM ds GROUP BY k ORDER BY k",
                "SELECT k, count() c FROM (SELECT support_dynamic_symbol(s) k FROM ds) GROUP BY k ORDER BY k",
                "SELECT k, count() c FROM (SELECT support_dynamic_symbol(s) k FROM ds WHERE x > 5) GROUP BY ROLLUP(k) ORDER BY k",
                "SELECT DISTINCT support_dynamic_symbol(s) k FROM ds ORDER BY k",
                "SELECT count(DISTINCT support_dynamic_symbol(s)) c FROM ds",
                "SELECT support_dynamic_symbol(s) k, sum(x) s FROM ds GROUP BY k ORDER BY s DESC, k",
                "SELECT x, support_dynamic_symbol(s) k FROM ds ORDER BY k, x LIMIT 20",
                "SELECT a.x, b.x FROM ds a JOIN ds b ON support_dynamic_symbol(a.s) = support_dynamic_symbol(b.s) WHERE a.x < 30 AND b.x < 30 ORDER BY a.x, b.x",
                "SELECT a.x, b.k FROM ds a JOIN (SELECT support_dynamic_symbol(s) k, x FROM ds) b ON a.s = b.k WHERE a.x < 30 AND b.x < 30 ORDER BY a.x, b.k",
                "SELECT x % 3 k, first(support_dynamic_symbol(s)) f, last(support_dynamic_symbol(s)) l FROM ds GROUP BY k ORDER BY k",
                "SELECT ts, support_dynamic_symbol(s) k, count() c FROM ds SAMPLE BY 1h ORDER BY ts, k",
                "SELECT x % 3 k, support_dynamic_symbol(max(s)) f, count() c FROM ds GROUP BY k ORDER BY k"
        };
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("support-dynamic-symbol", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(SUPPORT_SOURCE_SYMBOLS_TABLE, context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    for (String sql : queries) {
                        assertParallelMatchesLegacy(compiler, context, sql);
                    }
                    // of the texts with the most rows mode() takes the one whose first row comes first, as the keys depend on
                    // the drivers, where legacy takes the one whose key its map has first
                    assertParallelMatchesLegacyOf(compiler, context, "SELECT x % 3 k, mode(support_dynamic_symbol(s)) m FROM ds GROUP BY k ORDER BY k",
                            "SELECT k, m FROM (SELECT k, m, row_number() OVER (PARTITION BY k ORDER BY c DESC, f) n FROM "
                                    + "(SELECT x % 3 k, s::SYMBOL m, count(s) c, min(x) f FROM ds)) WHERE n = 1 ORDER BY k");
                } finally {
                    unregisterSupportSourceFunctions(engine);
                    engine.execute("DROP TABLE ds", context);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testSupportSourceDynamicSymbolReachesOtherDrivers() throws Exception {
        // the dictionary of a SYMBOL function serves one thread, so the rows that hold its keys get those of a dictionary
        // that the drivers of the stages above read while the rows still come
        final String windowJoin = " FROM ds m WINDOW JOIN ds z RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW";
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("support-dynamic-symbol", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(SUPPORT_SOURCE_SYMBOLS_TABLE, context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    assertSymbolReadersMatchLegacy(compiler, context, workers,
                            "SELECT x, first(support_dynamic_symbol(s)) f FROM ds GROUP BY x",
                            "SELECT x % 500 x, last(support_dynamic_symbol(s)) f FROM ds GROUP BY x % 500",
                            "SELECT x, mode(support_dynamic_symbol(s)) f FROM ds GROUP BY x",
                            "SELECT x, first(support_dynamic_symbol(s)) f FROM ds SAMPLE BY 1m",
                            "SELECT m.x, first(support_dynamic_symbol(z.s)) f" + windowJoin,
                            "SELECT x, support_dynamic_symbol(s) f FROM ds LIMIT 15_000",
                            "SELECT x, support_dynamic_symbol(s) f, f || 'a' g FROM ds LIMIT 15_000",
                            "SELECT x, lag(support_dynamic_symbol(s)) OVER (ORDER BY ts) f FROM ds",
                            "SELECT x, s f FROM support_rows('SELECT x, support_dynamic_symbol(s) s FROM ds')",
                            "SELECT x, sy f FROM support_rows('SELECT x, sy FROM ds')");
                    // a window has up to two rows, whose texts differ. Legacy takes the text whose key comes first in its map,
                    // the batch engine, whose keys depend on the drivers, the one that comes first
                    assertSymbolReadersMatchLegacyOf(compiler, context, workers, "SELECT m.x, mode(support_dynamic_symbol(z.s)) f" + windowJoin,
                            "SELECT m.x, first_not_null(support_dynamic_symbol(z.s)) f" + windowJoin);
                } finally {
                    unregisterSupportSourceFunctions(engine);
                    engine.execute("DROP TABLE ds", context);
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testSupportSourceRowIdRequestsComeFromScansOnly() throws Exception {
        // the column purge job is the only caller of the request for a table's row ids, and it reads its log through a
        // filter over a forward scan, whose rows keep their row ids on both engines; an UPDATE reads its target's row ids
        // through its own scan, also behind a join, and a WAL table refuses an UPDATE that reads another table
        assertMemoryLeak(() -> {
            execute("CREATE TABLE purge_log (ts TIMESTAMP, table_name SYMBOL, completed TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL");
            execute("INSERT INTO purge_log SELECT (x * 777_600_000_000L)::TIMESTAMP, 't' || (x % 3), CASE WHEN x % 2 = 0 THEN x::TIMESTAMP END, x"
                    + " FROM long_sequence(50)");
            final TableToken log = engine.verifyTableName("purge_log");
            final String[] rowIds = new String[2];
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (QueryEngine mode : QueryEngine.values()) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = compiler.query().$("SELECT * FROM \"purge_log\" WHERE completed = null")
                            .compile(sqlExecutionContext, log).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(factory.supportsUpdateRowId(log));
                        final StringSink sink = new StringSink();
                        while (cursor.hasNext()) {
                            sink.put(cursor.getRecord().getUpdateRowId()).put(':').put(cursor.getRecord().getLong(3)).put(',');
                        }
                        rowIds[mode.ordinal()] = sink.toString();
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
            Assert.assertEquals(25, rowIds[0].split(",").length);
            Assert.assertEquals(rowIds[0], rowIds[1]);

            execute("CREATE TABLE t AS (SELECT x id, (x % 5)::INT k, 0::LONG v, (x * 60_000_000L)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE ref AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE s AS (SELECT (x % 5)::INT k, x v FROM long_sequence(13))");
            final String join = " SET v = s.v FROM s WHERE {t}.k = s.k AND s.v > 3 AND {t}.id % 3 = 0";
            final long expected = update("UPDATE ref" + join.replace("{t}", "ref"));
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(expected, update("UPDATE t" + join.replace("{t}", "t")));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            Assert.assertTrue(expected > 0);
            // each updated row takes the value of one of the rows it matches, which have distinct values, and no other changes
            for (String table : new String[]{"t", "ref"}) {
                assertQuery("SELECT count() FROM " + table + " t JOIN s ON t.k = s.k AND t.v = s.v WHERE s.v > 3 AND t.id % 3 = 0")
                        .noLeakCheck().expectSize().noRandomAccess().returns("count\n" + expected + "\n");
                assertQuery("SELECT count() FROM " + table + " WHERE v = 0").noLeakCheck().expectSize().noRandomAccess().returns("count\n" + (5_000 - expected) + "\n");
            }

            execute("CREATE TABLE w (id LONG, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            for (String sql : new String[]{
                    "UPDATE w SET v = s.v FROM s WHERE w.k = s.k",
                    "UPDATE w SET v = 1 WHERE k IN (SELECT k FROM s)"
            }) {
                final String[] failures = new String[2];
                for (QueryEngine mode : QueryEngine.values()) {
                    final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(mode);
                    try {
                        failures[mode.ordinal()] = Assert.assertThrows(SqlException.class, () -> update(sql)).getMessage();
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine3);
                    }
                }
                Assert.assertEquals(sql, failures[0], failures[1]);
            }
        });
    }

    @Test
    public void testSupportSourceRowsReadFailingFieldOnlyWhenSelected() throws Exception {
        assertMemoryLeak(() -> {
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            hooks.recordWrapper = base -> new Record() {
                private final Record fields = new Record() {
                    @Override
                    public int getInt(int col) {
                        return 7;
                    }

                    @Override
                    public CharSequence getSymA(int col) {
                        throw CairoException.nonCritical().put("failed nested symbol");
                    }
                };

                @Override
                public Record getRecord(int col) {
                    return fields;
                }
            };
            registerSupportSourceFunctions(engine, hooks);
            final String rows = "support_rows('SELECT x::INT i, NULL::SYMBOL s FROM long_sequence(1)')";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertBatch("SELECT (r).i i FROM " + rows, "i\n7\n", null);
                for (QueryEngine mode : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = select("SELECT r FROM " + rows);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record row = cursor.getRecord().getRecord(0);
                        Assert.assertEquals(7, row.getInt(0));
                        TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> row.getSymA(1)).getFlyweightMessage(), "failed nested symbol");
                    }
                }
                hooks.recordWrapper = base -> new Record() {
                    @Override
                    public Record getRecord(int col) {
                        throw CairoException.nonCritical().put("failed record");
                    }
                };
                for (QueryEngine mode : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = select("SELECT r FROM " + rows);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> cursor.getRecord().getRecord(0)).getFlyweightMessage(), "failed record");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSymbolCastForTableWriterMintsNoKey() throws Exception {
        // legacy's table writer reads the text of a cast to SYMBOL, so the cast builds no dictionary; the batch
        // projection that feeds the writer writes the same text, and a limit the statement passes without the cast
        // holds with it: 30,000 distinct keys would take more than a megabyte of dictionary
        assertMemoryLeak(() -> {
            final String[] casts = {
                    "('k' || x)::symbol", "x::symbol", "(x::double / 7)::symbol", "CAST(x AS FLOAT)::symbol", "x::char::symbol",
                    "x::timestamp::symbol", "x::date::symbol", "('v' || x)::varchar::symbol", "(CASE WHEN x % 3 = 0 THEN NULL ELSE 'n' || x END)::symbol",
                    "(x % 2 = 0)::symbol"
            };
            for (String cast : casts) {
                for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String table = engine == QueryEngine.LEGACY ? "legacy" : "batch";
                    execute("CREATE TABLE " + table + "_insert (k SYMBOL, n LONG)");
                    execute("CREATE TABLE " + table + "_random (k SYMBOL, r LONG)");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(engine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
                    try {
                        execute("INSERT INTO " + table + "_insert SELECT " + cast + ", x FROM long_sequence(30_000)");
                        execute("INSERT INTO " + table + "_insert SELECT " + cast + ", x FROM long_sequence(30_000) WHERE x % 7 = 0 LIMIT 100");
                        execute("CREATE TABLE " + table + "_ctas AS (SELECT " + cast + " k, x n FROM long_sequence(30_000))");
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        // a random value makes the projection memoize its values, which reads the cast's keys
                        execute("INSERT INTO " + table + "_random SELECT " + cast + ", rnd_long() FROM long_sequence(3_000)");
                        // consumers of the keys below the writer: the cast keeps its dictionary
                        execute("INSERT INTO " + table + "_insert SELECT k, n FROM (SELECT " + cast + " k, x n FROM long_sequence(3_000)) ORDER BY k, n");
                        execute("INSERT INTO " + table + "_insert SELECT k, count() FROM (SELECT " + cast + " k FROM long_sequence(3_000)) ORDER BY k");
                        execute("INSERT INTO " + table + "_insert SELECT " + cast + ", x FROM long_sequence(10) UNION ALL SELECT " + cast + ", -x FROM long_sequence(5)");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                assertQuery("SELECT type FROM table_columns('batch_ctas') WHERE \"column\" = 'k'")
                        .noRandomAccess()
                        .returns("type\nSYMBOL\n");
                assertSqlCursors("SELECT k FROM legacy_random", "SELECT k FROM batch_random");
                execute("DROP TABLE legacy_random");
                execute("DROP TABLE batch_random");
                for (String table : new String[]{"insert", "ctas"}) {
                    assertSqlCursors("SELECT k, n FROM legacy_" + table, "SELECT k, n FROM batch_" + table);
                    assertSqlCursors("SELECT count_distinct(k) c FROM legacy_" + table, "SELECT count_distinct(k) c FROM batch_" + table);
                    execute("DROP TABLE legacy_" + table);
                    execute("DROP TABLE batch_" + table);
                }
            }
        });
    }

    @Test
    public void testSymbolComparisonRebindsAfterSameCardinalityReplacement() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table symbols (id int, a symbol, b symbol)");
            execute("insert into symbols values (1,'a','b'), (2,'b','a'), (3,'a','a'), (4,null,null)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select id, a = b eq, a != b ne, a in ('c', 'missing') hit from symbols")) {
                assertFactory("id\teq\tne\thit\n1\tfalse\ttrue\tfalse\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\tfalse\n4\ttrue\tfalse\tfalse\n", factory);
                execute("truncate table symbols");
                execute("insert into symbols values (1,'c','a'), (2,'a','c'), (3,'c','c'), (4,null,null)");
                assertFactory("id\teq\tne\thit\n1\tfalse\ttrue\ttrue\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\ttrue\n4\ttrue\tfalse\tfalse\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolCursorAndGeohashMembership() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE membership (k SYMBOL INDEX, v VARCHAR, g GEOHASH(4c), p GEOHASH(1c))");
            execute("INSERT INTO membership VALUES ('猫','x',#dr72,#d),('x','猫',#sp96,#d),(null,null,null,null)");
            for (String list : new String[]{"SELECT v FROM membership", "SELECT k FROM membership", "SELECT null", "SELECT v FROM membership WHERE 1=2"}) {
                assertBatchMatchesLegacy("SELECT k IN (" + list + "),cast(v as symbol) IN (" + list + ") FROM membership");
            }
            assertBatchMatchesLegacy("SELECT g WITHIN (#dr,#sp),g WITHIN (p,#dr),#dr72 WITHIN (p) FROM membership");
            final String query = "SELECT k IN ('new','猫'),k IN (SELECT v FROM membership) FROM membership";
            try (RecordCursorFactory legacy = select(query)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query)) {
                    Assert.assertEquals(outcome(legacy), outcome(batch));
                    execute("INSERT INTO membership VALUES ('new','new',#dr72,#d)");
                    Assert.assertEquals(outcome(legacy), outcome(batch));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyKeepsItsKeysWhenTranslationFails() throws Exception {
        assertMemoryLeak(() -> {
            // 50 stored values of 16 KiB each: a copy that keeps their keys fits the limit, translating them does not
            execute("CREATE TABLE wide AS (SELECT lpad((x % 50)::string, 8_000, 'z')::symbol s FROM long_sequence(3_000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory stored = select("SELECT s FROM wide");
                 RecordCursorFactory computed = select("SELECT ('c' || x)::symbol s FROM long_sequence(3)");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                owned.open(tracker);
                final BatchCopier copier = new BatchCopier(stored.getMetadata());
                try (RecordCursor cursor = stored.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    while (batch.ensureRows()) {
                        batch.copyTo(copier, 0, batch.remaining(), owned);
                        batch.skip(batch.remaining());
                    }
                }
                final SymbolTable kept = owned.getColumn(0).getSymbolTable();
                final long used = tracker.getUsed();
                for (int attempt = 0; attempt < 2; attempt++) {
                    try (RecordCursor cursor = computed.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(batch.ensureRows());
                        Assert.assertTrue(Assert.assertThrows(CairoException.class, () -> batch.copyTo(copier, 0, batch.remaining(), owned)).isOutOfMemory());
                    }
                    // the copy keeps its rows, their keys and the dictionary it kept, and frees what the translation took
                    Assert.assertEquals(3_000, owned.getRowCount());
                    Assert.assertSame(kept, owned.getColumn(0).getSymbolTable());
                    Assert.assertEquals(used, tracker.getUsed());
                }
                record.of(owned);
                for (int row = 0; row < 3_000; row++) {
                    record.setRow(row);
                    final String value = Long.toString((row + 1) % 50);
                    TestUtils.assertEquals("z".repeat(8_000 - value.length()) + value, record.getSymA(0));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyKeepsTheStoredDictionary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stored AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE 's' || (x % 50) END::symbol s FROM long_sequence(5_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s FROM stored");
                 RecordCursorFactory computed = select("SELECT ('c' || x)::symbol s FROM long_sequence(3)");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord();
                 TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                owned.open(tracker);
                final BatchCopier copier = new BatchCopier(factory.getMetadata());
                SymbolTable dictionary = null;
                int batches = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    while (batch.ensureRows()) {
                        final int count = batch.remaining();
                        if (dictionary == null) {
                            dictionary = batch.getSymbolTable(0);
                            // the keys pass through without a translation: copying a batch allocates nothing once warm
                            for (int i = 0; i < 10; i++) {
                                batch.copyTo(copier, 0, count, owned);
                            }
                            final long threadId = Thread.currentThread().threadId();
                            // the VM allocates a String of its own in one of many calls, so the round with the least counts
                            long allocated = Long.MAX_VALUE;
                            for (int round = 0; round < 5; round++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                for (int i = 0; i < 200; i++) {
                                    batch.copyTo(copier, 0, count, owned);
                                }
                                allocated = Math.min(allocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                            Assert.assertEquals(0, allocated);
                            copier.clear(owned);
                        }
                        Assert.assertSame(dictionary, batch.getSymbolTable(0));
                        batch.copyTo(copier, 0, count, owned);
                        batch.skip(count);
                        batches++;
                    }
                }
                Assert.assertTrue(batches > 1);
                // the copy keeps the keys and the table's dictionary, which outlives the cursor; it charges only the keys
                Assert.assertSame(dictionary, owned.getColumn(0).getSymbolTable());
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                execute("INSERT INTO stored SELECT 'late' || x FROM long_sequence(10)");
                record.of(owned);
                for (int row = 0; row < 5_000; row++) {
                    record.setRow(row);
                    final long x = row + 1;
                    TestUtils.assertEquals(x % 4 == 0 ? null : "s" + (x % 50), record.getSymA(0));
                }
                // rows of another dictionary make the copy translate every row into a dictionary of its own
                try (RecordCursor cursor = computed.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    batch.copyTo(copier, 0, batch.remaining(), owned);
                }
                Assert.assertNotSame(dictionary, owned.getColumn(0).getSymbolTable());
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                record.of(owned);
                for (int row = 0; row < 5_003; row++) {
                    record.setRow(row);
                    final long x = row + 1;
                    TestUtils.assertEquals(row >= 5_000 ? "c" + (row - 4_999) : x % 4 == 0 ? null : "s" + (x % 50), record.getSymA(0));
                }
                // 50 distinct stored values and three computed ones, NULL keyed apart
                final SymbolTable translated = owned.getColumn(0).getSymbolTable();
                Assert.assertNotNull(translated.valueOf(52));
                Assert.assertNull(translated.valueOf(53));
                copier.clear(owned);
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolOwnedCopyTranslatesEachKeyOncePerAppend() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            final BatchCopier copier = new BatchCopier(metadata);
            final int[] lookups = {0};
            // a dictionary that lives only as long as its execution, which an owned copy translates
            final SymbolTable source = new SymbolTable() {
                @Override
                public CharSequence valueBOf(int key) {
                    return valueOf(key);
                }

                @Override
                public CharSequence valueOf(int key) {
                    lookups[0]++;
                    return "v" + key;
                }
            };
            final IntConstant[] keys = {new IntConstant(2), new IntConstant(1), new IntConstant(0), new IntConstant(Numbers.INT_NULL)};
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView input = new BatchView(1);
                 BatchView owned = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                final ColumnBuffer buffer = input.getBuffer(0, ColumnType.SYMBOL);
                for (int row = 0; row < 10_000; row++) {
                    buffer.append(keys[row % 4], null);
                }
                buffer.publish(input.getColumn(0), source);
                input.setRowCount(10_000);
                owned.open(tracker);
                copier.append(input, 0, 10_000, owned);
                Assert.assertEquals(3, lookups[0]);
                // a cached cursor can reuse its dictionary object with other keys, so each append translates anew
                copier.append(input, 0, 10_000, owned);
                Assert.assertEquals(6, lookups[0]);
                Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                record.of(owned);
                for (int row = 0; row < 20_000; row++) {
                    record.setRow(row);
                    TestUtils.assertEquals(row % 4 == 3 ? null : "v" + (2 - row % 4), record.getSymA(0));
                }
                // the copy's dictionary holds the three values in the order the rows bring them
                final SymbolTable translated = owned.getColumn(0).getSymbolTable();
                TestUtils.assertEquals("v2", translated.valueOf(0));
                TestUtils.assertEquals("v0", translated.valueOf(2));
                Assert.assertNull(translated.valueOf(3));
            }
            Assert.assertEquals(6, lookups[0]);
        });
    }

    @Test
    public void testSymbolRowsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sa AS (SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE 'a' || (x % 300) END::symbol s, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE 'b' || (x % 11) END::symbol t, x v, (x * 1_000_000)::timestamp ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE sb AS (SELECT CASE WHEN x % 3 = 0 THEN NULL ELSE 'a' || (x % 17) END::symbol s, x w FROM long_sequence(400))");
            execute("CREATE TABLE gaps (ts TIMESTAMP, s SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO gaps SELECT (x * 7_200_000_000)::timestamp, CASE WHEN x % 6 = 0 THEN NULL ELSE 'g' || (x % 400) END, x FROM long_sequence(3_000)");
            for (String sql : new String[]{
                    "SELECT s FROM sa UNION SELECT s FROM sb",
                    "SELECT s FROM sa UNION ALL SELECT s FROM sb",
                    "SELECT s, count() c FROM (SELECT s FROM sa UNION ALL SELECT s FROM sb) ORDER BY s",
                    "SELECT CASE WHEN v % 2 = 0 THEN s ELSE t END k FROM sa",
                    "SELECT coalesce(s, t) k, count() c FROM sa ORDER BY k",
                    "SELECT (s || '-' || t)::symbol k, count() c FROM sa ORDER BY k",
                    "SELECT s::string::symbol k, sum(v) FROM sa ORDER BY k",
                    "SELECT (v % 13)::symbol k, max(v) FROM sa ORDER BY k",
                    "SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL('none')",
                    "SELECT ts, first(s) s, sum(v) v FROM gaps SAMPLE BY 1h FILL('none', PREV)",
                    "SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, first(s) s FROM gaps SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, s, first(v) v FROM gaps WHERE ts < '1970-01-10' SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, first((s || 'x')::symbol) s FROM gaps SAMPLE BY 1h FILL('none')",
                    "SELECT sa.s, sb.w FROM sa JOIN sb ON sa.s = sb.s ORDER BY sa.v, sb.w",
                    "SELECT sa.v, sb.s FROM sa LEFT JOIN sb ON sa.s = sb.s ORDER BY sa.v, sb.w",
                    "SELECT sa.v, sb.w FROM sa JOIN sb ON sa.t = sb.s ORDER BY sa.v, sb.w",
                    "SELECT sa.v FROM sa WHERE s IN (SELECT s FROM sb) ORDER BY v",
            }) {
                assertSetRowsMatchLegacy(sql);
            }
        });
    }

    @Test
    public void testSymbolsReadAsStrings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, v VARCHAR, i INT, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('abc', 'x', 1, NULL, '2024-01-01'), (NULL, NULL, 2, NULL, '2024-01-02')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (
                        RecordCursorFactory factory = select("SELECT s, v, i, b FROM t");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("abc", record.getStrA(0));
                    TestUtils.assertEquals("abc", record.getStrB(0));
                    Assert.assertEquals(3, record.getStrLen(0));
                    TestUtils.assertEquals("x", record.getStrA(1));
                    Assert.assertEquals(1, record.getStrLen(1));
                    TestUtils.assertEquals("abc", record.getVarcharB(0));
                    assertUnreadable(() -> record.getStrA(3), "column cannot be read as STRING [index=3]");
                    assertUnreadable(() -> record.getStrLen(2), "column cannot be read as STRING [index=2]");
                    assertUnreadable(() -> record.getVarcharA(2), "column cannot be read as VARCHAR [index=2]");
                    assertUnreadable(() -> record.getVarcharB(3), "column cannot be read as VARCHAR [index=3]");
                    assertUnreadable(() -> record.getBin(1), "column cannot be read as BINARY [index=1]");
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertNull(record.getStrA(0));
                    Assert.assertNull(record.getStrB(0));
                    Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                try (
                        RecordCursorFactory factory = select("SELECT s, count() c FROM t ORDER BY s");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertNull(record.getStrA(0));
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("abc", record.getStrA(0));
                    Assert.assertEquals(3, record.getStrLen(0));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableAliasOpenFailureReleasesSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, y INT)");
            execute("INSERT INTO t VALUES (1, 10)");
            final AtomicBoolean deny = new AtomicBoolean();
            final RuntimeException failure = new RuntimeException("denied second alias");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(new AllowAllSecurityContext() {
                    @Override
                    public void authorizeSelect(TableToken tableToken, ObjList<CharSequence> columns) {
                        if (deny.get() && columns.contains("y")) {
                            Assert.assertTrue(engine.getBusyReaderCount() > 0);
                            throw failure;
                        }
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT a.x v FROM t a UNION ALL SELECT b.y v FROM t b", context)) {
                    deny.set(true);
                    Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, () -> factory.getCursor(context)));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    deny.set(false);
                    execute("INSERT INTO t VALUES (2, 20)");
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink rows = new StringSink();
                        println(factory.getMetadata(), cursor, rows);
                        TestUtils.assertEquals("v\n1\n2\n10\n20\n", rows);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test
    public void testTableAliasSnapshotSymbolDictionary() throws Exception {
        assertTableSnapshot(
                "SELECT a.s v FROM t a UNION ALL SELECT b.s v FROM t b",
                "v\nold\nold\n",
                "v\nold\nnew\nold\nnew\n"
        );
    }

    @Test
    public void testTableAliasesRetainCallerSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1)");
            try (
                    TableReader pinned = engine.getReader("t");
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            return engine.getReaderAtTxn(pinned, this);
                        }
                    }
            ) {
                engine.detachReader(pinned);
                try {
                    context.with(sqlExecutionContext.getSecurityContext());
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select("SELECT a.x FROM t a UNION ALL SELECT b.x FROM t b", context)) {
                        execute("INSERT INTO t VALUES (2)");
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink rows = new StringSink();
                            println(factory.getMetadata(), cursor, rows);
                            TestUtils.assertEquals("x\n1\n1\n", rows);
                        }
                        Assert.assertEquals(1, engine.getBusyReaderCount());
                        try (TableReader reuse = engine.getReaderAtTxn(pinned, context)) {
                            Assert.assertSame(pinned, reuse);
                        }
                    }
                } finally {
                    engine.attachReader(pinned);
                }
            }
        });
    }

    @Test
    public void testTableAliasesSharePartitionMappings() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x long, y long) timestamp(ts) partition by day bypass wal");
            execute("insert into t values ('2026-01-01', 1, 11), ('2026-01-02', 2, 22), ('2026-01-03', 3, 33)");
            execute("alter table t convert partition to parquet list '2026-01-02'");
            final IntList opened = new IntList();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("select a.x from t a union all select b.y from t b", context)) {
                    engine.releaseInactive();
                    engine.setReaderListener((token, partition) -> opened.add(partition));
                    for (int pass = 0; pass < 2; pass++) {
                        opened.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertEquals(1, engine.getBusyReaderCount());
                            final StringSink rows = new StringSink();
                            println(factory.getMetadata(), cursor, rows);
                            TestUtils.assertEquals("x\n1\n2\n3\n11\n22\n33\n", rows);
                            // explicit reads open no partition of the reader; warm pooled readers keep partitions open across passes
                            TestUtils.assertEquals(isExplicitRead() || pass > 0 ? "[]" : "[0,1,2]", opened.toString());
                        }
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                } finally {
                    engine.setReaderListener(null);
                }
            }
        });
    }

    @Test
    public void testTableParquetPruningWithParallelDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x::INT, timestamp_sequence(0, 1) FROM long_sequence(20000)", context);
            engine.execute("INSERT INTO t VALUES (42, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT v, ts FROM t WHERE v BETWEEN 41 AND 12000 ORDER BY ts DESC";
            assertParallelMatchesLegacy(compiler, context, sql);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                Assert.assertEquals(11961, count(factory, context));
                Assert.assertEquals(8, ParquetRowGroupFilter.getRowGroupsSkipped());
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableParquetPushdownReleasesReaderAfterBindFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('1970-01-01', 1), ('1970-01-02', 2)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            bindVariableService.setInt(0, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v FROM t WHERE v = $1")) {
                bindVariableService.clear();
                Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
                bindVariableService.setInt(0, 1);
                Assert.assertEquals(1, count(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableSourceSubqueryBelongsToThePlan() throws Exception {
        // the plan holds the plan of a sub-query that an argument of a table function reads, which EXPLAIN shows and each
        // execution builds, also one that runs while another is open
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (v LONG)");
            execute("INSERT INTO d VALUES (3), (4)");
            final String sql = "SELECT x FROM long_sequence(CASE WHEN (SELECT max(v) > 5 FROM d) THEN 3 ELSE 4 END)";
            assertExplain(sql, """
                    -----------------------------------------------------
                    | Id | Operation          | Table         | Workers |
                    -----------------------------------------------------
                    |  0 | Function Scan      | long_sequence |       1 |
                    |  1 | └─Subquery #1      |               |       1 |
                    |  2 |   └─Projection     |               |       1 |
                    |  3 |     └─Group By     |               |       1 |
                    |  4 |       └─Table Scan | d             |       1 |
                    -----------------------------------------------------
                    
                      0 - count: case((subquery #1), 3, 4)
                      2 - columns: [max > 5 AS column]
                      3 - values: [max(v)]
                    """);
            assertBatchMatchesLegacy(sql);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    assertFactory("x\n1\n2\n3\n4\n", factory);
                }
                execute("INSERT INTO d VALUES (6)");
                assertFactory("x\n1\n2\n3\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableSourceSubqueryRebindsAfterCardinalityFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table bounds (x long)");
            execute("insert into bounds values(1)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x from long_sequence("
                    + "case when not (select x = 1 from bounds) then 3 else 4 end)")) {
                Assert.assertEquals(4, count(factory, sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("insert into bounds values(2)");
                final SqlException failure = Assert.assertThrows(SqlException.class, () -> factory.getCursor(sqlExecutionContext));
                TestUtils.assertContains(failure.getFlyweightMessage(), "scalar sub-query returned more than one row");
                Assert.assertEquals(0, engine.getBusyReaderCount());
                execute("truncate table bounds");
                execute("insert into bounds values(2)");
                Assert.assertEquals(3, count(factory, sqlExecutionContext));
                Assert.assertEquals(0, engine.getBusyReaderCount());
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testTextArrayColumns() throws Exception {
        assertMemoryLeak(() -> {
            assertBatchMatchesLegacy("SELECT current_schemas(true) s, x FROM long_sequence(3)");
            assertBatchMatchesLegacy("SELECT current_schemas(false) s, x FROM long_sequence(5_000) WHERE x % 1_000 = 0");
            assertBatchMatchesLegacy("SELECT current_schemas(true) s FROM long_sequence(3) LIMIT 2");
            assertBatchMatchesLegacy("SELECT current_schemas(true) s, x FROM long_sequence(3) ORDER BY x DESC");
            assertBatchMatchesLegacy("SELECT current_schemas(true) s, x FROM long_sequence(3) UNION ALL SELECT current_schemas(false), x FROM long_sequence(2)");
        });
    }

    @Test
    public void testTimestampMembershipColumnLists() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE membership_ts (t TIMESTAMP, n TIMESTAMP_NS, l TIMESTAMP, h TIMESTAMP, s STRING, v VARCHAR)");
            execute("INSERT INTO membership_ts VALUES (0,1,-1,1,'1970-01-01','1970-01-01'),"
                    + "(1,1000,0,1,'bad','bad'),(null,null,null,null,null,null)");
            for (String items : new String[]{"l,h,n", "s", "v", "'1970-01-01'", "'1970-01-01','1970-01-02'", "interval(l,h)", "today()", "$1,'1970-01-02'"}) {
                bindVariableService.setStr(0, "1970-01-01");
                assertBatchMatchesLegacy("SELECT t IN (" + items + "),n NOT IN (" + items + ") FROM membership_ts");
            }
        });
    }

    @Test
    public void testTimestampPartColumnInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (id int, us timestamp, ns timestamp_ns, dt date, s string, v varchar, k symbol)");
            execute("insert into t values (1,'2024-02-29T03:04:05.123456Z','2024-02-29T03:04:05.123456789Z',"
                    + "'2024-02-29','1969-12-31T23:59:59.123456789Z','2001-02-28','2024-02-29'),"
                    + "(2,null,null,null,null,null,null)");
            assertBatch("select day(us) d, month(ns) m, year(dt) y, hour(us) h, minute(ns) mi, second(us) sec, "
                            + "millis(ns) ms, micros(ns) us, nanos(ns) ns, is_leap_year(us) leap, is_end_of_month(ns) eom "
                            + "from t where id = 1",
                    "d\tm\ty\th\tmi\tsec\tms\tus\tns\tleap\teom\n29\t2\t2024\t3\t4\t5\t123\t456\t789\ttrue\ttrue\n", null);
            assertBatch("select year(s) y, nanos(s) ns, day(v) d, is_end_of_month(k) eom from t where id=1",
                    "y\tns\td\teom\n1969\t789\t28\ttrue\n", null);
            assertBatchMatchesLegacy("select day_of_week(us), day_of_week_sunday_first(ns), days_in_month(us), "
                    + "week_of_year(ns), nanos(us), is_leap_year(dt), is_end_of_month(us) from t");
            execute("create table parts as (select x, (x*1_000_000_001L)::timestamp_ns ts from long_sequence(4103))");
            assertBatchMatchesLegacy("select sum(nanos(ts)), max(second(ts)), min(week_of_year(ts)) from parts where x % 7 = 0");
        });
    }

    @Test
    public void testTouchFaultsInScanFrames() throws Exception {
        assertMemoryLeak(() -> {
            // each column of each partition holds less than a page
            execute("CREATE TABLE u (ts TIMESTAMP, a INT, v STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u VALUES ('2024-01-01T01:00:00.000000Z', 1, 'x'), ('2024-01-02T01:00:00.000000Z', NULL, NULL), ('2024-01-03T01:00:00.000000Z', 3, 'zz')");
            assertBatchMatchesLegacy("SELECT touch(SELECT * FROM u)");
            assertBatch("SELECT touch(SELECT * FROM u)", "touch\n{\"data_pages\": 9, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT a FROM u)", "touch\n{\"data_pages\": 3, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT * FROM u WHERE ts IN '2024-01-02')", "touch\n{\"data_pages\": 3, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            assertBatch("SELECT touch(SELECT * FROM u WHERE ts > '2024-02-01')", "touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", null);
            // an index adds its key and value pages
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00.000000Z', 'a'), ('2024-01-02T01:00:00.000000Z', 'b')");
            assertBatchMatchesLegacy("SELECT touch(SELECT * FROM t)");
            assertBatchMatchesLegacy("SELECT a, touch(SELECT s FROM t WHERE ts IN '2024-01-01') FROM u");
            // rows a filter or a computed column makes are not those of frames
            assertBatchFailsLikeLegacy("SELECT touch(SELECT * FROM u WHERE a > 1)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFailsLikeLegacy("SELECT touch(SELECT a + 1 FROM u)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFailsLikeLegacy("SELECT touch(SELECT * FROM u ORDER BY a)", "query does not support framing execution and cannot be pre-touched");
            assertBatchFailsLikeLegacy("SELECT touch(SELECT * FROM long_sequence(3))", "query does not support framing execution and cannot be pre-touched");
            // the table changes between executions of one factory
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM u)")) {
                assertFactory("touch\n{\"data_pages\": 9, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                execute("INSERT INTO u VALUES ('2024-01-04T01:00:00.000000Z', 4, 'w')");
                assertFactory("touch\n{\"data_pages\": 12, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTouchReadsItsBoundsAgain() throws Exception {
        // both bounds read one sub-query, whose value the execution shares: it ends with the frames
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (ts TIMESTAMP)");
            execute("INSERT INTO u VALUES ('2024-01-01')");
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00.000000Z', 1), ('2024-01-02T01:00:00.000000Z', 2), ('2024-01-05T01:00:00.000000Z', 3)");
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM t WHERE ts >= (SELECT max(ts) FROM u) AND ts < (SELECT dateadd('d', 2, max(ts)) FROM u))")) {
                    assertFactory("touch\n{\"data_pages\": 4, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-04')");
                    assertFactory("touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-07')");
                    assertFactory("touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                }
                // both lower and upper bounds share one scalar sub-query via CSE
                execute("TRUNCATE TABLE u");
                execute("INSERT INTO u VALUES ('2024-01-02T01:00:00.000000Z')");
                try (RecordCursorFactory factory = select("SELECT touch(SELECT * FROM t WHERE ts >= (SELECT max(ts) FROM u) AND ts <= (SELECT max(ts) FROM u))")) {
                    assertFactory("touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                    execute("INSERT INTO u VALUES ('2024-01-07T01:00:00.000000Z')");
                    assertFactory("touch\n{\"data_pages\": 0, \"index_key_pages\":0, \"index_values_pages\": 0}\n", factory);
                }
            });
        });
    }

    @Test
    public void testTypedColumnEqualities() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table typed_eq (g geohash(10b), h geohash(10b), gs string, u uuid, us string, n long256, "
                    + "k symbol, ks symbol, t timestamp, x long)");
            execute("insert into typed_eq values (#sp,#sp,'sp','123e4567-e89b-12d3-a456-426614174000',"
                    + "'123e4567-e89b-12d3-a456-426614174000',cast('0x0102' as long256),'42','2024-01-01','2024-01-01',42), "
                    + "(#u4,#sp,'!',null,'bad',null,'042','2024-01-02','2024-01-01',42), "
                    + "(null,null,null,null,null,null,null,null,null,null)");
            for (String op : new String[]{"=", "!=", "<>"}) {
                assertBatchMatchesLegacy("select g" + op + "h,g" + op + "gs,u" + op + "us,us" + op + "u,n" + op + "'0x0102',"
                        + "gs" + op + "g,'0x0102'" + op + "n,k" + op + "x,x" + op + "k,ks" + op + "t,t" + op + "ks,"
                        + "gs" + op + "x::char,k" + op + "x::char,x::char" + op + "k,"
                        + "interval(t,t)" + op + "interval(t,'2024-01-01') from typed_eq");
            }
            bindVariableService.setStr(0, "bad");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select u=$1 same from typed_eq")) {
                assertFactory("same\nfalse\nfalse\nfalse\n", factory);
                bindVariableService.setStr(0, null);
                assertFactory("same\nfalse\ntrue\ntrue\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnnestUnusedJsonColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000) + "\"},{\"x\":3,\"s\":\"last\"}]')");
            final String from = " FROM r, UNNEST(r.j COLUMNS(x INT, s VARCHAR)) u";
            assertJoinMatchesLegacy("SELECT u.x" + from);
            assertJoinMatchesLegacy("SELECT count()" + from);
            assertJoinMatchesLegacy("SELECT u.s" + from + " WHERE u.x <> 2");
            assertJoinMatchesLegacy("SELECT u.s" + from + " LIMIT 1");
            assertJoinMatchesLegacy("SELECT CASE WHEN u.x <> 2 THEN u.s END" + from);
        });
    }

    @Test
    public void testUpdateRandomPredicateAndAssignments() throws Exception {
        final int rows = 2_057;
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("update-random", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                for (QueryEngine mode : QueryEngine.values()) {
                    context.setQueryEngine(mode);
                    for (boolean parallelFilter : new boolean[]{false, true}) {
                        context.setParallelFilterEnabled(parallelFilter);
                        engine.execute("CREATE TABLE t AS (SELECT x id, 0 a, 0.0 b, timestamp_sequence(0, 60_000_000L) ts "
                                + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
                        try {
                            final Rnd expected = new Rnd(9_123_432, 12_170_139);
                            context.setRandom(new Rnd(9_123_432, 12_170_139));
                            final long updated = engine.update("UPDATE t SET a = rnd_int(), b = rnd_double() WHERE rnd_boolean()", context);
                            // the predicate draws for all rows of a partition before the assignments do in the batch engine
                            final int drawnRows = mode == QueryEngine.BATCH ? 60 : 1;
                            final boolean[] isMatched = new boolean[drawnRows];
                            long matches = 0;
                            try (RecordCursorFactory factory = engine.select("SELECT id, a, b FROM t", context);
                                 RecordCursor cursor = factory.getCursor(context)) {
                                final Record record = cursor.getRecord();
                                for (int id = 1; id <= rows; id++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(id, record.getLong(0));
                                    final int drawn = (id - 1) % drawnRows;
                                    for (int i = 0; drawn == 0 && i < Math.min(drawnRows, rows - id + 1); i++) {
                                        isMatched[i] = expected.nextBoolean();
                                    }
                                    if (isMatched[drawn]) {
                                        Assert.assertEquals(expected.nextInt(), record.getInt(1));
                                        Assert.assertEquals(expected.nextDouble(), record.getDouble(2), 0);
                                        matches++;
                                    } else {
                                        Assert.assertEquals(0, record.getInt(1));
                                        Assert.assertEquals(0.0, record.getDouble(2), 0);
                                    }
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertEquals(matches, updated);
                        } finally {
                            context.setRandom(null);
                            engine.execute("DROP TABLE t", context);
                        }
                    }
                }
            }, configuration, LOG));
        }
    }

    @Test
    public void testUpdateRejectsRowIdsFromAnOlderPartitionLayout() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v int) timestamp(ts) partition by day bypass wal");
            execute("insert into t values ('2024-01-02', 22)");
            try (
                    TableReader pinned = engine.getReader("t");
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            return engine.getReaderAtTxn(pinned, this);
                        }
                    }
            ) {
                engine.detachReader(pinned);
                try {
                    execute("insert into t values ('2024-01-01', 11)");
                    context.with(sqlExecutionContext.getSecurityContext());
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery query = compiler.compile("update t set v = 99 where v = 22", context);
                        try (UpdateOperation op = query.getUpdateOperation(); OperationFuture future = query.execute(null)) {
                            future.await();
                            Assert.fail("updated rows from a stale snapshot");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "update target snapshot changed");
                        }
                    }
                } finally {
                    engine.attachReader(pinned);
                }
            }
            assertQuery("select v from t").expectSize().noLeakCheck().returns("v\n11\n22\n");
        });
    }

    @Test
    public void testUpdateWithParallelScanAndIndex() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 3)::STRING::SYMBOL s, x v, "
                    + "timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(150_000)), INDEX(s) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(25_000, engine.update("UPDATE t SET v = -id WHERE s = '1' AND id % 2 = 0", context));
            } finally {
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(0, count(compiler, context,
                    "SELECT id FROM t WHERE v != CASE WHEN id % 3 = 1 AND id % 2 = 0 THEN -id ELSE id END"));
        });
    }

    @Test
    public void testWideCastColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wide_cast (s string, v varchar, k symbol, l long, b boolean, y byte, h short, c char, i int, f float, d double,"
                    + " dt date, t timestamp, u uuid, w long256, g geohash(8c), ip ipv4)");
            execute("insert into wide_cast values ('0x1','0x21','0xff',17,true,-2,3,'7',7,2.25,-3.5,1,100,"
                    + "'12345678-1234-5678-9abc-123456789abc','0x10000000000000005','u4pruydq','128.0.0.1'),"
                    + "(null,null,null,null,false,0,0,null,null,null,null,null,null,null,null,null,null)");
            assertBatchMatchesLegacy("select b::long256,y::long256,h::long256,i::long256,l::long256,f::long256,d::long256,"
                    + "dt::long256,t::long256,s::long256,v::long256,k::long256 from wide_cast");
            assertBatchMatchesLegacy("select w::boolean,w::byte,w::short,w::char,w::int,w::long,w::float4,w::double,w::date,w::timestamp,"
                    + "w::string,w::varchar,ip::int,i::ipv4 from wide_cast");
            assertBatchMatchesLegacy("select u::string,u::varchar,(u::varchar)::uuid,(u::string)::uuid,((l::long256)::string)::long256 from wide_cast");
            assertBatchMatchesLegacy("select l::geohash(2b),l::geohash(15b),l::geohash(25b),l::geohash(40b),"
                    + "g::geohash(6b),g::geohash(2c),g::geohash(5c),g::geohash(7c),g::string,g::varchar,"
                    + "(g::varchar)::geohash(3c),(g::string)::geohash(3c),s::geohash(2c) from wide_cast");
            assertBatchMatchesLegacy("select u from wide_cast where (u::varchar)::uuid=u and w::long=5");
            assertBatchMatchesLegacy("select s::uuid,v::uuid from wide_cast");
            assertBatchFailsLikeLegacy("select g::geohash(9c) from wide_cast", "cannot narrow");
            execute("insert into wide_cast (s,v,w) values ('12345678-1234-5678-9abc-123456789abZ','z2345678-1234-5678-9abc-123456789abc','0x10000000000000001')");
            assertBatchMatchesLegacy("select s::uuid,v::uuid,w::string,length(w::varchar) from wide_cast");
            assertBatchMatchesLegacy("select to_uuid(l,i),to_long128(i,l),to_long256(i,l,h,y),w+to_long256(i,l,h,y) from wide_cast");
            assertBatchMatchesLegacy("select to_uuid(i,l)::varchar,(w+w)::long,to_long256(l,l,l,l)=w from wide_cast");
            assertBatchMatchesLegacy("select make_geohash(d,f,5),make_geohash(d,f,13),make_geohash(d,f,25),make_geohash(d,f,53)"
                    + " from wide_cast");
            assertBatchMatchesLegacy("select make_geohash(180.01,f,8),make_geohash(d,91,12) from wide_cast");
            assertBatchMatchesLegacy("select interval(t,t)::string,interval(t::timestamp_ns,t::timestamp_ns)::string from wide_cast");
            assertBatchMatchesLegacy("select b::symbol,y::symbol,h::symbol,c::symbol,i::symbol,l::symbol,f::symbol,d::symbol,"
                    + "dt::symbol,t::symbol,w::symbol,s::symbol,v::symbol from wide_cast");
            assertBatchMatchesLegacy("select count() from wide_cast where (i::symbol)::string='7' and length(s::symbol)>0");
            assertBatchMatchesLegacy("select s::symbol k, count() n from wide_cast group by k order by k");
            bindVariableService.setStr(0, "東京");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select concat($1,s)::symbol n from wide_cast limit 1")) {
                assertFactory("n\n東京0x1\n", f);
                bindVariableService.setStr(0, "ø");
                assertFactory("n\nø0x1\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacy("select s::regclass, s::regprocedure, varchar(i), null::uuid, null::long256, null::binary from wide_cast");
            assertBatchMatchesLegacy("select ('pg_' || 'class')::regclass, (null::string)::binary, 'pg_namespace'::regclass from wide_cast");
            assertBatchFailsLikeLegacy("select s::binary from wide_cast", "unsupported cast");
            assertBatchFailsLikeLegacy("select 'unsupported'::regclass from wide_cast", "unsupported class");
            execute("insert into wide_cast (s,v) values ('pg_namespace','pg_class'),('pg_class','unrecognized')");
            assertBatchMatchesLegacy("select s::regclass,v::regclass,v::regprocedure from wide_cast");
            final String charCast = "select (i+48)::char::long256 w from wide_cast limit 1";
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    final String table = "stored_" + queryEngine.name();
                    execute("create table " + table + " (w long256)");
                    execute("insert into " + table + " " + charCast);
                    // the digit is the value. Legacy prints the cast of a column as the code of its character, 0x37 for '7'
                    for (String query : new String[]{charCast, "select w from " + table}) {
                        try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            final Record rec = cursor.getRecord();
                            Assert.assertEquals(7, rec.getLong256A(0).getLong0());
                            Assert.assertEquals(7, rec.getLong256B(0).getLong0());
                            final StringSink text = new StringSink();
                            rec.getLong256(0, text);
                            TestUtils.assertEquals(queryEngine == QueryEngine.LEGACY && query.equals(charCast) ? "0x37" : "0x07", text);
                        }
                    }
                    assertException("insert into " + table + " select (i+58)::char::long256 from wide_cast limit 1", 0,
                            "inconvertible value: A [CHAR -> LONG]");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            bindVariableService.setStr(0, "0x0123456789abcdef");
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("select ($1::long256)::long n from wide_cast limit 1")) {
                assertFactory("n\n81985529216486895\n", f);
                bindVariableService.setStr(0, "0x12");
                assertFactory("n\n18\n", f);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testWideComparisonBindAndColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pairs (i int)");
            execute("insert into pairs values (1)");
            execute("alter table pairs add column v long256");
            execute("insert into pairs values (2,9::long256),(3,12::long256)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                bindVariableService.setLong256(0, 9, 0, 0, 0);
                try (RecordCursorFactory factory = select("select i,v=$1 eq,v<$1 lt,v>=$1 ge from pairs")) {
                    assertFactory("i\teq\tlt\tge\n1\tfalse\tfalse\tfalse\n2\ttrue\tfalse\ttrue\n3\tfalse\tfalse\ttrue\n", factory);
                    bindVariableService.setLong256(0, 12, 0, 0, 0);
                    assertFactory("i\teq\tlt\tge\n1\tfalse\tfalse\tfalse\n2\tfalse\ttrue\tfalse\n3\ttrue\tfalse\ttrue\n", factory);
                    bindVariableService.setLong256(0);
                    assertFactory("i\teq\tlt\tge\n1\ttrue\tfalse\tfalse\n2\tfalse\tfalse\tfalse\n3\tfalse\tfalse\tfalse\n", factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWideComparisonColumnKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pairs (ts timestamp, a uuid, b uuid, c long128, d long128, v long256, w long256) "
                    + "timestamp(ts) partition by day bypass wal");
            try (TableWriter writer = getWriter("pairs")) {
                for (int i = 0; i < 4103; i++) {
                    final TableWriter.Row row = writer.newRow(i * 60_000_000L);
                    final int k = i % 10;
                    final long p = Long.MIN_VALUE + i;
                    final long q = 17L - i;
                    if (k != 8 && k != 9) {
                        row.putLong128(1, p, q);
                        row.putLong128(3, p, q);
                        row.putLong256(5, p, q, ~p, ~q);
                    }
                    if (k != 7 && k != 9) {
                        row.putLong128(2, k == 1 ? ~p : p, k == 2 ? ~q : q);
                        row.putLong128(4, k == 1 ? ~p : p, k == 2 ? ~q : q);
                        row.putLong256(6, k == 1 ? ~p : p, k == 2 ? ~q : q, k == 3 ? p : ~p, k == 4 ? q : ~q);
                    }
                    row.append();
                }
                writer.commit();
            }
            final String projections = "select a=b,a<>b,a!=b,c=d,c<>d,c!=d,v=w,v<>w,v!=w,v<w,v<=w,v>w,v>=w,"
                    + "not(v<w),not(v>=w),v=null,a=null from pairs";
            assertBatchMatchesLegacy(projections);
            assertBatchMatchesLegacy(projections + " where cast(ts as long) % 7 != 0 order by ts desc");
            assertBatchMatchesLegacy("select ts from pairs where a=b and v<w");
            assertSameRandomResult("select rnd_uuid4() = a, rnd_long() from pairs limit 12");
            assertSameRandomResult("select rnd_uuid4(), rnd_uuid4(2), rnd_long() from pairs limit 20");
        });
    }

    @Test
    public void testWideNativeSortReadsPayloadFromPages() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wide as (select x::int id, '" + "z".repeat(2048) + "'::varchar payload from long_sequence(32768))");
            if (isExplicitRead()) {
                // the sort keeps the payload by locator, which it reads back as it emits its rows, as mapped pages leave
                // it in place: it holds no window of the scan and reads each row it emits back once
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String limit : new String[]{"", " limit 6000", " limit -6000"}) {
                        final String sql = "select id, payload from wide order by id desc" + limit;
                        final PlanAnalysis evidence = decodeEvidence(compiler, sqlExecutionContext, sql, printRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY));
                        Assert.assertEquals(sql, limit.isEmpty() ? 32_768 : 6_000, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                    }
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String limit : new String[]{"", " limit 6000", " limit -6000"}) {
                    // explicit reads keep a locator of each row the sort keeps, and a copy of its id and of a NULL VARCHAR
                    // entry, see above: all 32,768, or the candidates of the LIMIT up to the batch that reaches a
                    // compaction at 12,000
                    final long kept = limit.isEmpty() ? 32_768 : 11_999 + BATCH_ROW_COUNT;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, locatorReadLimit(engine, "wide", limit.isEmpty() ? 640L << 10 : 2L << 20,
                            kept, true, limit.isEmpty() ? 1 : 2, new String[]{"payload"}, Integer.BYTES, 16, 0));
                    final int first = limit.contains("-") ? 6000 : 32768;
                    final int count = limit.isEmpty() ? 32768 : 6000;
                    try (RecordCursorFactory factory = select("select id, payload from wide order by id desc" + limit);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 0; i < count; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(first - i, cursor.getRecord().getInt(0));
                            Assert.assertEquals(2048, cursor.getRecord().getVarcharA(1).size());
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }
}
