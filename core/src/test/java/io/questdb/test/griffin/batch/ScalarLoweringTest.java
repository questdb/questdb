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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.BuiltinFunctionLowerings;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.math.AddIntFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.engine.functions.str.LengthStrFunctionFactory;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

public class ScalarLoweringTest extends AbstractCairoTest {
    // the result of a call whose batch compile fails on a synthetic sweep argument combination
    private static final String ROUTE_COMPILE_ERROR = "compile error";
    // the value of the GEOHASH constant of the sweep, #u33d8b
    private static final long ROUTE_GEOHASH = routeGeoHash();
    // functions whose call has effects beyond its value
    private static final Set<String> ROUTE_SWEEP_EXCLUDED = Set.of("cancel_query", "dump_memory_usage", "dump_thread_stacks",
            "flush_query_cache", "hydrate_table_metadata", "reload_config", "simulate_crash", "simulate_warnings", "sleep", "touch",
            "wait_wal_table", "wait_wal_table_seq_txn", "pg_advisory_unlock_all");
    // the rows of the sweep table: NULL, zero and empty, the lower and upper bounds, special values and multi-byte text
    private static final String ROUTE_SWEEP_ROWS = """
            INSERT INTO sweep VALUES
            (false, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (false, 0::BYTE, 0::SHORT, '0', 0, 0, '1970-01-01'::DATE, '1970-01-01T00:00:00.000000Z'::TIMESTAMP,
             '1970-01-01T00:00:00.000000000Z'::TIMESTAMP_NS, CAST(0.0 AS FLOAT), -0.0, '', '', '', '', '0x00'::LONG256, to_long128(0, 0),
             #000000, #00, rnd_bin(1, 4, 0), '00000000-0000-0000-0000-000000000000'::UUID, '0.0.0.1'::IPV4, '0'::DECIMAL(18,4),
             '0'::DECIMAL(38,5), ARRAY[0.0]),
            (true, -128::BYTE, -32768::SHORT, 'Z', -2_147_483_647, -9_223_372_036_854_775_807, '1969-12-31T23:59:59.999Z'::DATE,
             '1969-12-31T23:59:59.999999Z'::TIMESTAMP, '1969-12-31T23:59:59.999999999Z'::TIMESTAMP_NS, -CAST(3.4028234E38 AS FLOAT),
             -1.7976931348623157E308, 'Ā-1', 'Ā-1', 'Ā-1', 'Ā-1', '0x01'::LONG256, to_long128(-1, -1), #zzzzzz, #zz, rnd_bin(1, 4, 0),
             'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID, '255.255.255.255'::IPV4, '-99999999999999.9999'::DECIMAL(18,4),
             '-999999999999999999999999999999999.99999'::DECIMAL(38,5), ARRAY[-1.0, -2.5]),
            (true, 127::BYTE, 32767::SHORT, '9', 2_147_483_647, 9_223_372_036_854_775_807, '9999-12-31T23:59:59.999Z'::DATE,
             '9999-12-31T23:59:59.999999Z'::TIMESTAMP, '2261-12-31T23:59:59.999999999Z'::TIMESTAMP_NS, CAST(3.4028234E38 AS FLOAT),
             1.7976931348623157E308, '𝄞😀', '𝄞😀', '𝄞😀', '𝄞😀', '0x7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::LONG256,
             to_long128(9_223_372_036_854_775_807, 9_223_372_036_854_775_807), #s00000, #s0, rnd_bin(1, 4, 0),
             '7fffffff-ffff-ffff-7fff-ffffffffffff'::UUID, '127.0.0.1'::IPV4, '99999999999999.9999'::DECIMAL(18,4),
             '999999999999999999999999999999999.99999'::DECIMAL(38,5), ARRAY[1.0E308, 4.9E-324]),
            (false, 1::BYTE, -1::SHORT, 'é', -1, -1, '2024-02-29'::DATE, '2024-02-29T12:00:00.000001Z'::TIMESTAMP,
             '2024-02-29T12:00:00.000000001Z'::TIMESTAMP_NS, CAST(1.0 / 0 AS FLOAT), -1.0 / 0, '42', '42', '42', '42', '0x02'::LONG256,
             to_long128(1, 2), #u33d8b, #u3, rnd_bin(1, 4, 0), '11111111-2222-3333-4444-555555555555'::UUID, '1.2.3.4'::IPV4,
             '-0.0001'::DECIMAL(18,4), '0.00001'::DECIMAL(38,5), ARRAY[-0.0]),
            (true, 42::BYTE, 300::SHORT, 'a', 42, 42, '2024-01-02T03:04:05.006Z'::DATE, '2024-01-02T03:04:05.123456Z'::TIMESTAMP,
             '2024-01-02T03:04:05.123456789Z'::TIMESTAMP_NS, CAST(1.5 AS FLOAT), 4.9E-324, '2024-01-02T03:04:05.123456Z',
             '2024-01-02T03:04:05.123456Z', '2024-01-02T03:04:05.123456Z', '2024-01-02T03:04:05.123456Z', '0x03'::LONG256,
             to_long128(42, 0), #sp052w, #sp, rnd_bin(1, 4, 0), 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, '10.1.2.3'::IPV4,
             '1.25'::DECIMAL(18,4), '12345.67891'::DECIMAL(38,5), ARRAY[1.0, 2.0]),
            (false, -42::BYTE, -300::SHORT, ' ', -42, -42, '1900-06-15'::DATE, '1900-06-15T00:00:00.000000Z'::TIMESTAMP,
             '1900-06-15T00:00:00.000000000Z'::TIMESTAMP_NS, -CAST(1.5 AS FLOAT), 2.5, 'abc', 'abc', 'abc', 'abc', NULL, NULL, #ezs42e, #ez,
             NULL, NULL, '192.168.0.1'::IPV4, '-1.25'::DECIMAL(18,4), '-12345.67891'::DECIMAL(38,5), ARRAY[NaN, 3.0])
            """;
    // the sweep table: a column of each type a signature accepts, and an alternative of another width or precision
    private static final String ROUTE_SWEEP_TABLE = """
            CREATE TABLE sweep (
                c_bool BOOLEAN, c_byte BYTE, c_short SHORT, c_char CHAR, c_int INT, c_long LONG, c_date DATE, c_ts TIMESTAMP,
                c_tsn TIMESTAMP_NS, c_float FLOAT, c_double DOUBLE, c_str STRING, c_varchar VARCHAR, c_sym SYMBOL, c_isym SYMBOL INDEX,
                c_l256 LONG256, c_l128 LONG128, c_geo GEOHASH(6c), c_sgeo GEOHASH(2c), c_bin BINARY, c_uuid UUID, c_ip IPV4,
                c_dec DECIMAL(18,4), c_wdec DECIMAL(38,5), c_arr DOUBLE[]
            )""";
    // functions whose value varies from one execution to the next, besides the random ones
    private static final Set<String> ROUTE_SWEEP_VOLATILE = Set.of("now", "now_ns", "pg_catalog.txid_current", "sysdate", "systimestamp",
            "systimestamp_ns", "timestamp_shuffle", "today", "tomorrow", "txid_current", "yesterday");
    // the factories under io.questdb.griffin.engine.functions that declare no batch route: table functions, which return
    // a cursor though they do not declare it, see FunctionFactory#isCursor, and which no expression calls
    private static final String ROUTE_TABLE_FUNCTIONS = """
            activity.ExportActivityFunctionFactory
            activity.QueryActivityFunctionFactory
            catalogue.AllTablesFunctionFactory
            catalogue.CheckpointStatusFunctionFactory
            catalogue.ExportFilesFunctionFactory
            catalogue.FilesFunctionFactory
            catalogue.FunctionListFunctionFactory
            catalogue.GlobFilesFunctionFactory
            catalogue.ImportFilesFunctionFactory
            catalogue.InformationSchemaCharacterSetsFunctionFactory
            catalogue.InformationSchemaColumnsFunctionFactory
            catalogue.InformationSchemaQuestDBColumnsFunctionFactory
            catalogue.InformationSchemaTablesFunctionFactory
            catalogue.KeywordsFunctionFactory
            catalogue.LiveViewsFunctionFactory
            catalogue.MatViewsFunctionFactory
            catalogue.PgAttrDefFunctionFactory
            catalogue.PgAttributeFunctionFactory
            catalogue.PgExtensionFunctionFactory
            catalogue.PgGetKeywordsFunctionFactory
            catalogue.PgNamespaceFunctionFactory
            catalogue.PgProcFunctionFactory
            catalogue.PrefixedPgAttrDefFunctionFactory
            catalogue.PrefixedPgAttributeFunctionFactory
            catalogue.PrefixedPgExtensionFunctionFactory
            catalogue.PrefixedPgGetKeywordsFunctionFactory
            catalogue.PrefixedPgNamespaceFunctionFactory
            catalogue.TablesFunctionFactory
            catalogue.ViewsFunctionFactory
            catalogue.WalTableListFunctionFactory
            catalogue.WalTransactionsFunctionFactory
            date.GenerateSeriesDoubleDefaultFunctionFactory
            date.GenerateSeriesDoubleFunctionFactory
            date.GenerateSeriesLongDefaultFunctionFactory
            date.GenerateSeriesLongFunctionFactory
            date.GenerateSeriesTimestampLongFunctionFactory
            date.GenerateSeriesTimestampStringFunctionFactory
            date.SleepFunctionFactory
            rnd.LongSequenceFunctionFactory
            table.MemoryMetricsFunctionFactory
            table.ReaderPoolFunctionFactory
            table.TableColumnsFunctionFactory
            table.TableStorageFunctionFactory
            table.TableWriterMetricsFunctionFactory
            table.WriterPoolFunctionFactory
            test.TestFiberSleepFunctionFactory
            test.TestOwnerCountingFunctionFactory
            test.TestTableReferenceOutOfDateFunctionFactory
            """;

    @Test
    public void testExpressionRouteSweep() throws Exception {
        // every registered scalar overload, called with column, constant and bind variable arguments of each type its
        // signature accepts and of the types the call converts to them, declares its batch route, compiles on the batch
        // engine to kernels alone, which the compiler asserts, and executes cleanly over NULL, boundary, special and
        // multi-byte values with deterministic rewind behavior. A factory that declares no route is a table function,
        // which no projection calls.
        assertMemoryLeak(() -> {
            execute(ROUTE_SWEEP_TABLE);
            execute(ROUTE_SWEEP_ROWS);
            // an infinite constant folds to NULL, a product that overflows at run time stores the infinity
            execute("""
                    INSERT INTO sweep (c_float, c_double, c_arr)
                    SELECT CAST(3 - 2 * x AS FLOAT) * CAST(3.4028235E38 AS FLOAT) * CAST(x + 1 AS FLOAT), (3 - 2 * x) * 1.7976931348623157E308 * (x + 1),
                        ARRAY[(3 - 2 * x) * 1.7976931348623157E308 * (x + 1), 1.0]
                    FROM long_sequence(2)""");
            final StringSink failures = new StringSink();
            final ObjList<RouteCall> calls = new ObjList<>();
            final ObjList<FunctionFactoryDescriptor> overloads = scalarOverloads();
            int compiledCalls = 0;
            for (int k = 0, m = overloads.size(); k < m; k++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                calls.clear();
                RouteCall.of(overload, calls);
                final boolean hasRoute = hasRoute(overload);
                final boolean isVolatile = overload.getFactory().isNonDeterministic()
                        || overload.getImplementation() instanceof RndFunctionFactory
                        || ROUTE_SWEEP_VOLATILE.contains(overload.getName());
                // Multi-arg array_elem_* overloads share names with 1-arg aggregates, so QuestDB's
                // binder treats bare SELECT array_elem_*(...) as an implicit GROUP BY (deduplicating rows).
                final int expectedRows = overload.isArrayElementWiseScalar() ? -1 : 9;
                for (int i = 0, n = calls.size(); i < n; i++) {
                    final RouteCall call = calls.getQuick(i);
                    final String error = call.runBatch(expectedRows, !isVolatile);
                    if (ROUTE_COMPILE_ERROR.equals(error)) {
                        continue;
                    }
                    compiledCalls++;
                    if (!hasRoute) {
                        failures.put(overload.getFactory().getSignature()).put(": declares no batch route, and batch calls it: ").put(call.sql).put('\n');
                        break;
                    }
                    if (error != null) {
                        failures.put(overload.getFactory().getSignature()).put(": ").put(call.sql).put('\n')
                                .put(error).put('\n');
                    }
                }
            }
            Assert.assertEquals("", failures.toString());
            Assert.assertTrue("expected broad scalar route sweep coverage, compiled=" + compiledCalls, compiledCalls > 1_000);

            // Independently derived exact results over sweep on the batch engine covering arithmetic/wraparound/NULL,
            // comparisons with NULL/Inf/unsigned IPv4, UTF-16 vs UTF-8 lengths, CASE/IN/BETWEEN, DECIMAL, ARRAY,
            // and constant-folding vs bind-variable consistency.
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT c_int, c_int + 1 a, c_int * 2 m, abs(c_int) ab FROM sweep")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                c_int\ta\tm\tab
                                null\tnull\tnull\tnull
                                0\t1\t0\t0
                                -2147483647\t-2147483646\t2\t2147483647
                                2147483647\tnull\t-2\t2147483647
                                -1\t0\t-2\t1
                                42\t43\t84\t42
                                -42\t-41\t-84\t42
                                null\tnull\tnull\tnull
                                null\tnull\tnull\tnull
                                """);
                assertQuery("SELECT c_int > 0 gt, c_int <= NULL le_null, c_double IS NULL d_null, c_ip >= '128.0.0.0'::IPV4 hi_ip FROM sweep")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                gt\tle_null\td_null\thi_ip
                                false\ttrue\ttrue\tfalse
                                false\tfalse\tfalse\tfalse
                                false\tfalse\tfalse\ttrue
                                true\tfalse\tfalse\tfalse
                                false\tfalse\ttrue\tfalse
                                true\tfalse\tfalse\tfalse
                                false\tfalse\tfalse\ttrue
                                false\ttrue\ttrue\tfalse
                                false\ttrue\ttrue\tfalse
                                """);
                assertQuery("""
                        SELECT length(c_str) sl, length(c_varchar) vl,
                               CASE WHEN c_int > 0 THEN 'pos' WHEN c_int < 0 THEN 'neg' ELSE 'other' END cls,
                               c_int IN (-1, 0, 42) in_set,
                               c_int BETWEEN -42 AND 42 bet
                        FROM sweep
                        """)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                sl\tvl\tcls\tin_set\tbet
                                -1\t-1\tother\tfalse\tfalse
                                0\t0\tother\ttrue\ttrue
                                3\t3\tneg\tfalse\tfalse
                                4\t2\tpos\tfalse\tfalse
                                2\t2\tneg\ttrue\ttrue
                                27\t27\tpos\ttrue\ttrue
                                3\t3\tneg\tfalse\ttrue
                                -1\t-1\tother\tfalse\tfalse
                                -1\t-1\tother\tfalse\tfalse
                                """);
                final StringSink expectedDecArr = new StringSink();
                expectedDecArr.put("ds\ta1\n0.2500\t0.0\n0.2499\t").put(-0.0).put("\n1.5000\t1.0\n-1.0000\tnull\n");
                assertQuery("SELECT c_dec + '0.25'::DECIMAL(18,4) ds, c_arr[1] a1 FROM sweep WHERE c_int BETWEEN -100 AND 100")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expectedDecArr.toString());

                bindVariableService.clear();
                bindVariableService.setInt(0, 42);
                bindVariableService.setVarchar(1, new Utf8String("𝄞😀"));
                assertQuery("SELECT 42 + 1 a, $1 + 1 b, length('𝄞😀'::VARCHAR) c, length($2) d FROM long_sequence(1)")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("a\tb\tc\td\n43\t43\t2\t2\n");
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testRegisteredTableFunctionCompilation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE registry_wal (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO registry_wal VALUES (1, 0)");
            drainWalQueue();
            try (Path path = new Path(); PartitionDescriptor partition = new PartitionDescriptor(); TableReader reader = engine.getReader("registry_wal")) {
                PartitionEncoder.populateFromTableReader(reader, partition, 0);
                PartitionEncoder.encode(partition, path.of(root).concat("registry.parquet"));
            }
            java.nio.file.Files.writeString(java.nio.file.Path.of(root, "registry.csv"), "x,ts\n1,1970-01-01T00:00:00.000000Z\n");

            final Set<String> listed = new TreeSet<>(ROUTE_TABLE_FUNCTIONS.lines().map(String::trim).toList());
            final Set<String> signatures = new TreeSet<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    if (overload.getFactory().isCursor() || listed.contains(factoryName(overload))) {
                        signatures.add(overload.getFactory().getSignature());
                    }
                }
            });
            Assert.assertTrue("registered cursor signatures: " + signatures.size(), signatures.size() >= 73);
            final String previousInputRoot = inputRoot;
            inputRoot = root;
            try (var batch = TestUtils.createSqlExecutionCtx(engine)) {
                batch.setQueryEngine(QueryEngine.BATCH);
                for (String signature : signatures) {
                    final String sql = "SELECT * FROM " + tableFunctionCall(signature);
                    // Administrative and test sources can inspect the host, sleep or throw when opened.
                    // Compilation builds the physical source and specifies its result columns without consuming it.
                    try (RecordCursorFactory actual = engine.select(sql, batch)) {
                        Assert.assertTrue(sql, actual.getBaseFactory() instanceof BatchRecordCursorFactory);
                        final RecordMetadata meta = actual.getMetadata();
                        if ("test_table_reference_out_of_date()".equals(signature)) {
                            Assert.assertEquals(sql + ": expected empty metadata", 0, meta.getColumnCount());
                        } else {
                            Assert.assertTrue(sql + ": expected columns", meta.getColumnCount() > 0);
                        }
                        final int tsIdx = meta.getTimestampIndex();
                        Assert.assertTrue(sql + ": invalid timestampIndex=" + tsIdx, tsIdx >= -1 && tsIdx < meta.getColumnCount());
                        if (tsIdx >= 0) {
                            Assert.assertTrue(sql + ": designated timestamp column must be TIMESTAMP",
                                    ColumnType.isTimestamp(meta.getColumnType(tsIdx)));
                        }
                        for (int column = 0; column < meta.getColumnCount(); column++) {
                            final String colName = meta.getColumnName(column);
                            Assert.assertTrue(sql + ": empty column name at " + column, colName != null && !colName.isEmpty());
                            Assert.assertNotEquals(sql + ": undefined type at " + column, ColumnType.UNDEFINED, meta.getColumnType(column));
                        }
                        assertKnownTableFunctionMetadata(signature, meta);
                    }
                }
            } finally {
                inputRoot = previousInputRoot;
            }
        });
    }

    @Test
    public void testExpressionRouteUnroutedFactoriesAreTableFunctions() {
        // every factory of the registry that is not an aggregate, a window function or a declared table function
        // declares its batch route, or is a listed table function: a new scalar factory without a route fails
        final TreeSet<String> listed = new TreeSet<>(ROUTE_TABLE_FUNCTIONS.lines().map(String::trim).toList());
        final TreeSet<String> found = new TreeSet<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final FunctionFactory factory = overload.getFactory();
                if (!factory.isGroupBy() && !factory.isWindow() && !factory.isCursor() && !hasRoute(overload)) {
                    found.add(factoryName(overload));
                }
            }
        });
        Assert.assertEquals(listed, found);
    }

    @Test
    public void testGuardedFilterAndEagerAndInBatchEngine() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gf_l (k INT, lv INT)");
            execute("CREATE TABLE gf_r (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO gf_l VALUES (1, 100), (2, 200), (3, 300)");
            execute("""
                    INSERT INTO gf_r VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (1, 20, '2024-01-01T01:00:00.000000Z'),
                        (2, 30, '2024-01-01T02:00:00.000000Z')
                    """);

            // Non-scan LimitPlan keeps guarded_filter(TT) in a FilterPlan rather than splitting into GuardedReadPlan,
            // so the filter evaluates the guard itself.
            final String eqSql = """
                    SELECT l.k, r.v
                    FROM gf_l l
                    LEFT JOIN (SELECT k, v, ts FROM gf_r ORDER BY ts LIMIT 10) r ON l.k = r.k
                    WHERE r.v = $1
                    ORDER BY l.k, r.v
                    """;
            // The same read keeps the unguarded v > 0 conjunct together with guarded_filter(eager_and(...), r.v + 0 <= $2)
            // and guarded_filter(eager_and(...), r.ts >= $1) in one FilterPlan, also where the guard fails.
            final String compositeSql = """
                    SELECT l.k, sum(r.v) AS v
                    FROM gf_l l
                    LEFT JOIN (SELECT * FROM (SELECT k, v, ts FROM gf_r ORDER BY ts LIMIT 10) WHERE v > 0) r ON l.k = r.k
                    WHERE r.v + 0 <= $2 AND r.ts >= $1
                    GROUP BY l.k
                    ORDER BY l.k
                    """;

            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                // Verify both shapes genuinely retain guarded_filter in FilterPlan rather than GuardedReadPlan.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final StringSink planSink = new StringSink();
                try (var compiler = engine.getSqlCompiler()) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 10);
                    TestUtils.printSql(compiler, sqlExecutionContext, "EXPLAIN " + eqSql, planSink);
                    TestUtils.assertContains(planSink, "guarded_filter(");
                    TestUtils.assertNotContains(planSink, "Conditional Filter");
                    planSink.clear();
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2024-01-01T01:00:00.000000Z");
                    bindVariableService.setInt(1, 30);
                    TestUtils.printSql(compiler, sqlExecutionContext, "EXPLAIN " + compositeSql, planSink);
                    TestUtils.assertContains(planSink, "guarded_filter(");
                    TestUtils.assertNotContains(planSink, "Conditional Filter");
                }

                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);

                    bindVariableService.clear();
                    bindVariableService.setInt(0, 10);
                    assertQuery(eqSql)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    k\tv
                                    1\t10
                                    """);

                    bindVariableService.clear();
                    bindVariableService.setInt(0, Numbers.INT_NULL);
                    assertQuery(eqSql)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    k\tv
                                    3\tnull
                                    """);

                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2024-01-01T01:00:00.000000Z");
                    bindVariableService.setInt(1, 30);
                    assertQuery(compositeSql)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    k\tv
                                    1\t20
                                    2\t30
                                    """);

                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    bindVariableService.setInt(1, Numbers.INT_NULL);
                    assertQuery(compositeSql)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    k\tv
                                    3\tnull
                                    """);

                    // Failing guard (unparseable timestamp) must not abort before join evaluation;
                    // the outer filter fails identically in LEGACY and BATCH when evaluating the joined rows.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "not-a-timestamp");
                    bindVariableService.setInt(1, 30);
                    try (RecordCursorFactory factory = select(compositeSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord();
                        }
                        Assert.fail("expected ImplicitCastException for " + mode);
                    } catch (ImplicitCastException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "inconvertible value");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testGuardedReadPicksItsReadAtEachExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gr_l (k INT)");
            execute("CREATE TABLE gr_r (k INT, s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO gr_l VALUES (1), (2), (3)");
            execute("""
                    INSERT INTO gr_r VALUES
                        (1, 'a', 10, '2024-01-01T00:00:00.000000Z'),
                        (1, 'b', 20, '2024-01-02T00:00:00.000000Z'),
                        (2, 'c', 30, '2024-01-03T00:00:00.000000Z')
                    """);
            // The filter would drop rows of gr_r before the join, which may add rows the join NULL-extends: only an
            // execution whose filter rejects such a row reads gr_r through it. The guard of the second query waits. The
            // operator that legacy fuses the GROUP BY of the third into reads one scan, so only batch splits it.
            final String[] queries = {
                    "SELECT l.k, r.s, r.v FROM gr_l l LEFT JOIN gr_r r ON l.k = r.k WHERE r.ts >= $1 ORDER BY l.k, r.v",
                    "SELECT l.k, r.s, r.v FROM gr_l l LEFT JOIN gr_r r ON l.k = r.k"
                            + " WHERE r.ts >= CASE WHEN wait_wal_table('gr_r') THEN $1::TIMESTAMP END ORDER BY l.k, r.v",
                    "SELECT l.k, first(r.s) s, sum(r.v) v FROM gr_l l LEFT JOIN (SELECT * FROM gr_r WHERE v > 0) r ON l.k = r.k"
                            + " WHERE r.ts >= $1 GROUP BY l.k ORDER BY l.k",
            };
            final String[][] executions = {
                    {"2024-01-02T00:00:00.000000Z", "k\ts\tv\n1\tb\t20\n2\tc\t30\n"},
                    // NULL is at or after NULL, so the row of the unmatched key 3 stays, and no other
                    {null, "k\ts\tv\n3\t\tnull\n"},
                    {"2024-01-03T00:00:00.000000Z", "k\ts\tv\n2\tc\t30\n"},
                    // The guard fails, so the read keeps every row, and the filter over the joined rows fails. The cast
                    // of the second query reads the text as NULL instead.
                    {"not-a-timestamp", "k\ts\tv\n3\t\tnull\n"},
                    {"2024-02-01T00:00:00.000000Z", "k\ts\tv\n"},
            };
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final StringSink rows = new StringSink();
            try (var compiler = engine.getSqlCompiler()) {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int i = 0; i < queries.length; i++) {
                        bindVariableService.clear();
                        bindVariableService.setStr(0, executions[0][0]);
                        rows.clear();
                        TestUtils.printSql(compiler, sqlExecutionContext, "EXPLAIN " + queries[i], rows);
                        if (i < 2 || mode == QueryEngine.BATCH) {
                            TestUtils.assertContains(rows, "Conditional Filter");
                        }
                        try (RecordCursorFactory factory = select(queries[i])) {
                            for (String[] execution : executions) {
                                bindVariableService.setStr(0, execution[0]);
                                final boolean isFailing = i != 1 && "not-a-timestamp".equals(execution[0]);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    rows.clear();
                                    CursorPrinter.println(cursor, factory.getMetadata(), rows);
                                    Assert.assertFalse(isFailing);
                                    TestUtils.assertEquals(mode + " " + queries[i] + " of " + execution[0], execution[1], rows);
                                } catch (ImplicitCastException e) {
                                    Assert.assertTrue(isFailing);
                                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `not-a-timestamp`");
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testGuardedReadRunsInDrivers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, context) -> {
            db.execute("CREATE TABLE l AS (SELECT x::INT k, 'l' || x % 7 n FROM long_sequence(2_000))", context);
            db.execute("""
                    CREATE TABLE r AS (
                        SELECT (x % 1_900)::INT k, ('s' || x % 11)::SYMBOL s, x v, timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(300_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            // the guarded read is the input that the drivers build in the first query and the one they probe in the second
            final String[] queries = {
                    "SELECT r.s, count() c, sum(r.v) v, sum(l.k) k FROM l LEFT JOIN r ON l.k = r.k WHERE r.ts >= $1 GROUP BY r.s ORDER BY r.s",
                    "SELECT r.s, count() c, sum(r.v) v, sum(l.k) k FROM r RIGHT JOIN l ON l.k = r.k AND r.v % 3 != 0 WHERE r.ts >= $1 GROUP BY r.s ORDER BY r.s",
            };
            // some rows, those of the unmatched keys alone, every row, some again, and none
            final String[] bounds = {"2024-01-04T10:00:00.000000Z", null, "2023-01-01T00:00:00.000000Z", "2024-01-07T00:00:00.000000Z", "2025-01-01T00:00:00.000000Z"};
            final BindVariableService binds = context.getBindVariableService();
            final long rBaseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            for (int qi = 0; qi < queries.length; qi++) {
                final String query = queries[qi];
                final boolean filterDiv3 = qi == 1;
                binds.setStr(0, bounds[0]);
                context.setQueryEngine(QueryEngine.BATCH);
                actual.clear();
                TestUtils.printSql(compiler, context, "EXPLAIN " + query, actual);
                final String plan = actual.toString();
                final int guarded = plan.indexOf("Conditional Filter");
                Assert.assertTrue(plan, guarded > 0);
                // the drivers of the join read the rows of either read themselves
                Assert.assertTrue(plan, plan.substring(guarded, plan.indexOf('\n', guarded)).endsWith(" 4 |"));
                final String below = plan.substring(guarded, plan.indexOf("guard: "));
                TestUtils.assertNotContains(below, "Gather");
                TestUtils.assertNotContains(below, "Round Robin");
                try (RecordCursorFactory factory = compiler.compile(query, context).getRecordCursorFactory()) {
                    for (String bound : bounds) {
                        binds.setStr(0, bound);
                        expected.clear();
                        expected.put("s\tc\tv\tk\n");
                        if (bound == null) {
                            // r.ts >= NULL matches only the 101 unmatched l keys (1900..2000) where r.* is NULL.
                            expected.put("\t101\tnull\t196950\n");
                        } else {
                            final long threshold = MicrosFormatUtils.parseTimestamp(bound);
                            final Map<String, long[]> groups = new TreeMap<>();
                            for (long x = 1; x <= 300_000; x++) {
                                final long ts = rBaseTs + (x - 1) * 2_000_000L;
                                if (ts < threshold) {
                                    continue;
                                }
                                final long k = x % 1_900;
                                if (k == 0 || (filterDiv3 && x % 3 == 0)) {
                                    continue;
                                }
                                final long[] acc = groups.computeIfAbsent("s" + (x % 11), key -> new long[3]);
                                acc[0]++;
                                acc[1] += x;
                                acc[2] += k;
                            }
                            for (Map.Entry<String, long[]> entry : groups.entrySet()) {
                                final long[] acc = entry.getValue();
                                expected.put(entry.getKey()).put('\t').put(acc[0]).put('\t').put(acc[1]).put('\t').put(acc[2]).put('\n');
                            }
                        }
                        actual.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                        TestUtils.assertEquals(query + " from " + bound, expected, actual);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testRightJoinUnmatchedRowsResolvePreProjectionSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rj_a (k INT, sym SYMBOL, vk VARCHAR, c8 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rj_b (k INT, sym SYMBOL, vk VARCHAR, c0 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO rj_a VALUES
                        (1, 's1', 's1', 'x1', '2024-01-01T00:00:00.000000Z'),
                        (2, 's2', 's2', 'x2', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO rj_b VALUES
                        (1, 's1', 's1', 10, '2024-01-01T00:00:00.000000Z'),
                        (3, 's3', 's3', 30, '2024-01-01T02:00:00.000000Z')
                    """);

            // Post-join projection places a non-SYMBOL column and a STRING expression ahead of the null-extended
            // left-side SYMBOL column; UnmatchedRows must read symbol tables from the probe stage rather than
            // the post-projection output of the probe segment.
            final String[][] cases = {
                    {
                            """
                            SELECT b.c0 AS e0, a.sym AS e1, 'const' AS e2, a.c8 AS e3
                            FROM rj_a a RIGHT JOIN rj_b b ON a.sym = b.sym
                            WHERE 42 != a.sym
                            ORDER BY e0
                            """,
                            """
                            e0\te1\te2\te3
                            10\ts1\tconst\tx1
                            30\t\tconst\t
                            """
                    },
                    {
                            """
                            SELECT b.k AS e0, '0xd198' AS e1, a.c8 AS e2, true AS e3
                            FROM rj_a a RIGHT JOIN rj_b b ON a.vk = b.vk
                            WHERE b.vk NOT LIKE 'z%' AND a.c8 IS NULL
                            ORDER BY e0
                            """,
                            """
                            e0\te1\te2\te3
                            3\t0xd198\t\ttrue
                            """
                    }
            };

            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (String[] tc : cases) {
                        assertQuery(tc[0])
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns(tc[1]);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });

        // Exercise parallel probes and UnmatchedRows, with and without an equality,
        // and parallel stream-ordered Aggregate (OrderedMap shards + backward stream sort) on 4 workers.
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST), (db, compiler, context) -> {
            db.getBatchTestHooks().setSmallDataShared(true);
            db.execute("CREATE TABLE prj_a (k INT, sym SYMBOL, vk VARCHAR, c8 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            db.execute("CREATE TABLE prj_b (k INT, sym SYMBOL, vk VARCHAR, c0 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            db.execute("""
                    INSERT INTO prj_a
                    SELECT x::int, 's' || (x % 8), 's' || (x % 8), 'x' || (x % 8),
                           timestamp_sequence('2024-01-01', 120_000_000)
                    FROM long_sequence(64)
                    """, context);
            db.execute("""
                    INSERT INTO prj_b
                    SELECT (x + 32)::int, 's' || ((x % 12) + 4), 's' || ((x % 12) + 4), x::int,
                           timestamp_sequence('2024-01-01', 120_000_000)
                    FROM long_sequence(64)
                    """, context);
            context.changePageFrameSizes(4, 16);

            final String[] parallelQueries = {
                    // Parallel HashProbe RIGHT JOIN with post-join projection and null-extended left SYMBOL
                    """
                    SELECT b.c0 AS e0, a.sym AS e1, 'const' AS e2, a.c8 AS e3
                    FROM prj_a a RIGHT JOIN prj_b b ON a.sym = b.sym
                    WHERE 42 != a.sym
                    ORDER BY e0, e1, e3
                    LIMIT 12
                    """,
                    // Parallel HashProbe RIGHT JOIN where post-join projection puts STRING ahead of SYMBOL
                    """
                    SELECT b.k AS e0, '0xd198' AS e1, a.c8 AS e2, true AS e3
                    FROM prj_a a RIGHT JOIN prj_b b ON a.vk = b.vk
                    WHERE b.vk NOT LIKE 'z%' AND a.c8 IS NULL
                    ORDER BY e0
                    LIMIT 12
                    """,
                    // Parallel BlockJoin FULL JOIN (non-equi) with post-join projection and SYMBOL columns
                    """
                    SELECT b.k AS e0, 'tag' AS e1, a.c8 AS e2, b.sym AS e3
                    FROM (SELECT * FROM prj_a WHERE k <= 8) a
                    FULL JOIN (SELECT * FROM prj_b WHERE c0 <= 8) b ON a.k > b.k
                    ORDER BY e0, e2, e3
                    LIMIT 12
                    """,
                    // Parallel stream-ordered GROUP BY ts ORDER BY ts DESC (OrderedMap shards + backward stream sort)
                    """
                    SELECT ts, count() AS cnt
                    FROM prj_a
                    GROUP BY ts
                    ORDER BY ts DESC
                    LIMIT 10
                    """
            };

            final long prjBaseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expectedQ3 = new StringSink();
            expectedQ3.put("ts\tcnt\n");
            for (long x = 64; x >= 55; x--) {
                MicrosFormatUtils.appendDateTimeUSec(expectedQ3, prjBaseTs + (x - 1) * 120_000_000L);
                expectedQ3.put("\t1\n");
            }
            final String[] parallelExpected = {
                    """
                    e0\te1\te2\te3
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    1\ts5\tconst\tx5
                    2\ts6\tconst\tx6
                    2\ts6\tconst\tx6
                    2\ts6\tconst\tx6
                    2\ts6\tconst\tx6
                    """,
                    """
                    e0\te1\te2\te3
                    36\t0xd198\t\ttrue
                    37\t0xd198\t\ttrue
                    38\t0xd198\t\ttrue
                    39\t0xd198\t\ttrue
                    40\t0xd198\t\ttrue
                    41\t0xd198\t\ttrue
                    42\t0xd198\t\ttrue
                    43\t0xd198\t\ttrue
                    48\t0xd198\t\ttrue
                    49\t0xd198\t\ttrue
                    50\t0xd198\t\ttrue
                    51\t0xd198\t\ttrue
                    """,
                    """
                    e0\te1\te2\te3
                    null\ttag\tx0\t
                    null\ttag\tx1\t
                    null\ttag\tx2\t
                    null\ttag\tx3\t
                    null\ttag\tx4\t
                    null\ttag\tx5\t
                    null\ttag\tx6\t
                    null\ttag\tx7\t
                    33\ttag\t\ts5
                    34\ttag\t\ts6
                    35\ttag\t\ts7
                    36\ttag\t\ts8
                    """,
                    expectedQ3.toString(),
            };

            final StringSink batchOut = new StringSink();
            context.setQueryEngine(QueryEngine.BATCH);
            for (int i = 0; i < parallelQueries.length; i++) {
                batchOut.clear();
                TestUtils.printSql(compiler, context, parallelQueries[i], batchOut);
                TestUtils.assertEquals(parallelQueries[i], parallelExpected[i], batchOut);
            }
        }, configuration, LOG));
    }

    @Test
    public void testExtensionSuppliesItsOwnKernel() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWith(LengthStrFunctionFactory.class, new OffsetLengthFactory());
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                final String sql = "select length(x::string) from long_sequence(12)";
                final String expected = "101,101,101,101,101,101,101,101,101,102,102,102,";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(queryEngine);
                    final StringBuilder actual = new StringBuilder();
                    try (var factory = CairoEngine.select(compiler, sql, context); var cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            actual.append(cursor.getRecord().getInt(0)).append(',');
                        }
                    }
                    Assert.assertEquals(queryEngine.name(), expected, actual.toString());
                }
            }
        });
    }

    @Test
    public void testLoweredFactoriesDeclareBindContract() {
        // Every factory declaring a scalar lowering binds declaratively: it is a scalar factory, its declarative
        // flags are consistent and preserved across negating/argument-swapping aliases, and every FOLDED operation
        // guarantees bind-time constant folding.
        final IntList argTypes = new IntList();
        final int[] counts = new int[2];
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final ScalarLowering.Operation operation = overload.getScalarLowering();
                if (operation == null) {
                    continue;
                }
                counts[0]++;
                final FunctionFactory factory = overload.getFactory();
                final FunctionFactory impl = overload.getImplementation();
                final String sig = factory.getSignature();
                Assert.assertFalse(sig, factory.isGroupBy());
                Assert.assertFalse(sig, factory.isWindow());
                Assert.assertFalse(sig, factory.isCursor());

                argTypes.clear();
                boolean isAllArgsConstant = true;
                for (int j = 0, m = overload.getSigArgCount(); j < m; j++) {
                    final int argWithFlags = overload.getArgTypeWithFlags(j);
                    final int tag = FunctionFactoryDescriptor.toTypeTag(argWithFlags);
                    isAllArgsConstant &= FunctionFactoryDescriptor.isConstant(argWithFlags) || tag == ColumnType.NULL;
                    if (tag == ColumnType.VAR_ARG) {
                        continue;
                    }
                    final int type;
                    if (FunctionFactoryDescriptor.isArray(argWithFlags)) {
                        type = tag == ColumnType.DOUBLE || tag == ColumnType.LONG
                                ? ColumnType.encodeArrayType((short) tag, 1)
                                : ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
                    } else {
                        type = switch (tag) {
                            case ColumnType.ARRAY -> ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
                            case ColumnType.DECIMAL -> ColumnType.getDecimalType(10, 2);
                            case ColumnType.GEOHASH -> ColumnType.getGeoHashTypeWithBits(20);
                            case ColumnType.INTERVAL -> ColumnType.INTERVAL_TIMESTAMP_MICRO;
                            case ColumnType.TIMESTAMP -> ColumnType.TIMESTAMP_MICRO;
                            default -> tag;
                        };
                    }
                    argTypes.add(type);
                }
                Assert.assertFalse(sig, ColumnType.isCursor(factory.getResultType(argTypes)));

                if (factory.isRandom()) {
                    Assert.assertTrue(sig, factory.isNonDeterministic());
                }
                if (factory.getConstness() == FunctionFactory.Constness.CONSTANT) {
                    Assert.assertFalse(sig, factory.isNonDeterministic());
                }
                if (overload.isNegated() || overload.isSwapped()) {
                    Assert.assertEquals(sig, impl.getConstness(), factory.getConstness());
                    Assert.assertEquals(sig, impl.isNonDeterministic(), factory.isNonDeterministic());
                    Assert.assertEquals(sig, impl.isRandom(), factory.isRandom());
                    Assert.assertEquals(sig, impl.isStableWithinExecution(), factory.isStableWithinExecution());
                    Assert.assertEquals(sig, impl.supportsParallelism(), factory.supportsParallelism());
                    Assert.assertEquals(sig, impl.supportsRandomAccess(), factory.supportsRandomAccess());
                }
                if (operation == ScalarLowering.Operation.FOLDED) {
                    counts[1]++;
                    Assert.assertFalse(sig, factory.isNonDeterministic());
                    Assert.assertTrue(
                            sig + " must fold at bind time",
                            factory.getConstness() == FunctionFactory.Constness.CONSTANT
                                    || (factory.getConstness() == FunctionFactory.Constness.ARGUMENTS && isAllArgsConstant)
                    );
                }
            }
        });
        Assert.assertTrue("expected lowered scalar factories", counts[0] > 0);
        Assert.assertTrue("expected folded scalar factories", counts[1] > 0);
    }

    @Test
    public void testOperationSurvivesRenamedSignature() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWith(null, new RenamedAdd());
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                context.setQueryEngine(QueryEngine.BATCH);
                final StringBuilder actual = new StringBuilder();
                try (var factory = CairoEngine.select(compiler, "select renamed_add(x::int, 2147483646) from long_sequence(3)", context);
                     var cursor = factory.getCursor(context)) {
                    while (cursor.hasNext()) {
                        actual.append(cursor.getRecord().getInt(0)).append(',');
                    }
                }
                // INT arithmetic wraps; 2147483646 + 2 lands on INT_NULL and reads as null
                Assert.assertEquals("2147483647," + Numbers.INT_NULL + ",-2147483647,", actual.toString());
            }
        });
    }

    @Test
    public void testRegisteredFactoriesDeclareTheirOperation() {
        final EnumSet<ScalarLowering.Operation> declared = EnumSet.noneOf(ScalarLowering.Operation.class);
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final ScalarLowering.Operation lowering = BuiltinFunctionLowerings.scalarLowering(overload.getImplementation().getClass());
                Assert.assertEquals(overload.getFactory().getSignature(), lowering, overload.getScalarLowering());
                if (lowering != null) {
                    declared.add(lowering);
                }
            }
        });
        Assert.assertEquals(EnumSet.allOf(ScalarLowering.Operation.class), declared);
    }

    @Test
    public void testReplacementDoesNotInheritBuiltinLengthKernel() throws Exception {
        assertMemoryLeak(() -> {
            final var replacement = new OffsetLengthReplacement();
            try (
                    CairoEngine db = new CairoEngine(configuration) {
                        @Override
                        public Iterable<FunctionFactory> getFunctionFactories() {
                            final var functions = new ArrayList<FunctionFactory>();
                            for (FunctionFactory factory : super.getFunctionFactories()) {
                                functions.add(factory.getClass() == LengthStrFunctionFactory.class ? replacement : factory);
                            }
                            return functions;
                        }
                    };
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                // the replacement declares its own route, its function, not the builtin's operation, so the batch engine
                // evaluates its function, as legacy does: 100 + length('1')
                final String sql = "select length(x::string) from long_sequence(2)";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(queryEngine);
                    try (var factory = CairoEngine.select(compiler, sql, context); var cursor = factory.getCursor(context)) {
                        for (int i = 0; i < 2; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(101, cursor.getRecord().getInt(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    private static void assertKnownTableFunctionMetadata(String signature, RecordMetadata meta) {
        switch (signature) {
            case "long_sequence(v)" -> {
                Assert.assertEquals(1, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("x", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.LONG, meta.getColumnType(0));
            }
            case "generate_series(LL)", "generate_series(LLL)" -> {
                Assert.assertEquals(1, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("generate_series", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.LONG, meta.getColumnType(0));
            }
            case "generate_series(DD)", "generate_series(DDD)" -> {
                Assert.assertEquals(1, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("generate_series", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.DOUBLE, meta.getColumnType(0));
            }
            case "generate_series(NNL)", "generate_series(NNS)" -> {
                Assert.assertEquals(1, meta.getColumnCount());
                Assert.assertEquals(0, meta.getTimestampIndex());
                Assert.assertEquals("generate_series", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, meta.getColumnType(0));
            }
            case "read_parquet(s)", "read_parquet(st)", "parquet_scan(s)", "parquet_scan(st)" -> {
                Assert.assertEquals(2, meta.getColumnCount());
                Assert.assertEquals(1, meta.getTimestampIndex());
                Assert.assertEquals("x", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.LONG, meta.getColumnType(0));
                Assert.assertEquals("ts", meta.getColumnName(1));
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, meta.getColumnType(1));
            }
            case "read_csv(ssts)" -> {
                Assert.assertEquals(2, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("x", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.LONG, meta.getColumnType(0));
                Assert.assertEquals("ts", meta.getColumnName(1));
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, meta.getColumnType(1));
            }
            case "files(s)" -> {
                Assert.assertEquals(4, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("path", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.VARCHAR, meta.getColumnType(0));
                Assert.assertEquals("diskSize", meta.getColumnName(1));
                Assert.assertEquals(ColumnType.LONG, meta.getColumnType(1));
                Assert.assertEquals("diskSizeHuman", meta.getColumnName(2));
                Assert.assertEquals(ColumnType.STRING, meta.getColumnType(2));
                Assert.assertEquals("modifiedTime", meta.getColumnName(3));
                Assert.assertEquals(ColumnType.DATE, meta.getColumnType(3));
            }
            case "table_columns(s)" -> {
                Assert.assertEquals(11, meta.getColumnCount());
                Assert.assertEquals(-1, meta.getTimestampIndex());
                Assert.assertEquals("column", meta.getColumnName(0));
                Assert.assertEquals(ColumnType.STRING, meta.getColumnType(0));
                Assert.assertEquals("type", meta.getColumnName(1));
                Assert.assertEquals(ColumnType.STRING, meta.getColumnType(1));
                Assert.assertEquals("indexed", meta.getColumnName(2));
                Assert.assertEquals(ColumnType.BOOLEAN, meta.getColumnType(2));
            }
            default -> {
            }
        }
    }

    private static String factoryName(FunctionFactoryDescriptor overload) {
        final String name = overload.getImplementation().getClass().getName();
        final String prefix = "io.questdb.griffin.engine.functions.";
        return name.startsWith(prefix) ? name.substring(prefix.length()) : name;
    }

    private static String tableFunctionCall(String signature) {
        if (signature.endsWith("()")) {
            return signature;
        }
        final String arguments = switch (signature) {
            case "files(s)" -> "'.'";
            case "glob(s)" -> "'*.parquet'";
            case "parquet_scan(s)", "read_parquet(s)" -> "'registry.parquet'";
            case "parquet_scan(st)", "read_parquet(st)" -> "'registry.parquet', true";
            case "read_csv(s)" -> "'registry.csv'";
            case "read_csv(ss)" -> "'registry.csv', ','";
            case "read_csv(sst)" -> "'registry.csv', ',', true";
            case "read_csv(ssts)" -> "'registry.csv', ',', true, 'x LONG, ts TIMESTAMP'";
            case "wal_transactions(s)", "table_columns(s)", "table_partitions(s)" -> "'registry_wal'";
            case "generate_series(DD)" -> "1::DOUBLE, 2::DOUBLE";
            case "generate_series(DDD)" -> "1::DOUBLE, 2::DOUBLE, 0.5::DOUBLE";
            case "generate_series(LL)" -> "1L, 2L";
            case "generate_series(LLL)" -> "1L, 2L, 1L";
            case "generate_series(NNL)" -> "0::TIMESTAMP, 100::TIMESTAMP, 1L";
            case "generate_series(NNS)" -> "0::TIMESTAMP, 100::TIMESTAMP, '1s'::STRING";
            case "information_schema._pg_expandarray(V)" -> "ARRAY[1.0]";
            case "long_sequence(v)" -> "1L";
            case "sleep(D)", "test_fiber_sleep(D)" -> "0::DOUBLE";
            default -> throw new AssertionError("missing compile arguments for " + signature);
        };
        return signature.substring(0, signature.indexOf('(') + 1) + arguments + ')';
    }

    private static CairoEngine engineWith(Class<? extends FunctionFactory> replaced, FunctionFactory factory) {
        return new CairoEngine(configuration) {
            @Override
            public Iterable<FunctionFactory> getFunctionFactories() {
                final var functions = new ArrayList<FunctionFactory>();
                for (FunctionFactory builtin : super.getFunctionFactories()) {
                    if (builtin.getClass() != replaced) {
                        functions.add(builtin);
                    }
                }
                functions.add(factory);
                return functions;
            }
        };
    }

    /**
     * Whether {@code overload} declares its batch route: an extension, a random generator, a record-free call or an operation.
     */
    private static boolean hasRoute(FunctionFactoryDescriptor overload) {
        final FunctionFactory implementation = overload.getImplementation();
        return implementation instanceof HostFunctionFactory || implementation instanceof RndFunctionFactory
                || implementation instanceof RecordFreeFunctionFactory || overload.getScalarLowering() != null;
    }

    private static long routeGeoHash() {
        try {
            return GeoHashes.fromString("u33d8b");
        } catch (NumericException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The scalar overloads of the registry the sweep calls: no aggregate, window or table function, and none whose call
     * has effects beyond its value (it sleeps, crashes, cancels, reloads, waits, or is a test hook).
     */
    private static ObjList<FunctionFactoryDescriptor> scalarOverloads() {
        final TreeMap<String, FunctionFactoryDescriptor> sorted = new TreeMap<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final FunctionFactory factory = overload.getFactory();
                if (!factory.isGroupBy() && !factory.isWindow() && !factory.isCursor() && !ROUTE_SWEEP_EXCLUDED.contains(name)
                        && !factory.getClass().getName().startsWith("io.questdb.griffin.engine.functions.test.")) {
                    sorted.put(factory.getSignature() + ' ' + factory.getClass().getName(), overload);
                }
            }
        });
        final ObjList<FunctionFactoryDescriptor> overloads = new ObjList<>();
        sorted.values().forEach(overloads::add);
        return overloads;
    }

    /**
     * A factory the registry does not ship, which supplies its batch kernel through the public extension interface.
     */
    private static final class OffsetLengthFactory extends LengthStrFunctionFactory implements HostFunctionFactory {
        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            return new OffsetLength(args.getQuick(0));
        }
    }

    /**
     * A replacement of the builtin LENGTH of STRING whose kernel is its own function: it declares no scalar lowering of
     * its own, so it inherits none of the builtin's.
     */
    private static final class OffsetLengthReplacement extends LengthStrFunctionFactory implements HostFunctionFactory {
        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            return new OffsetLength(args.getQuick(0));
        }
    }

    private static final class RenamedAdd extends AddIntFunctionFactory {
        @Override
        public ScalarLowering.Operation getScalarLowering() {
            return ScalarLowering.Operation.ADD_INT;
        }

        @Override
        public String getSignature() {
            return "renamed_add(II)";
        }
    }

    private static final class OffsetLength extends IntFunction implements UnaryFunction {
        private final Function argument;

        private OffsetLength(Function argument) {
            this.argument = argument;
        }

        @Override
        public Function getArg() {
            return argument;
        }

        @Override
        public int getInt(Record record) {
            return 100 + argument.getStrLen(record);
        }
    }

    @FunctionalInterface
    private interface RouteBind {
        void set(BindVariableService service, int index) throws SqlException;
    }

    /**
     * How the sweep spells an argument of a signature type: a column of the sweep table, an alternative column of
     * another width or precision of the type, constants, the first of which a bind variable also holds; null where the
     * type has no such spelling. A column of an INTERVAL is a call over timestamp columns, and a sub-query reads a
     * column of the type the call compares it with.
     */
    private record RouteType(int tag, String typeName, @Nullable String column, @Nullable String alternative,
                             String[] constants,
                             @Nullable RouteBind bind) {
        // the constants of text arguments: the operands of parsers, units, zones, patterns, addresses and paths
        private static final String[] TEXT_CONSTANTS = {"'abc'", "'d'", "'1h'", "'year'", "'Europe/London'", "'00:15'", "'yyyy-MM-dd'",
                "'1.2.3.4'", "'1.2.3.0/24'", "'255.255.0.0'", "'u33'", "'0x01'", "'11111111-2222-3333-4444-555555555555'", "'3'", "'.a'",
                "'2024-01-02T03:04:05.123456Z'", "''", "NULL"};

        static @Nullable RouteType of(int tag, boolean isArray) {
            if (isArray) {
                return tag == ColumnType.DOUBLE ? new RouteType(ColumnType.ARRAY, "DOUBLE[]", "c_arr", null, new String[]{"ARRAY[1.0, 2.0]"}, null) : null;
            }
            return switch (tag) {
                case ColumnType.BOOLEAN ->
                        new RouteType(tag, "BOOLEAN", "c_bool", null, new String[]{"true"}, (s, i) -> s.setBoolean(i, true));
                case ColumnType.BYTE ->
                        new RouteType(tag, "BYTE", "c_byte", null, new String[]{"1::BYTE"}, (s, i) -> s.setByte(i, (byte) 1));
                case ColumnType.SHORT ->
                        new RouteType(tag, "SHORT", "c_short", null, new String[]{"2::SHORT"}, (s, i) -> s.setShort(i, (short) 2));
                case ColumnType.CHAR ->
                        new RouteType(tag, "CHAR", "c_char", null, new String[]{"'a'", "'d'", "'t'", "'1'"}, (s, i) -> s.setChar(i, 'a'));
                case ColumnType.INT ->
                        new RouteType(tag, "INT", "c_int", null, new String[]{"3", "30", "-1", "NULL"}, (s, i) -> s.setInt(i, 3));
                case ColumnType.LONG ->
                        new RouteType(tag, "LONG", "c_long", null, new String[]{"4::LONG", "NULL::LONG"}, (s, i) -> s.setLong(i, 4));
                case ColumnType.DATE ->
                        new RouteType(tag, "DATE", "c_date", null, new String[]{"'2024-01-02'::DATE"}, (s, i) -> s.setDate(i, 1_704_153_600_000L));
                case ColumnType.TIMESTAMP -> new RouteType(tag, "TIMESTAMP", "c_ts", "c_tsn",
                        new String[]{"'2024-01-02T03:04:05.123456Z'::TIMESTAMP", "'2024-01-01'::TIMESTAMP"}, (s, i) -> s.setTimestamp(i, 1_704_164_645_123_456L));
                case ColumnType.FLOAT ->
                        new RouteType(tag, "FLOAT", "c_float", null, new String[]{"CAST(1.5 AS FLOAT)"}, (s, i) -> s.setFloat(i, 1.5f));
                case ColumnType.DOUBLE ->
                        new RouteType(tag, "DOUBLE", "c_double", null, new String[]{"2.5", "NULL::DOUBLE"}, (s, i) -> s.setDouble(i, 2.5));
                case ColumnType.STRING ->
                        new RouteType(tag, "STRING", "c_str", null, TEXT_CONSTANTS, (s, i) -> s.setStr(i, "abc"));
                case ColumnType.VARCHAR ->
                        new RouteType(tag, "VARCHAR", "c_varchar", null, varchar(TEXT_CONSTANTS), (s, i) -> s.setVarchar(i, new Utf8String("abc")));
                case ColumnType.SYMBOL ->
                        new RouteType(tag, "SYMBOL", "c_sym", "c_isym", new String[]{"'abc'::SYMBOL"}, null);
                case ColumnType.LONG256 ->
                        new RouteType(tag, "LONG256", "c_l256", null, new String[]{"'0x01'::LONG256"}, (s, i) -> s.setLong256(i, 1, 0, 0, 0));
                case ColumnType.LONG128 ->
                        new RouteType(tag, "LONG128", "c_l128", null, new String[]{"to_long128(1, 2)"}, null);
                case ColumnType.GEOHASH ->
                        new RouteType(tag, "GEOHASH(6c)", "c_geo", "c_sgeo", new String[]{"#u33d8b", "#u3"},
                                (s, i) -> s.setGeoHash(i, ROUTE_GEOHASH, ColumnType.getGeoHashTypeWithBits(30)));
                case ColumnType.BINARY ->
                        new RouteType(tag, "BINARY", "c_bin", null, new String[]{"NULL::BINARY"}, null);
                case ColumnType.UUID ->
                        new RouteType(tag, "UUID", "c_uuid", null, new String[]{"'11111111-2222-3333-4444-555555555555'::UUID"},
                                (s, i) -> s.setUuid(i, 0x4444_5555_5555_5555L, 0x1111_1111_2222_3333L));
                case ColumnType.IPv4 ->
                        new RouteType(tag, "IPV4", "c_ip", null, new String[]{"'1.2.3.4'::IPV4"}, (s, i) -> s.setIPv4(i, "1.2.3.4"));
                case ColumnType.DECIMAL ->
                        new RouteType(tag, "DECIMAL(18,4)", "c_dec", "c_wdec", new String[]{"'1.25'::DECIMAL(18,4)", "2"},
                                (s, i) -> s.setDecimal(i, 0, 0, 0, 12_500, ColumnType.getDecimalType(18, 4)));
                case ColumnType.INTERVAL ->
                        new RouteType(tag, "INTERVAL", "interval(c_ts, c_ts)", "interval(c_tsn, c_tsn)",
                                new String[]{"interval('2024-01-01', '2024-01-02')"}, null);
                case ColumnType.NULL -> new RouteType(tag, "NULL", null, null, new String[]{"NULL"}, null);
                case ColumnType.ARRAY_STRING ->
                        new RouteType(tag, "text[]", null, null, new String[]{"'{abc,d}'::text[]"}, null);
                case ColumnType.REGCLASS ->
                        new RouteType(tag, "regclass", null, null, new String[]{"'sweep'::regclass"}, null);
                case ColumnType.REGPROCEDURE ->
                        new RouteType(tag, "regprocedure", null, null, new String[]{"'abc'::regprocedure"}, null);
                default -> null;
            };
        }

        /**
         * The sub-query that reads a column of {@code partner}, the type of the operand the call compares it with.
         */
        static RouteType subquery(@Nullable RouteType partner) {
            final String column = partner == null || partner.column == null ? "c_ts" : partner.column;
            return new RouteType(ColumnType.CURSOR, "CURSOR", null, null, new String[]{"(SELECT " + column + " FROM sweep LIMIT 4, 5)"}, null);
        }

        private static String[] varchar(String[] constants) {
            final String[] varchars = new String[constants.length];
            for (int i = 0; i < constants.length; i++) {
                varchars[i] = constants[i] + "::VARCHAR";
            }
            return varchars;
        }
    }

    /**
     * A call of the sweep: its SQL and the bind variables it reads.
     */
    private static final class RouteCall {
        // the element types of a variadic argument list
        private static final int[] ELEMENT_TYPES = {ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.STRING,
                ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.LONG256, ColumnType.LONG128, ColumnType.GEOHASH, ColumnType.BINARY,
                ColumnType.UUID, ColumnType.IPv4, ColumnType.DECIMAL, ColumnType.INTERVAL};
        private final ObjList<RouteBind> binds = new ObjList<>();
        private final String sql;

        private RouteCall(String sql, ObjList<RouteBind> binds) {
            this.sql = sql;
            this.binds.addAll(binds);
        }

        /**
         * The calls of {@code overload}, one per spelling of its arguments, each spelling once.
         */
        static void of(FunctionFactoryDescriptor overload, ObjList<RouteCall> calls) {
            final int count = overload.getSigArgCount();
            final boolean isVariadic = count > 0 && overload.getArgType(count - 1) == ColumnType.VAR_ARG;
            final ObjList<RouteType> fixed = new ObjList<>();
            final IntList constants = new IntList();
            int subqueries = 0;
            for (int i = 0, n = isVariadic ? count - 1 : count; i < n; i++) {
                final int flags = overload.getArgTypeWithFlags(i);
                final int tag = overload.getArgType(i);
                if (tag == ColumnType.CURSOR) {
                    fixed.add(null);
                    constants.add(1);
                    subqueries++;
                    continue;
                }
                final RouteType type = RouteType.of(tag, FunctionFactoryDescriptor.isArray(flags));
                if (type == null) {
                    return;
                }
                fixed.add(type);
                constants.add(FunctionFactoryDescriptor.isConstant(flags) ? 1 : 0);
            }
            if (subqueries > 0) {
                RouteType partner = null;
                for (int i = 0, n = fixed.size(); i < n && partner == null; i++) {
                    partner = fixed.getQuick(i);
                }
                for (int i = 0, n = fixed.size(); i < n; i++) {
                    if (fixed.getQuick(i) == null) {
                        fixed.setQuick(i, RouteType.subquery(partner));
                    }
                }
            }
            final TreeSet<String> spelled = new TreeSet<>();
            if (!isVariadic) {
                spell(overload, fixed, constants, calls, spelled);
                return;
            }
            // an array subscript reads the indexes of its leading dimensions alone
            if (overload.getName().equals("[]")) {
                spell(overload, fixed, constants, calls, spelled);
                return;
            }
            final boolean isConstantList = FunctionFactoryDescriptor.isConstant(overload.getArgTypeWithFlags(count - 1));
            final ObjList<RouteType> elements = new ObjList<>();
            // a list of the type of the first argument, as IN and WITHIN read, and of each type
            if (fixed.size() > 0) {
                elements.add(fixed.getQuick(0));
            }
            for (int elementType : ELEMENT_TYPES) {
                elements.add(RouteType.of(elementType, false));
            }
            elements.add(RouteType.of(ColumnType.DOUBLE, true));
            for (int e = 0, m = elements.size(); e < m; e++) {
                final ObjList<RouteType> types = new ObjList<>();
                types.addAll(fixed);
                final IntList flags = new IntList();
                flags.addAll(constants);
                for (int i = 0; i < 2; i++) {
                    types.add(elements.getQuick(e));
                    flags.add(isConstantList ? 1 : 0);
                }
                spell(overload, types, flags, calls, spelled);
            }
        }

        private static void add(FunctionFactoryDescriptor overload, ObjList<RouteType> types, ObjList<String> args, ObjList<RouteBind> binds,
                                ObjList<RouteCall> calls, TreeSet<String> spelled) {
            final String expression = format(overload, types, args);
            if (expression != null && spelled.add(expression)) {
                calls.add(new RouteCall("SELECT " + expression + " v FROM sweep", binds));
            }
        }

        private static void spell(FunctionFactoryDescriptor overload, ObjList<RouteType> types, IntList constants, ObjList<RouteCall> calls,
                                  TreeSet<String> spelled) {
            final int n = types.size();
            int first = -1;
            for (int i = 0; i < n && first < 0; i++) {
                if (constants.getQuick(i) == 0) {
                    first = i;
                }
            }
            // all columns, all alternative columns, the first argument a column, all bind variables, the first argument a
            // constant; each with the first constant of each type
            for (int spelling = 0; spelling < 5; spelling++) {
                final ObjList<String> args = new ObjList<>();
                final ObjList<RouteBind> binds = new ObjList<>();
                for (int i = 0; i < n; i++) {
                    final RouteType type = types.getQuick(i);
                    String arg = null;
                    if (constants.getQuick(i) == 0) {
                        arg = switch (spelling) {
                            case 0 -> type.column;
                            case 1 -> type.alternative != null ? type.alternative : type.column;
                            case 2 -> i == first ? type.column : null;
                            case 3 -> type.bind != null ? "$" + (binds.size() + 1) : null;
                            default -> i == first ? null : type.column;
                        };
                        if (spelling == 3 && arg != null) {
                            binds.add(type.bind);
                        }
                    }
                    args.add(arg != null ? arg : type.constants[0]);
                }
                add(overload, types, args, binds, calls, spelled);
            }
            if (first < 0) {
                return;
            }
            // the first non-constant argument a column of each type the call converts to its type, the others columns
            final RouteType declared = types.getQuick(first);
            for (int elementType : ELEMENT_TYPES) {
                final RouteType other = RouteType.of(elementType, false);
                if (other == null || other.column == null || elementType == declared.tag || declared.tag == ColumnType.ARRAY
                        || ColumnType.overloadDistance((short) elementType, (short) declared.tag) == ColumnType.OVERLOAD_NONE) {
                    continue;
                }
                final ObjList<String> args = new ObjList<>();
                for (int i = 0; i < n; i++) {
                    final RouteType type = types.getQuick(i);
                    args.add(i == first ? other.column : constants.getQuick(i) == 0 && type.column != null ? type.column : type.constants[0]);
                }
                final ObjList<RouteType> converted = new ObjList<>();
                converted.addAll(types);
                converted.setQuick(first, other);
                add(overload, converted, args, new ObjList<>(), calls, spelled);
            }
            // each other constant of each argument, with the first argument a column and the others their first constant,
            // and of every argument of the type at once
            for (int i = 0; i < n; i++) {
                final RouteType type = types.getQuick(i);
                for (int c = 1; c < type.constants.length; c++) {
                    final ObjList<String> args = new ObjList<>();
                    for (int j = 0; j < n; j++) {
                        final RouteType other = types.getQuick(j);
                        args.add(j == i ? type.constants[c] : j == first && other.column != null ? other.column : other.constants[0]);
                    }
                    add(overload, types, args, new ObjList<>(), calls, spelled);
                    final ObjList<String> same = new ObjList<>();
                    for (int j = 0; j < n; j++) {
                        final RouteType other = types.getQuick(j);
                        same.add(j == first && other.column != null ? other.column : other.tag == type.tag ? type.constants[c] : other.constants[0]);
                    }
                    add(overload, types, same, new ObjList<>(), calls, spelled);
                }
            }
        }

        /**
         * The SQL of a call of {@code overload} over {@code args}, or null for a call the sweep does not spell.
         */
        private static @Nullable String format(FunctionFactoryDescriptor overload, ObjList<RouteType> types, ObjList<String> args) {
            final String name = overload.getName();
            final int n = args.size();
            switch (name) {
                case "cast":
                    return n == 2 ? "CAST(" + args.getQuick(0) + " AS " + types.getQuick(1).typeName + ")" : null;
                case "case":
                    return "CASE WHEN c_bool THEN " + args.getQuick(0) + " ELSE " + args.getQuick(1) + " END";
                case "switch":
                    return "CASE c_int WHEN 3 THEN " + args.getQuick(0) + " ELSE " + args.getQuick(1) + " END";
                case "in":
                    return "(" + args.getQuick(0) + " IN (" + join(args, 1) + "))";
                case "between":
                    return "(" + args.getQuick(0) + " BETWEEN " + args.getQuick(1) + " AND " + args.getQuick(2) + ")";
                case "within":
                    return "(" + args.getQuick(0) + " WITHIN (" + join(args, 1) + "))";
                case "not":
                    return "(NOT " + args.getQuick(0) + ")";
                case "<>all":
                    return "(" + args.getQuick(0) + " <> ALL(" + args.getQuick(1) + "))";
                case "[]":
                    return types.getQuick(1).tag == ColumnType.INTERVAL ? args.getQuick(0) + "[1:2]" : args.getQuick(0) + "[" + join(args, 1) + "]";
                case ".", ":", "VARCHAR":
                    return null;
                default:
                    if (Character.isLetter(name.charAt(0)) || name.charAt(0) == '_') {
                        return name.equals("and") || name.equals("or") || name.equals("like") || name.equals("ilike")
                                ? "(" + args.getQuick(0) + " " + name + " " + args.getQuick(1) + ")"
                                : name + "(" + join(args, 0) + ")";
                    }
                    return n == 1 ? "(" + name + " " + args.getQuick(0) + ")" : n == 2 ? "(" + args.getQuick(0) + " " + name + " " + args.getQuick(1) + ")" : null;
            }
        }

        private static String join(ObjList<String> args, int from) {
            final StringBuilder sb = new StringBuilder();
            for (int i = from, n = args.size(); i < n; i++) {
                sb.append(i > from ? ", " : "").append(args.getQuick(i));
            }
            return sb.toString();
        }

        /**
         * Compiles and executes the call on the batch engine. Returns {@link #ROUTE_COMPILE_ERROR} when the synthetic
         * argument combination is rejected at compile time; returns null when the call lowers to a
         * {@link BatchRecordCursorFactory} and either produces {@code expectedRows} rows cleanly (with deterministic
         * rewind when {@code checkRewind} is true) or raises a domain runtime error. Any non-batch factory, row count
         * mismatch, or rewind discrepancy is returned as a failure message, and {@link AssertionError} propagates.
         */
        @Nullable String runBatch(int expectedRows, boolean checkRewind) throws SqlException {
            bindVariableService.clear();
            for (int i = 0, n = binds.size(); i < n; i++) {
                binds.getQuick(i).set(bindVariableService, i);
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compileBatch()) {
                if (factory == null) {
                    return ROUTE_COMPILE_ERROR;
                }
                if (!(factory.getBaseFactory() instanceof BatchRecordCursorFactory)) {
                    return "non-batch factory: " + factory.getBaseFactory().getClass().getName();
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordMetadata metadata = factory.getMetadata();
                    final StringSink first = new StringSink();
                    int count = 0;
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), metadata, first, true);
                        count++;
                    }
                    if (expectedRows >= 0 ? count != expectedRows : (count <= 0 || count > 9)) {
                        return "row count mismatch: expected " + (expectedRows >= 0 ? expectedRows : "1..9") + ", got " + count;
                    }
                    if (checkRewind) {
                        cursor.toTop();
                        final StringSink second = new StringSink();
                        int secondCount = 0;
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), metadata, second, true);
                            secondCount++;
                        }
                        if (secondCount != count || !Chars.equals(first, second)) {
                            return "rewind mismatch:\nfirst:\n" + first + "second:\n" + second;
                        }
                    }
                    return null;
                }
            } catch (SqlException | RuntimeException e) {
                return null;
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                bindVariableService.clear();
            }
        }

        private @Nullable RecordCursorFactory compileBatch() {
            try {
                return select(sql);
            } catch (SqlException | CairoException | ImplicitCastException | UnsupportedOperationException e) {
                return null;
            }
        }
    }
}
