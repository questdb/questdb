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
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.date.GenerateSeriesLongRecordCursorFactory;
import io.questdb.griffin.engine.functions.groupby.ApproxPercentileLongGroupByDefaultFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstSymbolGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxDoubleLongGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstSymbolGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.IsLongOrderedGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MaxLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxLongGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumDecimalGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestConstructionCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;


public class BatchEngineGroupByTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String sql = "SELECT a_long, a_int, count() c, string_agg(a_varchar, ',') s FROM all_types";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while aggregating");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                long rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.fail("expected cancellation while emitting");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertEquals(2_047, rowCount);
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String expected;
                try (RecordCursorFactory legacy = select(sql)) {
                    expected = printSorted(legacy, true);
                }
                TestUtils.assertEquals(expected, printSorted(factory, true));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testAggregateColumnAddedAfterData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE t ADD COLUMN d DOUBLE");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-02T01:00:00.000000Z', 3, 'v3', 'x', 3.5),
                    ('2024-01-03T00:00:00.000000Z', 4, 'v4', 'x', 4.5),
                    ('2024-01-03T01:00:00.000000Z', 5, NULL, NULL, NULL)
                    """);
            final String sql = "SELECT s, count() c, count(v) cv, sum(d) sd, first(v) fv, sum(a) sa FROM t";
            final String expected = """
                    s\tc\tcv\tsd\tfv\tsa
                    \t3\t0\tnull\t\t8
                    x\t2\t2\t8.0\tv3\t7
                    """;
            assertBatchUnordered(sql, expected);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertParquetPartitions("t", 2);
            assertBatchUnordered(sql, expected);
            assertBatch("SELECT count(v) cv, sum(d) sd, last_not_null(s) ls FROM t", "cv\tsd\tls\n2\t8.0\tx\n", null);
        });
    }

    @Test
    public void testAggregateEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, d DOUBLE, s SYMBOL, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            final String keyless = "SELECT count() c, count(a) ca, sum(a) sa, avg(d) ad, min(v) mv, first(a) fa, count_distinct(s) cd, string_agg(v, ',') sg FROM t";
            final String keylessExpected = "c\tca\tsa\tad\tmv\tfa\tcd\tsg\n0\t0\tnull\tnull\t\tnull\t0\t\n";
            assertBatch(keyless, keylessExpected, null);
            assertBatch("SELECT s, count() c FROM t", "s\tc\n", null);
            assertBatch("SELECT * FROM (SELECT count() c FROM t) WHERE c > 0", "c\n", null);
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 1.0, 'x', 'v')");
            assertBatch(keyless + " WHERE a > 1", keylessExpected, null);
            assertBatch("SELECT s, count() c FROM t WHERE a > 1", "s\tc\n", null);
            // A DISTINCT of constants returns its row over no input rows, as legacy does.
            assertBatchMatchesLegacy("SELECT DISTINCT 1 AS k FROM t WHERE a > 1", null);
            assertBatchMatchesLegacy("SELECT DISTINCT 1 AS k FROM t", null);
        });
    }

    @Test
    public void testAggregateFunctionsOfEveryFamilyMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String aggregates = """
                    count() c, count(a_int) c_int, count(a_varchar) c_varchar, count(a_symbol) c_symbol,
                    sum(a_int) s_int, sum(a_long) s_long, sum(a_double) s_double, sum(a_float) s_float,
                    sum(a_decimal64) s_decimal64, sum(a_decimal128) s_decimal128, sum(a_long256) s_long256,
                    avg(a_int) av_int, avg(a_double) av_double, avg(a_decimal32) av_decimal32,
                    min(a_int) mi_int, max(a_long) ma_long, min(a_double) mi_double, max(a_float) ma_float,
                    min(a_varchar) mi_varchar, max(a_string) ma_string, min(a_date) mi_date, max(ts) ma_ts,
                    min(a_char) mi_char, max(a_ipv4) ma_ipv4, max(a_decimal256) ma_decimal256,
                    first(a_int) f_int, last(a_int) l_int, first(a_varchar) f_varchar, last(a_string) l_string,
                    first(a_uuid) f_uuid, last(a_long256) l_long256, first(a_geobyte) f_geobyte, last(a_geolong) l_geolong,
                    first(a_array) f_array, first(a_symbol) f_symbol, last(a_symbol) l_symbol, first(a_decimal256) f_decimal256,
                    last(a_boolean) l_boolean, first(a_byte) f_byte, last(a_short) l_short, first(a_ipv4) f_ipv4,
                    first_not_null(a_int) fnn_int, last_not_null(a_varchar) lnn_varchar, first_not_null(a_symbol) fnn_symbol,
                    count_distinct(a_int) cd_int, count_distinct(a_long) cd_long, count_distinct(a_varchar) cd_varchar,
                    count_distinct(a_string) cd_string, count_distinct(a_uuid) cd_uuid, count_distinct(a_ipv4) cd_ipv4,
                    count_distinct(a_long256) cd_long256, count_distinct(a_symbol) cd_symbol,
                    string_agg(a_varchar, ',') sa_varchar, string_distinct_agg(a_string, ',') sda,
                    ksum(a_double) ks, nsum(a_double) ns, stddev(a_double) sd, variance(a_double) var,
                    bit_and(a_long) ba, bit_or(a_int) bo, bit_xor(a_byte) bx, bool_and(a_boolean) band, bool_or(a_boolean) bor,
                    mode(a_symbol) mo_symbol, mode(a_long) mo_long, approx_percentile(a_double, 0.5) ap,
                    approx_count_distinct(a_long) acd, corr(a_double, a_float) co, covar_samp(a_double, a_float) cov,
                    arg_max(a_varchar, a_double) am, weighted_avg(a_double, a_float) wa,
                    geomean(a_double) gm, percentile_cont(a_double, 0.5) pc, twap(a_double, ts) tw, vwap(a_double, a_float) vw,
                    array_elem_sum(a_array) aes, isOrdered(a_long) io
                    """;
            assertBatchSumsMatchLegacy("SELECT a_symbol, array_agg(a_double) aa, " + aggregates + " FROM all_types", AbstractBatchEngineTest::sortedRows);
            assertBatchSumsMatchLegacy("SELECT a_boolean, a_geobyte, array_agg(a_double) aa, " + aggregates + " FROM all_types WHERE a_int > 0", AbstractBatchEngineTest::sortedRows);
            assertBatchSumsMatchLegacy("SELECT " + aggregates + " FROM all_types", AbstractBatchEngineTest::sortedRows);
            assertBatchMatchesLegacyUnordered("SELECT a_boolean, a_geobyte, string_agg(a_string, ';') sa_string FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT array_agg(a_double) aa, count() c FROM all_types WHERE a_int > 900");
            // SYMBOL aggregates over symbols without a static table.
            assertBatchMatchesLegacyUnordered("SELECT a_boolean, first(a_int::symbol) f, last(a_long::symbol) l, mode(a_short::symbol) m FROM all_types");
        });
    }

    @Test
    public void testAggregateHdrFailuresMatchLegacy() throws Exception {
        // a value that a histogram cannot record fails the aggregation with legacy's first error: a negative value, a
        // DOUBLE too large for any range, values too far apart for one range, a subnormal value whose range scales it
        // past the counts, flat or sparse, alone or after other values; a percentile of an array outside [0, 1] fails the
        // cell of each group with values, and a single one outside it fails the execution as it opens, at the
        // function's position, through a bind variable too. The aggregation runs again after each failure
        assertMemoryLeak(() -> {
            execute(aggregateHdrTable("hdr", 5_000, "HOUR"));
            final String[][] failures = {
                    {"SELECT approx_percentile(d - 500, 0.5) FROM hdr", "Negative values cannot be recorded"},
                    {"SELECT k, approx_median(d - 500, 4) FROM hdr", "Negative values cannot be recorded"},
                    {"SELECT approx_median(CASE WHEN id = 1_000 THEN 1e308 ELSE d END, 2) FROM hdr", "Values above 4.49423283715579E307 cannot be recorded"},
                    {"SELECT k, approx_percentile(CASE WHEN id % 2 = 0 THEN 1e-300 ELSE 1e300 END, 0.5, 3) FROM hdr",
                            "Cannot resize histogram covered range beyond (1L << 63) / (1L << 10) - 1."},
                    {"SELECT approx_median(CASE WHEN id = 1 THEN 4.9e-324 END) FROM hdr", "Caused by: Array index out of range: "},
                    {"SELECT approx_median(CASE WHEN id = 1 THEN 4.9e-324 END, 5) FROM hdr", "Caused by: [-1] Attempting access at index "},
                    {"SELECT approx_median(CASE WHEN id = 1 THEN 1e-299 WHEN id = 2 THEN 3.9e-311 END, 2) FROM hdr",
                            "Caused by: [-1] index out of covered value range"},
                    {"SELECT approx_percentile(l - 5_000_000, 0.5, 4) FROM hdr", "Histogram recorded value cannot be negative."},
                    {"SELECT k, approx_median(l - 5_000_000, 1) FROM hdr", "Histogram recorded value cannot be negative."},
                    {"SELECT approx_percentile(l, ARRAY[0.5, NULL], 3) FROM hdr", "[33] invalid percentile [expected=range(0.0, 1.0), actual=NaN]"},
                    {"SELECT k, approx_percentile(d, ARRAY[0.5, 1.5], 5) FROM hdr", "[36] invalid percentile [expected=range(0.0, 1.0), actual=1.5]"},
                    {"SELECT k, approx_percentile(d, 1.5, 3) FROM hdr", "[10] percentile must be between 0.0 and 1.0"},
                    {"SELECT approx_percentile(d, $1) FROM hdr", "[7] percentile must be between 0.0 and 1.0"}
            };
            bindVariableService.clear();
            bindVariableService.setDouble(0, -0.5);
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] failure : failures) {
                    final String expected = aggregateSeqFailure(failure[0]);
                    TestUtils.assertContains(failure[0], expected, failure[1]);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(failure[0], expected, aggregateSeqFailure(failure[0]));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    if (!failure[1].endsWith("percentile must be between 0.0 and 1.0")) {
                        Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                    }
                    assertAggregateKernelMatchesLegacy("SELECT k, approx_median(d, 3), approx_percentile(l, 0.25, 5) FROM hdr WHERE id < 100");
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateHdrHeapIsBoundedAndFreed() throws Exception {
        // the histograms charge the query's tracker with what their counts take and give everything back as the
        // execution ends: sparse counts hold a few hundred bytes for a group of two values at precision 5, whose flat
        // counts would take 12 MB, a histogram over more distinct values than a quarter of its indexes turns flat and
        // frees the sparse counts it outgrew, and over the same values eight times the rows hold the same bytes
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hdr_groups AS (SELECT x % 10_000 g, 1 + rnd_double() d FROM long_sequence(20_000))");
            final int distinct = 100_000;
            execute("CREATE TABLE hdr_small AS (SELECT x l FROM long_sequence(" + distinct + "))");
            execute("CREATE TABLE hdr_large AS (SELECT x % " + distinct + " + 1 l FROM long_sequence(" + 8 * distinct + "))");
            final long chunk = configuration.getGroupByAllocatorDefaultChunkSize();
            // the flat counts of LONG values up to 262_144 at precision 5: one bucket of twice 131_072 indexes
            final long flatBytes = 8L * 262_144;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final long sparse = aggregateHdrHeldBytes("SELECT g, approx_percentile(d, 0.5, 5) FROM hdr_groups");
                Assert.assertTrue(sparse + " bytes", sparse >= 10_000L * 88);
                Assert.assertTrue(sparse + " bytes", sparse <= 10_000L * 512 + 2 * chunk);
                final long small = aggregateHdrHeldBytes("SELECT approx_median(l, 5) FROM hdr_small");
                Assert.assertEquals(small, aggregateHdrHeldBytes("SELECT approx_median(l, 5) FROM hdr_large"));
                Assert.assertTrue(small + " bytes", small >= flatBytes);
                Assert.assertTrue(small + " bytes", small <= flatBytes + flatBytes / 2 + 2 * chunk);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertAggregateKernelMatchesLegacy("SELECT approx_median(l, 5) a, approx_percentile(l, 0.99, 3) b FROM hdr_large");
        });
    }

    @Test
    public void testAggregateHdrMatchLegacyInEveryMode() throws Exception {
        // every routed signature of approx_percentile() and approx_median() over LONG and DOUBLE values at each precision,
        // keyless and keyed at low and high cardinality, over all rows, the rows of a filter, a few rows of each batch,
        // one row and none, over computed values, constants, a precision the binder folds and a percentile of a bind
        // variable, in a sub-query, a CTE, a join and grouping sets, runs on kernels and returns legacy's rows
        assertMemoryLeak(() -> {
            execute(aggregateHdrTable("hdr", 20_000, "HOUR"));
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.75);
            final String computed = "approx_median(d * 2, 3) a, approx_percentile(l + 1, 0.5, 4) b, approx_percentile(CASE WHEN k > 2 THEN d END, ARRAY[0.5, 0.9], 5) c, "
                    + "approx_median(p::DOUBLE, 1 + 2) e, approx_percentile(p % 1_000, 0.5, 2::INT) f, approx_percentile(CASE WHEN k > 3 THEN l END, ARRAY[0.1], 1) g";
            final String constants = "approx_median(5.5, 3) a, approx_percentile(9L, 0.5, 4) b, approx_percentile(d, $1, 3) c, approx_percentile(l, $1, 5) e, "
                    + "approx_percentile(d, $1) f, approx_median(0.0, 0) g, approx_percentile(2.5, ARRAY[0.5], 4) h";
            for (String sql : new String[]{
                    "SELECT " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id % 13 = 0",
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr",
                    "SELECT h, " + AGGREGATE_HDR_LOW_PRECISION_CALLS + " FROM hdr",
                    "SELECT k, h % 3 hh, " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id % 3 <> 0",
                    // about 7 rows of each batch, then one row of each batch
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id % 293 = 0",
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id % 2_048 = 0",
                    "SELECT " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id < 0",
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id < 0",
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr WHERE id = 5",
                    "SELECT " + computed + " FROM hdr WHERE id % 7 = 0",
                    "SELECT k, " + computed + " FROM hdr",
                    "SELECT " + constants + " FROM hdr WHERE id % 11 = 0",
                    "SELECT k, " + constants + " FROM hdr WHERE id % 7 = 0"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT k, approx_median(d, 4) m, approx_percentile(l, 0.9, 2) p FROM hdr) WHERE k > 2 ORDER BY k",
                    "WITH g AS (SELECT h, approx_percentile(d, 0.5, 3) p, approx_percentile(d, ARRAY[0.1, 0.9], 2) a FROM hdr) SELECT count(), sum(p), max(a[2]) FROM g",
                    "SELECT a.k, a.m, b.c FROM (SELECT k, approx_median(d, 5) m FROM hdr) a JOIN (SELECT k, count() c FROM hdr) b ON a.k = b.k ORDER BY a.k"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            final String sets = "SELECT k, h, approx_median(d, 3), approx_percentile(l, 0.5, 1), approx_percentile(d, ARRAY[0.5, 0.75], 4) FROM hdr "
                    + "WHERE id % 5 = 0 GROUP BY ROLLUP(k, h)";
            assertBatchMatchesLegacyUnordered(sets);
            Assert.assertEquals(sets, 0, aggregateKernelLegacyCalls(sets));
        });
    }

    @Test
    public void testAggregateHdrParallelModesMatchLegacy() throws Exception {
        // the histograms of LONG and DOUBLE values, of any number of digits and of one percentile or an array of them, merge
        // in parallel to legacy's serial result
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(aggregateHdrTable("hdr", 60_000, "HOUR"), context);
            final String merged = "approx_percentile(p, 0.5, 2) a, approx_median(l, 0) b, approx_percentile(l, 0.9) c, approx_median(p) e, "
                    + "approx_percentile(l, 1.0, 1) f";
            for (String sql : new String[]{
                    "SELECT " + merged + " FROM hdr WHERE id % 50 = 0",
                    "SELECT k, " + merged + " FROM hdr ORDER BY k",
                    "SELECT h, " + merged + " FROM hdr ORDER BY h",
                    "SELECT k, h, " + merged + " FROM hdr WHERE id % 3 = 0 ORDER BY k, h",
                    "SELECT k, approx_median(d) m FROM hdr ORDER BY k",
                    "SELECT h, approx_percentile(p, 0.5, 3) m FROM hdr ORDER BY h",
                    "SELECT k, approx_percentile(l, ARRAY[0.2, 0.99]) m, approx_percentile(p, 0.5) n FROM hdr ORDER BY k",
                    "SELECT k, approx_percentile(d, ARRAY[0.5], 4) m FROM hdr ORDER BY k"
            }) {
                assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                TestUtils.assertNotContains(sql, explainBatch(compiler, context, sql), "runs on one driver");
            }
        });
    }

    @Test
    public void testAggregateHdrReadColumnTopsParquetAndNewBindValues() throws Exception {
        // columns added after data exists read as NULL where the column has no data, Parquet partitions decode the
        // arguments, and a compiled query reads the percentile of each execution
        assertMemoryLeak(() -> {
            execute(aggregateHdrTable("hdr", 20_000, "HOUR"));
            execute("ALTER TABLE hdr ADD COLUMN late_d DOUBLE, late_l LONG");
            execute("INSERT INTO hdr (id, k, h, ts, late_d, late_l) SELECT 20_000 + x, (x % 7)::INT, x % 500, "
                    + "('1970-01-01T05:33:20'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, CASE WHEN x % 4 = 0 THEN NULL ELSE x / 4.0 END, "
                    + "CASE WHEN x % 5 = 0 THEN NULL ELSE x END FROM long_sequence(5_000)");
            final String late = "approx_median(late_d) a, approx_median(late_d, 5) b, approx_percentile(late_l, 0.3, 3) c, approx_median(late_l, 1) e, "
                    + "approx_percentile(late_d, ARRAY[0.1, 0.9], 4) f, approx_percentile(late_l, ARRAY[0.5]) g";
            final String[] queries = {
                    "SELECT " + late + " FROM hdr",
                    "SELECT k, " + late + " FROM hdr",
                    "SELECT k, " + AGGREGATE_HDR_CALLS + " FROM hdr"
            };
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            execute("ALTER TABLE hdr CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'");
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            final String sql = "SELECT k, approx_percentile(d, $1, 4) a, approx_percentile(l, $1) b FROM hdr ORDER BY k";
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.25);
            final String first = aggregateSeqRows(sql);
            try (RecordCursorFactory factory = aggregateSeqBatchFactory(sql)) {
                assertFactory(first, factory);
                bindVariableService.setDouble(0, 0.75);
                final String second = aggregateSeqRows(sql);
                Assert.assertNotEquals(first, second);
                assertFactory(second, factory);
            }
        });
    }

    @Test
    public void testAggregateHdrResumeAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates, and the groups resume with their histograms
        assertMemoryLeak(() -> {
            execute(aggregateHdrTable("hdr", 5_000, "HOUR"));
            // the callback reads the row id at column 0 of the rows the aggregation reads, which reference id
            final String keyless = "SELECT approx_median(CASE WHEN test_latched_counter() AND id > 0 THEN d END, 3) a, approx_percentile(l, 0.5, 5) b, "
                    + "approx_percentile(d, ARRAY[0.1, 0.9]) c FROM hdr";
            final String keyed = "SELECT k, approx_percentile(CASE WHEN test_latched_counter() AND id > 0 THEN l END, 0.9, 4) a, approx_median(d, 1) b, "
                    + "approx_percentile(p, ARRAY[0.5], 5) c FROM hdr ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateHdrShiftsRangeUpWithItsValues() throws Exception {
        // D4: a DOUBLE histogram whose first value lands above the bottom of the initial range, which starts at 2^800,
        // moves its values when a larger value shifts the range up. Legacy's DoubleHistogram scales such a range twice,
        // and reads its values back 2^n times too large; the batch engine reads them back within the precision of the
        // histogram, as an HDR histogram guarantees: the lowest equivalent value of a power of 2 is the value itself,
        // and the highest of a value is at most 10^-2 above it at 2 digits
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big (k INT, v DOUBLE)");
            execute("INSERT INTO big VALUES (1, " + Math.scalb(1.0, 805) + "), (1, " + Math.scalb(1.0, 815) + "), (2, 1e243), (2, 1e246), (3, 1e200), (3, 1e203)");
            final String sql = "SELECT k, approx_percentile(v, 0.0, 2) lo, approx_percentile(v, 1.0, 2) hi FROM big WHERE k < 3 ORDER BY k";
            final double[][] batch = aggregateHdrValues(sql, QueryEngine.BATCH);
            Assert.assertEquals(Math.scalb(1.0, 805), batch[0][0], 0.0);
            Assert.assertTrue(batch[0][1] + "", batch[0][1] >= Math.scalb(1.0, 815) && batch[0][1] <= Math.scalb(1.0, 815) * 1.01);
            Assert.assertTrue(batch[1][0] + "", batch[1][0] <= 1e243 && batch[1][0] >= 1e243 * 0.99);
            Assert.assertTrue(batch[1][1] + "", batch[1][1] >= 1e246 && batch[1][1] <= 1e246 * 1.01);
            // legacy reads the lowest value back 2^5 times too large
            final double[][] legacy = aggregateHdrValues(sql, QueryEngine.LEGACY);
            Assert.assertEquals(Math.scalb(1.0, 810), legacy[0][0], 0.0);
            // a first value below the initial range shifts it down to the value, and a larger value grows the range,
            // which keeps the values where they are, in both engines
            assertAggregateKernelMatchesLegacy("SELECT approx_percentile(v, 0.0, 2) lo, approx_percentile(v, 1.0, 2) hi FROM big WHERE k = 3");
        });
    }

    @Test
    public void testAggregateKernelBooleanArgumentsAreComputedAhead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x % 3 k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean all : new boolean[]{true, false}) {
                    final String value = all ? "x < 0" : "x > 0";
                    final String aggregate = (all ? "bool_and(" : "bool_or(") + "CASE WHEN test_latched_counter() THEN " + value + " END) vote";
                    final String row = all ? "false\n" : "true\n";
                    assertAggregateArgumentDemand(engine, sqlExecutionContext, "SELECT " + aggregate + " FROM votes", "vote\n" + row, 1, 9);
                    final String filtered = aggregate.replace(") vote", ") FILTER (WHERE test_latched_counter()) vote");
                    assertAggregateArgumentDemand(engine, sqlExecutionContext, "SELECT " + filtered + " FROM votes", "vote\n" + row, 10, 18);
                    assertAggregateArgumentDemand(engine, sqlExecutionContext, "SELECT vote FROM (SELECT k, " + aggregate
                            + " FROM votes GROUP BY k) ORDER BY vote", "vote\n" + row.repeat(3), 3, 9);
                    assertAggregateArgumentDemand(engine, sqlExecutionContext, "SELECT vote FROM (SELECT ts, " + aggregate
                            + " FROM votes SAMPLE BY 3U ALIGN TO FIRST OBSERVATION)", "vote\n" + row.repeat(3), 3, 9);
                    // the windows hold 1 + 2 + 7 * 3 pairs, for each of which the batch engine computes an argument that may change
                    assertAggregateArgumentDemand(engine, sqlExecutionContext, "SELECT vote FROM (SELECT a.ts, " + aggregate.replace("THEN x", "THEN b.x")
                                    + " FROM votes a WINDOW JOIN votes b RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)",
                            "vote\n" + row.repeat(9), 9, 24);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelBooleanCallsReadTheirSequencesForEachRow() throws Exception {
        // each call has a sequence of its own, which the batch engine advances for each row, and legacy only for the rows
        // that can still change the result of a group
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT ((x - 1) / 3)::INT k FROM long_sequence(9))");
            final String query = "SELECT k, bool_or(timestamp_sequence(0, 1) < 2::TIMESTAMP) any_vote, "
                    + "bool_and(timestamp_sequence(0, 1) >= 2::TIMESTAMP) every_vote FROM votes ORDER BY k";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    try (RecordCursorFactory factory = select(query)) {
                        for (int i = 0; i < 2; i++) {
                            TestUtils.assertEquals(mode.toString(), mode == QueryEngine.BATCH
                                    ? "k\tany_vote\tevery_vote\n0\ttrue\tfalse\n1\tfalse\ttrue\n2\tfalse\ttrue\n"
                                    : "k\tany_vote\tevery_vote\n0\ttrue\tfalse\n1\ttrue\tfalse\n2\tfalse\ttrue\n", print(factory));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelCellErrorsFailLikeLegacy() throws Exception {
        // a key or an argument that fails at a row fails the aggregation: on legacy with the error of the earliest row, its
        // key before its arguments, the arguments in call order; on the batch engine, which computes the values of a batch
        // column by column, with that or with the error of another row
        assertMemoryLeak(() -> {
            createAggregateKernelTable(20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN id = 500 THEN 'y' ELSE '1' END::INT";
            final String failsAt1000y = "CASE WHEN id = 1_000 THEN 'y' ELSE '1' END::INT";
            final String[][] failures = {
                    {"SELECT sum(" + failsAt1000 + ") FROM ak", "x"},
                    {"SELECT k, count(), sum(" + failsAt1000 + ") FROM ak", "x"},
                    {"SELECT k, sum(" + failsAt1000 + "), sum(" + failsAt500 + ") FROM ak", "y", "x"},
                    {"SELECT k, sum(" + failsAt1000y + "), sum(" + failsAt1000 + ") FROM ak", "y"},
                    {"SELECT " + failsAt1000 + " kk, count() FROM ak", "x"},
                    {"SELECT " + failsAt1000 + " kk, sum(" + failsAt1000y + ") FROM ak", "x"},
                    {"SELECT " + failsAt1000 + " kk, sum(" + failsAt500 + ") FROM ak", "y", "x"},
                    {"SELECT k, s, sum(" + failsAt1000 + ") FROM ak GROUP BY ROLLUP(k, s)", "x"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] failure : failures) {
                    final String expected = failure(failure[0]);
                    TestUtils.assertContains(failure[0], expected, "inconvertible value: " + failure[1] + " [CHAR -> INT]");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        if (failure.length == 2) {
                            TestUtils.assertEquals(failure[0], expected, failure(failure[0]));
                        } else {
                            assertFailsAtARow(QueryEngine.BATCH, failure[0], expected, "inconvertible value: " + failure[2] + " [CHAR -> INT]");
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            // the aggregation runs again after a failure
            assertAggregateKernelSumsMatchLegacy("SELECT k, sum(v), avg(d) FROM ak");
        });
    }

    @Test
    public void testAggregateKernelDependentBooleansFailAtTheFirstDemandedValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x % 3 k FROM long_sequence(6000))");
            final String changed = "(CASE WHEN x = 3000 THEN 'x' ELSE '1' END)::INT > 0";
            final String earlier = "(CASE WHEN x = 2500 THEN 'y' ELSE '0' END)::INT > 0";
            // OR never reads the bad value once each group saw its first true row.
            assertAggregateKernelMatchesLegacy("SELECT k, bool_or(" + changed + ") FROM votes ORDER BY k");
            final String[] queries = {
                    "SELECT bool_and(" + changed + "), bool_or(" + earlier + ") FROM votes",
                    "SELECT k, bool_and(" + changed + "), bool_or(" + earlier + ") FROM votes",
                    "SELECT k, bool_and(" + changed.replace("3000", "2500") + "), bool_or(" + earlier + ") FROM votes",
                    "SELECT (CASE WHEN x = 2500 THEN 'k' ELSE '1' END)::INT k, bool_or(" + earlier + ") FROM votes"
            };
            final String[] errors = {"y", "y", "x", "k"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (int i = 0; i < queries.length; i++) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final String expected = failure(queries[i]);
                    TestUtils.assertContains(queries[i], expected, "inconvertible value: " + errors[i] + " [CHAR -> INT]");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(queries[i], expected, failure(queries[i]));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
            }
        });
    }

    @Test
    public void testAggregateKernelEvaluatesOrderedPrimitiveInputsInTheirBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x::INT i, x % 3 k FROM long_sequence(6000))");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String calls = "sum(txid_current()) a, sum(pg_catalog.txid_current() + count_reads(i)) b, sum(x) sx, "
                    + "count(i) c, min(i) mn, max(i::SHORT) mx, avg(i) av, count() all_rows";
            final String[] queries = {
                    "SELECT b - a - sx gap, c, mn, mx, av, all_rows FROM (SELECT " + calls + " FROM votes)",
                    "SELECT b - a - sx gap, c, mn, mx, av, all_rows FROM (SELECT k, " + calls + " FROM votes) ORDER BY mn"
            };
            final String header = "gap\tc\tmn\tmx\tav\tall_rows\n";
            final String[] expected = {header + "6000\t6000\t1\t6000\t3000.5\t6000\n",
                    header + "2000\t2000\t1\t5998\t2999.5\t2000\n2000\t2000\t2\t5999\t3000.5\t2000\n2000\t2000\t3\t6000\t3001.5\t2000\n"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < queries.length; q++) {
                        try (RecordCursorFactory factory = select(queries[q])) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                TestUtils.assertEquals(queries[q], expected[q], print(factory));
                                Assert.assertEquals(queries[q], 12000, TxIDCurrentFunctionFactory.getTxID() - before);
                                if (mode == QueryEngine.BATCH) {
                                    Assert.assertTrue(queries[q], probe.reads.get() > 0);
                                }
                            }
                        }
                    }
                    for (int badRow : new int[]{1, 2049}) {
                        final String bad = "sum((CASE WHEN i = " + badRow + " THEN 'x' ELSE '1' END)::INT)";
                        for (boolean readsIdFirst : new boolean[]{false, true}) {
                            final String sql = "SELECT k, " + (readsIdFirst ? "sum(txid_current()), " + bad : bad + ", sum(txid_current())") + " FROM votes";
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            TestUtils.assertContains(sql, failure(sql), "inconvertible value: x [CHAR -> INT]");
                            assertIdsRead(sql, mode, readsIdFirst ? badRow : badRow - 1, TxIDCurrentFunctionFactory.getTxID() - before);
                        }
                    }
                }
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelFallibleFilterUsesOnlyAcceptedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x::INT i, (x % 3)::INT k, x::TIMESTAMP ts FROM long_sequence(6000)) TIMESTAMP(ts)");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String predicate = "(CASE WHEN i % 2 = 0 THEN '0' ELSE '1' END)::INT > 0";
            final String value = "count_reads(i) + (CASE WHEN i % 2 = 0 THEN 'x' ELSE '1' END)::INT";
            final String calls = "sum(" + value + ") FILTER (WHERE " + predicate + ") v, count() FILTER (WHERE " + predicate + ") c";
            final String[] sql = {"SELECT " + calls + " FROM votes",
                    "SELECT v, c FROM (SELECT ts, " + calls + " FROM votes SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION)"};
            final String[] expected = {"v\tc\n9003000\t3000\n", "v\tc\n1001000\t1000\n3001000\t1000\n5001000\t1000\n"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < sql.length; q++) {
                        try (RecordCursorFactory factory = select(sql[q])) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                TestUtils.assertEquals(sql[q], expected[q], print(factory));
                                if (mode == QueryEngine.BATCH) {
                                    Assert.assertEquals(sql[q], 3000, probe.reads.get());
                                }
                            }
                        }
                    }
                    final String never = "SELECT sum(" + value + ") FILTER (WHERE i < 0) v, count_distinct(" + value + ") FILTER (WHERE i < 0) c FROM votes";
                    try (RecordCursorFactory factory = select(never)) {
                        probe.reads.set(0);
                        TestUtils.assertEquals(never, "v\tc\nnull\t0\n", print(factory));
                        Assert.assertEquals(never, 0, probe.reads.get());
                    }
                    final String badValue = "(CASE WHEN i = 2499 THEN 'v' ELSE '1' END)::INT";
                    final String badPredicate = "(CASE WHEN i = 2500 THEN 'p' ELSE '1' END)::INT > 0";
                    final String failures = "sum(" + badValue + ") FILTER (WHERE " + badPredicate + ")";
                    for (String key : new String[]{"", "k, "}) {
                        final String query = "SELECT " + key + failures + " FROM votes";
                        // the batch engine evaluates the FILTER of a batch before it reads a value
                        TestUtils.assertContains(query, failure(query), "inconvertible value: " + (mode == QueryEngine.BATCH ? "p" : "v") + " [CHAR -> INT]");
                        final String sameRow = query.replace("2499", "2500");
                        TestUtils.assertContains(sameRow, failure(sameRow), "inconvertible value: p [CHAR -> INT]");
                    }
                }
                assertAggregateKernelMatchesLegacy("SELECT k, " + calls + " FROM votes GROUP BY ROLLUP(k) ORDER BY k");
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelFilterMergesOnlyMatchingPartialStates() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        runParallel(4, (db, compiler, ctx) -> {
            db.execute("CREATE TABLE af AS (SELECT (x % 11)::INT k, x, timestamp_sequence(0, 1000000) ts FROM long_sequence(17000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            final String query = "SELECT k, count(*) FILTER (WHERE x > 12000 AND k > 3) c, "
                    + "sum(x) FILTER (WHERE x < 4000 AND k < 8) s, min(x) FILTER (WHERE x BETWEEN 6000 AND 9000) m, "
                    + "first(x) FILTER (WHERE x > 12000 AND k < 8) f, last(x) FILTER (WHERE x < 4000 AND k > 3) l, "
                    + "count_distinct(x % 31) FILTER (WHERE x < 4000 AND k < 7) d FROM af ORDER BY k";
            final AtomicInteger legacyCalls = countLegacyAggregateCalls(db.getBatchTestHooks());
            try {
                final String expected = printRows(compiler, ctx, query, QueryEngine.LEGACY);
                ctx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertContains(query, explainBatch(compiler, ctx, query), "Partial");
                try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                    for (int execution = 0; execution < 2; execution++) {
                        TestUtils.assertEquals(query, expected, print(factory, ctx));
                    }
                }
                Assert.assertEquals(query, 0, legacyCalls.get());
            } finally {
                db.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testAggregateKernelFilterOfFixedWidthInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE af AS (SELECT x, x::INT i, x % 7 k, ('s' || (x % 5))::SYMBOL sym, "
                    + "CASE WHEN x % 11 = 0 THEN NULL ELSE x END v, x::TIMESTAMP ts "
                    + "FROM long_sequence(3000)) TIMESTAMP(ts)");
            final String calls = "first(v) FILTER (WHERE k < 3 AND x % 11 = 0) f, last(v) FILTER (WHERE k < 4 AND x % 5 = 0) l, "
                    + "isOrdered(-x) FILTER (WHERE k < 5 AND x > 2000) o, sum(x + 1) FILTER (WHERE k < 6 AND x % 3 = 0) s, "
                    + "first(sym) FILTER (WHERE k > 4) fs, last(sym) FILTER (WHERE k > 2) ls, "
                    + "first_not_null(v) FILTER (WHERE k < 4 AND x > 2000) fn, last_not_null(v) FILTER (WHERE k = 5) ln, "
                    + "count_distinct(v % 41) FILTER (WHERE k < 3 AND x % 4 = 0) d";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM af",
                    "SELECT k, " + calls + " FROM af ORDER BY k",
                    "SELECT k, " + calls + " FROM af GROUP BY ROLLUP(k) ORDER BY k",
                    "SELECT ts, k, " + calls + " FROM af SAMPLE BY 1000U ALIGN TO FIRST OBSERVATION",
                    "SELECT first(v) FILTER (WHERE NULL), isOrdered(x) FILTER (WHERE NULL) FROM af"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String sql = "SELECT first(count_reads(i)) FILTER (WHERE x % 3 = 0) f FROM af";
                try (RecordCursorFactory factory = select(sql)) {
                    for (int i = 1; i <= 2; i++) {
                        TestUtils.assertEquals("f\n3\n", print(factory));
                        // nothing computes a value for a row that the FILTER keeps out
                        Assert.assertEquals(sql, 1000L * i, probe.reads.get());
                    }
                }
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelFilterResumesBeforeAndAfterThePredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE af AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(7)) TIMESTAMP(ts)");
            final String call = "sum(CASE WHEN x <> 4 OR wait_wal_table('waiting') THEN rnd_int(1, 100, 0) END) "
                    + "FILTER (WHERE test_latched_counter() AND x % 2 = 0)";
            final String waiting = "sum(rnd_int(1, 100, 0)) FILTER (WHERE test_latched_counter() AND (x <> 4 OR wait_wal_table('waiting')))";
            assertWaitSuspends(1, "SELECT " + call + ", " + waiting + " FROM af",
                    "SELECT ts, " + call + " FROM af SAMPLE BY 5U ALIGN TO FIRST OBSERVATION",
                    "SELECT a.ts, " + call.replace("x ", "b.x ") + " FROM af a WINDOW JOIN af b RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
        });
    }

    @Test
    public void testAggregateKernelFilterSkipsInputsAndStartsAtFirstMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE af AS (SELECT x, x % 3 k, x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
            final String value = "(CASE WHEN x % 3 = 0 THEN 'x' WHEN x % 3 = 1 THEN '2' ELSE '1' END)::LONG";
            final String calls = "count(*) FILTER (WHERE x % 2 = 0) c, first(" + value + ") FILTER (WHERE x % 3 = 2) f, "
                    + "sum(" + value + ") FILTER (WHERE x % 3 <> 0) s, isOrdered(" + value + ") FILTER (WHERE x % 3 <> 0) o";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM af",
                    "SELECT k, " + calls + " FROM af ORDER BY k",
                    "SELECT k, " + calls + " FROM af WHERE x < 0 GROUP BY ROLLUP(k)",
                    "SELECT ts, " + calls + " FROM af SAMPLE BY 3U ALIGN TO FIRST OBSERVATION",
                    "SELECT a.ts, " + calls.replace("x %", "b.x %")
                            + " FROM af a WINDOW JOIN af b RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT sum(" + value + ") FILTER (WHERE x < 0), count(*) FILTER (WHERE x < 0) FROM af",
                    "SELECT sum_t(x::DOUBLE) FILTER (WHERE x > 10) FROM af",
                    "SELECT ts, haversine_dist_deg(0.0, (x % 7)::DOUBLE, ts) FILTER (WHERE k <> 0) h "
                            + "FROM af WHERE x <= 3 OR x >= 10 SAMPLE BY 3U FILL(LINEAR)",
                    // Decorrelation adds another filter for the unmatched rows of the outer keys.
                    "SELECT a.k, r.v FROM (SELECT k FROM af GROUP BY k) a CROSS JOIN LATERAL "
                            + "(SELECT isOrdered(b.x) FILTER (WHERE b.x % 2 = 0) v FROM af b WHERE b.k = a.k) r ORDER BY a.k"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            final String fail = "SELECT sum(" + value + ") FILTER (WHERE x = 3) FROM af";
            assertBatchFailsLikeLegacy(fail, "inconvertible value: x [CHAR -> LONG]");
            Assert.assertEquals(0, aggregateKernelLegacyCalls(fail));
            final String observed = "SELECT count(*) FILTER (WHERE test_latched_counter()), sum(" + value + ") FROM af";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = select(observed)) {
                        print(factory, sqlExecutionContext);
                        Assert.fail(observed);
                    } catch (CairoException | ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: x [CHAR -> LONG]");
                    }
                    // legacy ends at the row that fails, the batch engine computes the filter for the 13 rows ahead
                    Assert.assertEquals(mode.toString(), mode == QueryEngine.LEGACY ? 3 : 13, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testAggregateKernelGroupsTakeFewBytes() throws Exception {
        // a group takes the 32 bytes of its key, of sum(DOUBLE) and of count(), and its share of the table that finds it by
        // its key, 64 bytes for 3 keys; both double when they are full, which makes twice as much at most; the execution
        // keeps next to nothing as it ends
        assertMemoryLeak(() -> {
            execute("CREATE TABLE groups AS (SELECT x % 500 * 1_000_003 l, x % 50_000 * 1_000_003 h, rnd_double() d FROM long_sequence(200_000))");
            final int[] groups = {500, 50_000};
            final long[] held = new long[2];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursorFactory factory = select("SELECT " + (i == 0 ? "l" : "h") + ", sum(d), count() FROM groups")) {
                        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            held[i] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                        }
                        assertIdleGroupMemory(i == 0 ? "l" : "h", before);
                    }
                }
                final long perGroup = (held[1] - held[0]) / (groups[1] - groups[0]);
                Assert.assertTrue(held[0] + " bytes, " + perGroup + " per group", perGroup >= 32 && perGroup <= 2 * (32 + 64 / 3));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelKeyThatChangesWhenReadAgainIsReadOnce() throws Exception {
        // a key whose value changes when it is read again is computed ahead of the groups, once for each row:
        // timestamp_sequence() gives each read the next value, systimestamp() the time of the read
        assertMemoryLeak(() -> {
            createAggregateKernelTable(20_000);
            for (String start : new String[]{"0", "now()"}) {
                final String sequence = "SELECT timestamp_sequence(" + start + ", 1) t, count() c, sum(v) s FROM ak";
                Assert.assertEquals(sequence, 0, aggregateKernelLegacyCalls(sequence));
                assertBatch("SELECT count() n, sum(c) c, max(t) - min(t) span FROM (" + sequence + ")", "n\tc\tspan\n20000\t20000\t19999\n", null);
            }
            final String time = "SELECT systimestamp() t, count() c FROM ak";
            Assert.assertEquals(0, aggregateKernelLegacyCalls(time));
            assertBatch("SELECT sum(c) c FROM (" + time + ")", "c\n20000\n", null);
            Assert.assertEquals(0, aggregateKernelLegacyCalls("SELECT now() t, h, count() c FROM ak"));
        });
    }

    @Test
    public void testAggregateKernelMapGrowthKeepsTheGroupsOfABatch() throws Exception {
        // a map that grows while it takes the groups of a batch moves the states of the groups that the rows before
        // found, which the rows find again: maps of fixed and of variable-size keys, unordered and ordered, alone and
        // one per grouping set, each growing from 64 slots to thousands of groups
        assertMemoryLeak(() -> {
            createAggregateKernelTable(20_000);
            for (String sql : new String[]{
                    "SELECT h, count() c, sum(v) sv, avg(d) ad, min(d) md FROM ak",
                    "SELECT h::VARCHAR hv, count() c, sum(v) sv, avg(d) ad FROM ak",
                    "SELECT h, k, sum(v) sv, max(d) md, count() c FROM ak",
                    "SELECT h::VARCHAR hv, k, count() c, sum(v) sv, min(d) md FROM ak",
                    "SELECT h::VARCHAR hv, count() c, sum(v) sv FROM ak WHERE id % 3 = 0"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT h, s, count() c, sum(v) sv, avg(d) ad FROM ak GROUP BY ROLLUP(h, s)",
                    "SELECT hv, k, count() c, min(d) md FROM (SELECT h::VARCHAR hv, k, d FROM ak) GROUP BY CUBE(hv, k)"
            }) {
                assertBatchSumsMatchLegacy(sql, AbstractBatchEngineTest::sortedRows);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateKernelMergeFindsItsGroupsAfterGrowth() throws Exception {
        // the drivers hold different halves of the keys, so a merge adds groups while it finds those the drivers share
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ak AS (SELECT x id, x * 7_919 % 20_000 g, CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, timestamp_sequence(0, 1_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String sql = "SELECT g, count() c, count(v) cv, sum(v) sv, min(d) mid, max(d) mad, bit_xor(v) bx FROM ak ORDER BY g";
            assertParallelMatchesLegacy(compiler, context, sql);
            TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial");
        });
    }

    @Test
    public void testAggregateKernelModesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAggregateKernelTable(20_000);
            bindVariableService.clear();
            bindVariableService.setLong(0, 5);
            // the routed families over columns, converted columns (BYTE, SHORT and FLOAT read as their overloads' types),
            // computed values, constants and a bind variable
            final String calls = "count() c, count(v) cv, sum(v) sv, sum(d) sd, avg(d) ad, avg(v) av, min(d) mid, max(v) mav, ksum(d) ks, "
                    + "nsum(d) ns, geomean(abs(d)) g, bit_xor(v) bx, sum(b) sb, avg(f) af, count(e) ce, max(t) mt, min(ts) mts, "
                    + "sum(v * 2) s2, avg(d + id) adi, min(CASE WHEN k > 3 THEN d END) mc, sum(1) s1, avg(2.5) a25, geomean(2.5) g25, "
                    + "geomean(-1) gn, count(NULL::INT) cn, sum($1) sb1";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM ak",
                    "SELECT k, " + calls + " FROM ak",
                    "SELECT s, " + calls + " FROM ak",
                    "SELECT h, " + calls.replace("avg(v) av, ", "") + " FROM ak",
                    "SELECT k % 3 kk, s, " + calls + " FROM ak",
                    "SELECT " + calls + " FROM ak WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM ak WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM ak WHERE id < 0",
                    "SELECT " + calls + " FROM ak WHERE id < 0",
                    "SELECT " + calls + " FROM ak WHERE id = 1",
                    "SELECT count() FROM ak",
                    "SELECT count(), count() c2 FROM ak WHERE id > 7"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
            // Batch MeanLong accumulates exact 128-bit sums while Legacy sums into 53-bit double (which can
            // suffer >1e-12 cancellation error on 4-row groups of full-range rnd_long()). Verify exact BigDecimal parity.
            final BigInteger[] hSums = new BigInteger[5_000];
            final int[] hCounts = new int[5_000];
            for (int i = 0; i < hSums.length; i++) {
                hSums[i] = BigInteger.ZERO;
            }
            try (RecordCursorFactory scan = select("SELECT h, v FROM ak"); RecordCursor cursor = scan.getCursor(sqlExecutionContext)) {
                final Record r = cursor.getRecord();
                while (cursor.hasNext()) {
                    final long v = r.getLong(1);
                    if (v != Numbers.LONG_NULL) {
                        final int h = (int) r.getLong(0);
                        hSums[h] = hSums[h].add(BigInteger.valueOf(v));
                        hCounts[h]++;
                    }
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batchAvg = select("SELECT h, avg(v) av FROM ak"); RecordCursor cursor = batchAvg.getCursor(sqlExecutionContext)) {
                final Record r = cursor.getRecord();
                int seen = 0;
                while (cursor.hasNext()) {
                    final int h = (int) r.getLong(0);
                    final double actual = r.getDouble(1);
                    final double expected = hCounts[h] == 0
                            ? Double.NaN
                            : hSums[h].doubleValue() / (double) hCounts[h];
                    Assert.assertEquals("h=" + h, Double.doubleToLongBits(expected), Double.doubleToLongBits(actual));
                    seen++;
                }
                Assert.assertEquals(5_000, seen);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(0, aggregateKernelLegacyCalls("SELECT h, avg(v) av FROM ak"));
            // grouping sets come out set by set, each in its map's order
            for (String sql : new String[]{
                    "SELECT k, s, " + calls + " FROM ak GROUP BY ROLLUP(k, s)",
                    "SELECT k, s, sum(v), avg(d) FROM ak GROUP BY CUBE(k, s)",
                    "SELECT k, s, count() FROM ak WHERE id < 0 GROUP BY ROLLUP(k, s)"
            }) {
                assertBatchSumsMatchLegacy(sql, AbstractBatchEngineTest::sortedRows);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateKernelOfARegisteredFamilyBindsWidthsAndCursorParameters() throws Exception {
        class RegisteredSum extends SumDecimalGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.SUM;
            }

            @Override
            public int getGroupByFlags(ObjList<BoundExpression> args, BindCallContext bindContext) {
                return super.getGroupByFlags(args, bindContext) | BoundExpression.HASH_JOIN_FUSIBLE;
            }

            @Override
            public String getSignature() {
                return "registered_decimal_sum(Ξ)";
            }
        }

        class RegisteredPercentile extends ApproxPercentileLongGroupByDefaultFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.APPROX_PERCENTILE;
            }

            @Override
            public String getSignature() {
                return "registered_percentile(LD)";
            }
        }

        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new RegisteredSum(), new RegisteredPercentile());
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 1)
            ) {
                db.execute("CREATE TABLE ext AS (SELECT x, x % 2 k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)", ctx);
                final String sql = "SELECT k, registered_decimal_sum(x::DECIMAL(3,1)) s, registered_decimal_sum(x::DECIMAL(45,5)) w, "
                        + "registered_percentile(x, $1) p, registered_percentile(x, $2) q FROM ext ORDER BY k";
                ctx.getBindVariableService().setDouble(0, 0);
                ctx.getBindVariableService().setDouble(1, 1);
                final AtomicInteger oldCalls = countLegacyAggregateCalls(db.getBatchTestHooks());
                try {
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory old = db.select(sql, ctx)) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory batch = db.select(sql, ctx)) {
                            for (int i = 0; i < old.getMetadata().getColumnCount(); i++) {
                                Assert.assertEquals(old.getMetadata().getColumnType(i), batch.getMetadata().getColumnType(i));
                            }
                            String previous = null;
                            for (double fraction : new double[]{0, 1, 2, 0}) {
                                ctx.getBindVariableService().setDouble(0, fraction);
                                ctx.getBindVariableService().setDouble(1, fraction == 0 ? 1 : 0);
                                if (fraction > 1) {
                                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                        ctx.setQueryEngine(mode);
                                        try {
                                            print(mode == QueryEngine.LEGACY ? old : batch, ctx);
                                            Assert.fail(sql);
                                        } catch (SqlException e) {
                                            Assert.assertEquals(sql.indexOf("registered_percentile"), e.getPosition());
                                            TestUtils.assertContains(e.getFlyweightMessage(), "percentile must be between 0.0 and 1.0");
                                        }
                                    }
                                } else {
                                    ctx.setQueryEngine(QueryEngine.LEGACY);
                                    final String expected = print(old, ctx);
                                    ctx.setQueryEngine(QueryEngine.BATCH);
                                    TestUtils.assertEquals(expected, print(batch, ctx));
                                    Assert.assertNotEquals(previous, expected);
                                    previous = expected;
                                }
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, oldCalls.get());
                } finally {
                    db.getBatchTestHooks().setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testAggregateKernelOfARegisteredFamilyComputesItsArgumentsAhead() throws Exception {
        class RegisteredOrder extends IsLongOrderedGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.IS_ORDERED;
            }

            @Override
            public String getSignature() {
                return "registered_order(L)";
            }
        }

        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new RegisteredOrder());
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 1)
            ) {
                db.execute("CREATE TABLE demand AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)", ctx);
                final String value = "CASE WHEN test_latched_counter() THEN -x ELSE x END";
                assertAggregateArgumentDemand(db, ctx, "SELECT registered_order(" + value + ") ok FROM demand", "ok\nfalse\n", 2, 9);
                assertAggregateArgumentDemand(db, ctx, "SELECT ok FROM (SELECT ts, registered_order(" + value
                        + ") ok FROM demand SAMPLE BY 3U ALIGN TO FIRST OBSERVATION)", "ok\nfalse\nfalse\nfalse\n", 6, 9);
                final String joined = "CASE WHEN test_latched_counter() THEN -b.x ELSE b.x END";
                // legacy reads two rows of each window but the first, the batch engine each of the 1 + 2 + 7 * 3 pairs
                assertAggregateArgumentDemand(db, ctx, "SELECT ok FROM (SELECT a.ts, registered_order(" + joined
                                + ") ok FROM demand a WINDOW JOIN demand b RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)",
                        "ok\ntrue\n" + "false\n".repeat(8), 17, 24);
            }
        });
    }

    @Test
    public void testAggregateKernelParallelModesMatchLegacy() throws Exception {
        // partial states per driver merge in any order for the families whose merge is exact, and so do keyed ones that
        // round; a keyed sum of a narrow DECIMAL, which depends on the order of the rows, uses ordered partitions,
        // where the sums beside it round as a serial execution's
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ak AS (SELECT x id, (x % 7)::INT k, x % 5_000 h, rnd_symbol('a', 'b', 'c', NULL) s,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v, CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String exact = "count() c, count(v) cv, sum(v) sv, min(d) mid, max(d) mad, min(v) miv, max(ts) mts, bit_or(v) bo";
            for (String sql : new String[]{
                    "SELECT " + exact + " FROM ak",
                    "SELECT k, " + exact + " FROM ak ORDER BY k",
                    "SELECT h, " + exact + " FROM ak ORDER BY h",
                    "SELECT s, " + exact + " FROM ak WHERE id % 3 = 0 ORDER BY s"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertNotContains(sql, plan, "runs on one driver");
            }
            // the groups of a GROUP BY without ORDER BY reach the result in no order
            final String keyed = "SELECT h, " + exact + " FROM ak";
            TestUtils.assertEquals(keyed, sortedRows(printRows(compiler, context, keyed, QueryEngine.LEGACY)),
                    sortedRows(printRows(compiler, context, keyed, QueryEngine.BATCH)));
            for (String aggregates : new String[]{"sum(d)", "avg(d), min(d)"}) {
                final String sql = "SELECT k, " + aggregates + ", sum((id % 10)::DECIMAL(4, 0)) FROM ak ORDER BY k";
                assertParallelMatchesLegacy(compiler, context, sql);
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                final String rounding = "SELECT k, " + aggregates + " FROM ak ORDER BY k";
                assertWithinNumericRule(printRows(compiler, context, rounding, QueryEngine.LEGACY), printRows(compiler, context, rounding, QueryEngine.BATCH));
                TestUtils.assertContains(rounding, explainBatch(compiler, context, rounding), "merges partial groups");
            }
        });
    }

    @Test
    public void testAggregateKernelReadsDependentBooleansFromTheInputBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x::INT i, x % 3 k FROM long_sequence(6000))");
            bindVariableService.setBoolean(0, true);
            for (String constant : new String[]{"NULL", "NULL::BOOLEAN", "true", "false", "$1"}) {
                assertAggregateKernelMatchesLegacy("SELECT bool_and(" + constant + "), bool_or(timestamp_sequence(0,1) > 0::TIMESTAMP) FROM votes");
            }
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String operand = "count_reads(i) + timestamp_sequence(0, 1)::LONG";
            final String calls = "bool_or(" + operand + " >= 5001) some, bool_and(" + operand + " < 5001) all_rows";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String[] queries = {"SELECT " + calls + " FROM votes", "SELECT some, all_rows FROM (SELECT k, " + calls + " FROM votes)"};
                for (int q = 0; q < queries.length; q++) {
                    final String expected = "some\tall_rows\n" + "true\tfalse\n".repeat(q == 0 ? 1 : 3);
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        try (RecordCursorFactory factory = select(queries[q])) {
                            for (int i = 0; i < 2; i++) {
                                probe.reads.set(0);
                                TestUtils.assertEquals(queries[q], expected, print(factory));
                                if (mode == QueryEngine.BATCH) {
                                    // the values of timestamp_sequence() are drawn for every row before the groups take them
                                    Assert.assertEquals(queries[q], 12_000, probe.reads.get());
                                }
                            }
                        }
                    }
                }
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelReadsDirectTextNumbersOnDemand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE typed AS (SELECT x id, x % 2 k, CASE WHEN x = 35 THEN 'bad_value' WHEN x = 33 THEN NULL ELSE x::STRING END s,"
                    + " CASE WHEN x = 35 THEN 'bad_value' WHEN x = 33 THEN NULL ELSE x::STRING END::VARCHAR v,"
                    + " (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(80)) TIMESTAMP(ts)");
            execute("CREATE TABLE probes AS (SELECT ts, id::STRING ms, id::VARCHAR mv FROM typed WHERE id IN (10, 20, 50)) TIMESTAMP(ts)");
            execute("INSERT INTO probes VALUES (84_000_000, 'bad_master', 'bad_master')");
            execute("CREATE TABLE suffixes AS (SELECT '1F'::STRING s, '1F'::VARCHAR v FROM long_sequence(1))");
            for (String column : new String[]{"s", "v"}) {
                assertAggregateKernelMatchesLegacy("SELECT k, corr(" + column + ",id), isOrdered(" + column + "), arg_max(id," + column + ") FROM typed WHERE id <> 35 ORDER BY k");
                assertAggregateKernelMatchesLegacy("SELECT ts, corr(" + column + ",id), isOrdered(" + column + "), arg_max(id," + column + ") FROM typed WHERE id <> 35"
                        + " SAMPLE BY 10s ALIGN TO FIRST OBSERVATION");
                assertAggregateKernelMatchesLegacy("SELECT corr(" + column + ",id) FILTER (WHERE id <> 35) FROM typed");
                assertAggregateKernelMatchesLegacy("SELECT m.ts, corr(t." + column + ",t.id), isOrdered(t." + column + "), arg_max(t.id,t." + column + ")"
                        + " FROM probes m WINDOW JOIN typed t"
                        + " RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
                final String masterValue = "m." + (column.equals("s") ? "ms" : "mv");
                assertAggregateKernelMatchesLegacy("SELECT m.ts, corr(t." + column + ", " + masterValue + "), isOrdered(" + masterValue + ")"
                        + " FROM probes m WINDOW JOIN typed t RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
                for (String call : new String[]{"corr(" + column + ",id)", "arg_max(id," + column + ")", "isOrdered(" + column + ")"}) {
                    assertBatchFailsLikeLegacy("SELECT " + call + " FROM typed WHERE id <> 33", "bad_value");
                }
                assertBatchFailsLikeLegacy("SELECT corr(" + column + ", 1.0) FROM suffixes", "1F");
            }
        });
    }

    @Test
    public void testAggregateKernelReadsObservableArgumentsInCallOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            final String calls = "sum(CASE WHEN test_latched_counter() THEN x END) a, sum(CASE WHEN test_latched_counter() THEN 10 * x END) b";
            final String[] queries = {
                    "SELECT " + calls + " FROM votes",
                    "SELECT a, b FROM (SELECT ts, " + calls + " FROM votes SAMPLE BY 3U ALIGN TO FIRST OBSERVATION)",
                    "SELECT a, b FROM (SELECT m.ts, " + calls.replace(" x ", " (s.x + m.x) ")
                            + " FROM votes m WINDOW JOIN votes s RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)"
            };
            final String[] expected = {
                    "a\tb\n45\tnull\n",
                    "a\tb\n6\tnull\n15\tnull\n24\tnull\n",
                    "a\tb\n2\tnull\n7\tnull\n15\tnull\n21\tnull\n27\tnull\n33\tnull\n39\tnull\n45\tnull\n51\tnull\n"
            };
            final int[] reads = {18, 18, 48};
            final TestLatchedCounterFunctionFactory.Callback alternate = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record record, int count) {
                    return (count & 1) != 0;
                }
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < queries.length; q++) {
                        TestLatchedCounterFunctionFactory.reset(alternate);
                        try (RecordCursorFactory factory = select(queries[q])) {
                            for (int i = 0; i < 2; i++) {
                                TestLatchedCounterFunctionFactory.reset(alternate);
                                TestUtils.assertEquals(queries[q], expected[q], print(factory));
                                Assert.assertEquals(queries[q], reads[q], TestLatchedCounterFunctionFactory.getCount());
                            }
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelReadsSharedTransactionIdsInRowOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x%3 k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            final String calls = "sum(txid_current()) a, sum(pg_catalog.txid_current() + x) b, sum(x) sx";
            final String[] queries = {
                    "SELECT b - a - sx gap FROM (SELECT " + calls + " FROM votes)",
                    "SELECT b - a - sx gap FROM (SELECT k, " + calls + " FROM votes) ORDER BY gap",
                    "SELECT b - a - sx gap FROM (SELECT ts, " + calls + " FROM votes SAMPLE BY 3U ALIGN TO FIRST OBSERVATION)"
            };
            final String[] expected = {"gap\n9\n", "gap\n3\n3\n3\n", "gap\n3\n3\n3\n"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int i = 0; i < queries.length; i++) {
                        try (RecordCursorFactory factory = select(queries[i])) {
                            for (int pass = 0; pass < 2; pass++) {
                                TestUtils.assertEquals(mode + " " + queries[i], expected[i], print(factory));
                            }
                        }
                    }
                    final String[] demands = {"first(txid_current())", "arg_max(txid_current(), -x)", "last(txid_current())", "sum(txid_current())",
                            "first(txid_current()) FILTER (WHERE x % 2 = 0)", "sum(txid_current()) FILTER (WHERE x % 3 = 0)"};
                    // the batch engine draws the ids of every row that the FILTER keeps
                    final int[] reads = mode == QueryEngine.LEGACY ? new int[]{1, 1, 9, 9, 1, 3} : new int[]{9, 9, 9, 9, 4, 3};
                    for (int i = 0; i < demands.length; i++) {
                        final String sql = "SELECT " + demands[i] + " FROM votes";
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int pass = 0; pass < 2; pass++) {
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                print(factory);
                                Assert.assertEquals(sql, reads[i], TxIDCurrentFunctionFactory.getTxID() - before);
                            }
                        }
                    }
                    final String inner = "SELECT sum(txid_current() + (CASE WHEN x = 3 THEN 'x' ELSE '1' END)::INT) FROM votes";
                    final long start = TxIDCurrentFunctionFactory.getTxID();
                    TestUtils.assertContains(inner, failure(inner), "inconvertible value: x [CHAR -> INT]");
                    assertIdsRead(inner, mode, 3, TxIDCurrentFunctionFactory.getTxID() - start);
                    final String bad = "sum((CASE WHEN x = 3 THEN 'x' ELSE '1' END)::INT)";
                    for (int i = 0; i < 2; i++) {
                        final String sql = "SELECT " + (i == 0 ? "sum(txid_current()), " + bad : bad + ", sum(txid_current())") + " FROM votes";
                        final long before = TxIDCurrentFunctionFactory.getTxID();
                        TestUtils.assertContains(sql, failure(sql), "inconvertible value: x [CHAR -> INT]");
                        assertIdsRead(sql, mode, i == 0 ? 3 : 2, TxIDCurrentFunctionFactory.getTxID() - before);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
            }
        });
    }

    @Test
    public void testAggregateKernelReadsTextAsDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nums AS (SELECT x, x::STRING s, x::VARCHAR v, x::TIMESTAMP ts FROM long_sequence(6000)) TIMESTAMP(ts)");
            assertAggregateKernelMatchesLegacy("SELECT corr(s,x), corr(v,x), corr(NULLIF(s,'17'),x) FROM nums");
            assertAggregateKernelMatchesLegacy("SELECT ts, corr(s,x), corr(v,x), corr(NULLIF(v,'17'),x) FROM nums SAMPLE BY 1000U ALIGN TO FIRST OBSERVATION");
            assertBatchMatchesLegacy("SELECT m.ts, corr(s.s,s.x), corr(s.v,s.x), corr(NULLIF(s.s,'17'),s.x) FROM nums m WINDOW JOIN nums s "
                    + "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (String type : new String[]{"STRING", "VARCHAR"}) {
                    final String bad = "corr(CASE WHEN x=2500 THEN 'bad text'::" + type + " ELSE x::" + type + " END,x)";
                    assertAggregateKernelMatchesLegacy("SELECT " + bad + " FILTER (WHERE x <> 2500) FROM nums");
                    final String early = "sum((CASE WHEN x=2499 THEN 'q' ELSE '1' END)::INT)";
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        assertFailsAtARow(mode, "SELECT " + bad + ", " + early + " FROM nums", "inconvertible value: q [CHAR -> INT]", "bad text` [" + type + " -> DOUBLE]");
                        TestUtils.assertContains(failure("SELECT " + bad + ", " + early.replace("2499", "2500") + " FROM nums"),
                                "bad text` [" + type + " -> DOUBLE]");
                    }
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelReadsTextInTheRequestedEncoding() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE words (i LONG, s STRING, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO words VALUES (1,'漢字','ασ',1), (2,NULL,NULL,2), (3,'','',3), (4,'élan','東京',4), (5,'🙂','🙂',5)");
            final String calls = "arg_max(s,i), arg_min(k,i), string_agg(k,','), string_distinct_agg(k,',')";
            assertAggregateKernelMatchesLegacy("SELECT " + calls + " FROM words");
            assertAggregateKernelMatchesLegacy("SELECT ts, " + calls + " FROM words SAMPLE BY 2U ALIGN TO FIRST OBSERVATION");
            assertAggregateKernelMatchesLegacy("SELECT m.ts, arg_max(s.s,s.i), arg_min(s.k,s.i), string_agg(s.k,',') "
                    + "FROM words m WINDOW JOIN words s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
            assertAggregateKernelMatchesLegacy("SELECT arg_max((s || '界')::STRING,i), arg_min((k || 'é')::SYMBOL,-i), "
                    + "string_agg((s || '∞')::SYMBOL,',') FROM words");
        });
    }

    @Test
    public void testAggregateKernelRegisteredFamilyWithoutArgumentDemandDeclaration() throws Exception {
        class RegisteredSum extends SumDoubleGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.SUM;
            }

            @Override
            public String getSignature() {
                return "registered_sum(D)";
            }
        }

        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new RegisteredSum());
                    SqlCompiler compiler = db.getSqlCompiler();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 1)
            ) {
                final FunctionFactoryDescriptor descriptor = db.getFunctionFactoryCache().getOverloadList("registered_sum").getQuick(0);
                Assert.assertEquals(AggregateLowering.Family.SUM, descriptor.getAggregateLowering());
                Assert.assertFalse(descriptor.isArgumentReadForEveryRow());
                db.execute("CREATE TABLE demand (ts TIMESTAMP, d DOUBLE, s CHAR) TIMESTAMP(ts) PARTITION BY DAY", context);
                db.execute("INSERT INTO demand VALUES (1, 1.5, '1'), (2, 2.5, '2'), (3, 4, '4')", context);
                final BatchTestHooks hooks = db.getBatchTestHooks();
                final AtomicInteger legacyCalls = countLegacyAggregateCalls(hooks);
                try {
                    final String[] queries = {
                            "SELECT sum(d), registered_sum(s::INT) FROM demand",
                            "SELECT ts, sum(d), registered_sum(s::INT) FROM demand SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                            "SELECT a.ts, sum(b.d), registered_sum(b.s::INT) FROM demand a WINDOW JOIN demand b "
                                    + "RANGE BETWEEN 1 MICROSECOND PRECEDING AND CURRENT ROW"
                    };
                    for (String sql : queries) {
                        legacyCalls.set(0);
                        assertParallelMatchesLegacy(compiler, context, sql);
                        Assert.assertEquals(sql, 0, legacyCalls.get());
                    }
                    db.execute("INSERT INTO demand VALUES (4, 5, 'x'), (5, 6, 'y')", context);
                    for (String sql : queries) {
                        for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            context.setQueryEngine(queryEngine);
                            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                                final ImplicitCastException failure = Assert.assertThrows(sql + " " + queryEngine, ImplicitCastException.class, () -> print(factory, context));
                                TestUtils.assertContains(failure.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                            }
                        }
                    }
                } finally {
                    hooks.setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testAggregateKernelResumesAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates and resumes with the groups it looked up
        assertMemoryLeak(() -> {
            createAggregateKernelTable(5_000);
            // the families whose merge is exact: legacy's parallel plan adds the partial sums of a DOUBLE in another order;
            // count(id) makes id, a LONG, the first input column, whose value the latched counter reads as the row's
            final String keyless = "SELECT count(id) c, sum(CASE WHEN test_latched_counter() THEN v END) s, min(d) m FROM ak";
            final String keyed = "SELECT k, count(id) c, sum(CASE WHEN test_latched_counter() THEN v END) s, max(d) m FROM ak ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateKernelUsesItsOwnAccumulationOrder() throws Exception {
        // the legacy function reads its rows in their order, which the kernel of its family does not need
        class OrderedMax extends MaxLongGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.MAX;
            }

            @Override
            public int getGroupByFlags(ObjList<BoundExpression> args, BindCallContext bindContext) {
                return super.getGroupByFlags(args, bindContext) | BoundExpression.ORDER_SENSITIVE_ACCUMULATION;
            }

            @Override
            public String getSignature() {
                return "ordered_max(L)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                        CairoConfiguration configuration, SqlExecutionContext context) {
                return new MaxLongGroupByFunction(args.getQuick(0)) {
                    @Override
                    public AccumulationOrder getAccumulationOrder() {
                        return AccumulationOrder.INPUT;
                    }
                };
            }
        }

        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new OrderedMax());
                    SqlCompiler compiler = db.getSqlCompiler();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 4)
            ) {
                final TestWorkerPool pool = new TestWorkerPool("aggregate-order", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                WorkerPoolUtils.setupQueryJobs(pool, db, true);
                pool.start(LOG);
                try {
                    db.execute("CREATE TABLE samples AS (SELECT x v, (x * 1_000_000)::TIMESTAMP ts"
                            + " FROM long_sequence(32_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String body : new String[]{"SELECT %s FROM samples", "SELECT ts, %s FROM samples SAMPLE BY 1h ALIGN TO FIRST OBSERVATION"}) {
                        final String sql = body.formatted("ordered_max(v)");
                        assertPlanLine(compiler, context, sql, body.contains("SAMPLE BY") ? "Sample By" : "Partial Group By", 4);
                        assertParallelMatchesLegacy(compiler, context, sql);
                    }
                } finally {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    @Test
    public void testAggregateKernelWidensNumericArgumentsInTheirBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x::INT i, (x % 16)::INT k, x::TIMESTAMP ts FROM long_sequence(6000)) TIMESTAMP(ts)");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String call = "arg_max(x, count_reads(i)) v";
            final String[] queries = {
                    "SELECT sum(v) total FROM (SELECT k, " + call + " FROM votes)",
                    "SELECT sum(v) total FROM (SELECT ts, " + call + " FROM votes SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION)",
                    "SELECT corr(count_reads(i), x) total FROM votes",
                    "SELECT sum(v) total FROM (SELECT m.ts, arg_max(m.x + s.x, count_reads(s.i + m.i)) v FROM (SELECT * FROM votes WHERE i % 2000 = 0) m"
                            + " WINDOW JOIN votes s RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)"
            };
            final String[] expected = {"95880", "12000", "1.0", "24000"};
            final int[] reads = {6000, 6000, 6000, 9};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < queries.length; q++) {
                        try (RecordCursorFactory factory = select(queries[q])) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                TestUtils.assertEquals(queries[q], "total\n" + expected[q] + "\n", print(factory));
                                if (mode == QueryEngine.BATCH) {
                                    Assert.assertEquals(queries[q], reads[q], probe.reads.get());
                                }
                            }
                        }
                    }
                }
                // LONG keys 2^53 and 2^53+1 tie when the overload reads them as DOUBLE. The first token wins.
                assertAggregateKernelMatchesLegacy("SELECT arg_max(x, 9007199254740992 + x % 2) FROM votes");
                assertAggregateKernelMatchesLegacy("SELECT k, corr(i, CAST(x AS FLOAT)), arg_max(x, CASE WHEN i % 8 = 0 THEN NULL ELSE i END) FROM votes ORDER BY k");
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelsOfDeclaredFamiliesRunWithBuiltins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ext (ts TIMESTAMP, k INT, d DOUBLE, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ext VALUES (1, 1, 1.5, '1'), (2, 2, -0.0, '2'), (3, 1, 0.5, '3'), (4, 1, 4, '4'), (5, 2, 8, NULL)");
            final String calls = "sum(d), sum_t(d), sumx(d, '1.0')";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM ext",
                    "SELECT " + calls + " FROM ext WHERE k < 0",
                    "SELECT k, " + calls + " FROM ext ORDER BY k",
                    "SELECT ts, " + calls + " FROM ext SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                    "SELECT a.ts, sum(b.d), sum_t(b.d), sumx(b.d, '1.0') FROM ext a WINDOW JOIN ext b RANGE BETWEEN 2 MICROSECONDS PRECEDING AND CURRENT ROW"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            final String invalid = "SELECT sumx(d, s) FROM ext";
            assertSupportErrorOnBothEngines(invalid, invalid.indexOf(", s") + 2, "constant expected");
            Assert.assertEquals(0, aggregateKernelLegacyCalls("SELECT k, sum(d), sum(rnd_long()) FROM ext"));
        });
    }

    @Test
    public void testAggregateKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String key : new String[]{
                    "a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date",
                    "a_double", "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                    "a_string", "a_varchar", "a_binary", "a_symbol", "a_array", "ts",
                    "a_boolean, a_byte, a_short, a_char, a_ipv4, a_geobyte, a_decimal8, a_symbol",
                    "a_string, a_varchar, a_uuid", "a_long256, a_decimal256, a_array, a_binary", "a_symbol, a_symbol s2",
                    "a_int % 7 k", "a_varchar || 'x' k", "upper(a_string) k", "a_symbol::string k", "a_long * 2 k, a_symbol"
            }) {
                assertBatchMatchesLegacyUnordered("SELECT " + key + ", count() c, sum(a_int) s, last(a_varchar) l FROM all_types");
            }
        });
    }

    @Test
    public void testAggregateNullsAndSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, d DOUBLE, s SYMBOL, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 1.5, 'x', 'p'),
                    ('2024-01-01T01:00:00.000000Z', NULL, NULL, 'x', NULL),
                    ('2024-01-01T02:00:00.000000Z', -3, -0.5, NULL, 'q'),
                    ('2024-01-01T03:00:00.000000Z', NULL, NULL, 'y', NULL),
                    ('2024-01-02T00:00:00.000000Z', 2_147_483_647, 1.0, NULL, 'p')
                    """);
            final String aggregates = """
                    count() c, count(a) ca, sum(a) sa, min(a) mi, max(a) ma, avg(d) ad, first(a) fa, last(a) la,
                    first_not_null(a) fnn, last_not_null(v) lnn, count_distinct(v) cd, string_agg(v, ',') sg
                    """;
            final String expected = """
                    s\tc\tca\tsa\tmi\tma\tad\tfa\tla\tfnn\tlnn\tcd\tsg
                    x\t2\t1\t1\t1\t1\t1.5\t1\tnull\t1\tp\t1\tp
                    \t2\t2\t2147483644\t-3\t2147483647\t0.25\t-3\t2147483647\t-3\tp\t2\tq,p
                    y\t1\t0\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t\t0\t
                    """;
            assertBatchUnordered("SELECT s, " + aggregates + " FROM t", expected);
            execute("CREATE TABLE n AS (SELECT * FROM t)");
            assertBatchUnordered("SELECT s, " + aggregates + " FROM n", expected);
            assertBatch(
                    "SELECT " + aggregates + " FROM t WHERE s = 'y'",
                    "c\tca\tsa\tmi\tma\tad\tfa\tla\tfnn\tlnn\tcd\tsg\n1\t0\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t\t0\t\n",
                    null
            );
            assertBatch(
                    "SELECT " + aggregates + " FROM t WHERE ts IN '2024-01-02'",
                    "c\tca\tsa\tmi\tma\tad\tfa\tla\tfnn\tlnn\tcd\tsg\n1\t1\t2147483647\t2147483647\t2147483647\t1.0\t2147483647\t2147483647\t2147483647\tp\t1\tp\n",
                    null
            );
            assertBatch(
                    "SELECT v, " + aggregates + " FROM t WHERE ts IN '2024-01-02'",
                    "v\tc\tca\tsa\tmi\tma\tad\tfa\tla\tfnn\tlnn\tcd\tsg\np\t1\t1\t2147483647\t2147483647\t2147483647\t1.0\t2147483647\t2147483647\t2147483647\tp\t1\tp\n",
                    null
            );
        });
    }

    @Test
    public void testAggregateOrderedColumnsAddedAfterData() throws Exception {
        // a column added after data exists reads NULL in the partitions written before it, of every type: the first
        // groups' first() and arg_*() values are NULL, a SYMBOL's as well, and their _not_null forms find the later rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ct (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ct SELECT (x % 3)::INT, timestamp_sequence(0, 3_600_000_000) FROM long_sequence(48)");
            execute("ALTER TABLE ct ADD COLUMN s SYMBOL, u UUID, h LONG256, q8 DECIMAL(18, 4), q16 DECIMAL(38, 5), q32 DECIMAL(76, 6), i INT, w LONG");
            execute("""
                    INSERT INTO ct SELECT (x % 4)::INT, timestamp_sequence(172_800_000_000, 3_600_000_000), rnd_symbol('a', 'b', NULL), rnd_uuid4(),
                    rnd_long256(), rnd_decimal(18, 4, 3), rnd_decimal(38, 5, 3), rnd_decimal(76, 6, 3), rnd_int(), x % 5
                    FROM long_sequence(48)""");
            final String calls = "first(s) fs, last(s) ls, first_not_null(s) fns, first(u) fu, last_not_null(u) lnu, first(h) fh, "
                    + "first_not_null(h) fnh, first(q8) fq8, last(q16) lq16, first_not_null(q32) fnq32, first(i) fi, arg_max(i, w) amiw, "
                    + "arg_min(ts, u) amtu, arg_max(u, ts) amut, bool_or(i > 0) bo";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM ct",
                    "SELECT k, " + calls + " FROM ct",
                    "SELECT k, " + calls + " FROM ct WHERE ts < '1970-01-03'"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            // the groups of the rows before the column existed read NULL
            assertQuery("SELECT k, first(s) fs, first(u) fu, first(q32) fq32, arg_max(i, w) amiw FROM ct WHERE ts < '1970-01-03' ORDER BY k")
                    .expectSize()
                    .returns("""
                            k\tfs\tfu\tfq32\tamiw
                            0\t\t\t\tnull
                            1\t\t\t\tnull
                            2\t\t\t\tnull
                            """);
        });
    }

    @Test
    public void testAggregateOrderedFamiliesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAggregateOrderedTable("ao", 20_000);
            bindVariableService.clear();
            bindVariableService.setLong(0, 5);
            // the ordered families over every fixed type they take and SYMBOL, whose result keeps the dictionary of its
            // column, over columns, converted columns (INT and SHORT read as LONG, CHAR as its own), computed values,
            // constants and a bind variable; w keys arg_max() and arg_min() with many ties
            final String calls = "first(v) fv, last(v) lv, first_not_null(v) fnv, last_not_null(v) lnv, first(d) fd, last(d) ld, "
                    + "first_not_null(d) fnd, last_not_null(d) lnd, first(f) ff, last_not_null(f) lnf, first(i) fi, last(i) li, first_not_null(i) fni, "
                    + "first(t) ft, last(t) lt, first(b) fb, last(e) le, first(a) fa, last_not_null(a) lna, first(m) fm, last(m) lm, "
                    + "first(ts) fts, last(ts) lts, first(n) fn, last_not_null(n) lnn, first(x) fx, last_not_null(x) lnx, first(g) fg, last(g) lg, "
                    + "first_not_null(g) fng, arg_max(d, w) amx, arg_min(d, w) amn, arg_max(v, d) amvd, arg_min(ts, d) amtd, arg_max(a, w) amaw, "
                    + "arg_min(a, ts) amat, arg_max(d, i) amdi, arg_min(e, d) amed, bool_and(t) ba, bool_or(t) bo, bool_and(v > 0) bav, "
                    + "first(v * 2) fv2, last(d + id) ldi, first(5) f5, arg_max(d, w * 2) amw2, first($1) fb1, last(CASE WHEN k > 3 THEN d END) lc, "
                    + "first(s) fs, last(s) ls, first_not_null(s) fns, last_not_null(s) lns, first(u) fu, last(u) lu, first_not_null(u) fnu, "
                    + "last_not_null(uw) lnuw, first(hl) fhl, last(hl) lhl, first_not_null(hl) fnhl, last_not_null(hl) lnhl, first(q1) fq1, last(q2) lq2, "
                    + "first_not_null(q4) fnq4, last_not_null(q8) lnq8, first(q16) fq16, last_not_null(q16) lnq16, first(q32) fq32, last(q32) lq32, "
                    + "first_not_null(q32) fnq32, arg_max(ts, uw) amtu, arg_min(n, u) amnu, arg_max(u, ts) amut, arg_min(uw, n) amuw, "
                    + "last(CASE WHEN k > 3 THEN u END) lcu, first(q16 + q16) fq16c, last_not_null(CASE WHEN k > 3 THEN hl END) lnchl";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM ao",
                    "SELECT k, " + calls + " FROM ao",
                    "SELECT s, " + calls + " FROM ao",
                    "SELECT h, " + calls + " FROM ao",
                    "SELECT k % 3 kk, s, " + calls + " FROM ao",
                    "SELECT " + calls + " FROM ao WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM ao WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM ao WHERE id < 0",
                    "SELECT " + calls + " FROM ao WHERE id < 0",
                    "SELECT " + calls + " FROM ao WHERE id = 1"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT k, s, " + calls + " FROM ao GROUP BY ROLLUP(k, s)",
                    "SELECT k, s, first(v), last(d), arg_max(d, w), bool_or(t) FROM ao GROUP BY CUBE(k, s)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateOrderedMergesByTokenInParallel() throws Exception {
        // the partial states of first(), last(), their _not_null forms, arg_max() and arg_min() keep their rows' scan
        // row ids and merge, in any order, to the serial result: arg_max() and arg_min() break a tie of keys by the
        // earlier row, which a serial execution keeps, see decision D5
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(AGGREGATE_ORDERED_TABLE.formatted("ao", 40_000, AGGREGATE_ORDERED_PARTITIONING), context);
            final String calls = "first(v) fv, last(d) ld, first_not_null(d) fnd, last_not_null(i) lni, first(ts) fts, arg_max(d, w) amx, "
                    + "arg_min(v, w) amn, arg_max(a, ts) ama, arg_min(d, w) amd, bool_and(t) ba, bool_or(v > 0) bo, first(v * 2) fv2, "
                    + "arg_max(id, w % 3) amt, first(s) fs, last_not_null(s) lns, first(u) fu, last_not_null(hl) lnhl, first(q32) fq32, "
                    + "last_not_null(q4) lnq4, arg_max(ts, uw) amtu, arg_min(u, ts) amut";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM ao",
                    "SELECT k, " + calls + " FROM ao ORDER BY k",
                    "SELECT h, " + calls + " FROM ao ORDER BY h",
                    "SELECT s, " + calls + " FROM ao WHERE id % 3 = 0 ORDER BY s"
            }) {
                assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                TestUtils.assertNotContains(sql, explainBatch(compiler, context, sql), "runs on one driver");
            }
            // isOrdered() has no partial merge, so its companions run on one driver too
            final String serial = "SELECT k, arg_max(d, w) amx, arg_min(v, w) amn, isOrdered(id) o FROM ao ORDER BY k";
            assertAggregateOrderedMatchesSerialLegacy(compiler, context, serial);
            TestUtils.assertContains(serial, explainBatch(compiler, context, serial), "accumulates values in input order");
            // a CHAR that is no digit fails its cast to INT, which no row of ao computes
            final String fallible = "SELECT k, first(CASE WHEN id < 0 THEN 'x' ELSE '1' END::INT + id::INT) FROM ao ORDER BY k";
            assertAggregateOrderedMatchesSerialLegacy(compiler, context, fallible);
            TestUtils.assertContains(fallible, explainBatch(compiler, context, fallible), "merges partial groups");
        });
    }

    @Test
    public void testAggregateOrderedOfASuspendedWalWaitFails() throws Exception {
        // the wait for a transaction a suspended table never applies fails the aggregation that reads the row: legacy reads
        // the rows its functions need, the batch engine computes a value that waits for every row ahead of the groups, and
        // reads one row alone for first() without keys
        assertMemoryLeak(() -> {
            execute("CREATE TABLE suspended (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("suspended")).setSuspended(ErrorTag.NONE, "test");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = " OR wait_wal_table('suspended', 5)";
            final String[][] outcomes = {
                    // null: legacy succeeds, as first() reads the first row of a group, v = 1, 2 or 3; arg_max() of a key that
                    // falls reads the first row too; bool_or() is decided at the first row of every group
                    {"SELECT k, first(CASE WHEN v <> 8" + waits + " THEN v END) f FROM w", null},
                    {"SELECT first(CASE WHEN v <> 8" + waits + " THEN v END) f FROM w", null},
                    {"SELECT k, arg_max(CASE WHEN v <> 9" + waits + " THEN v END, -v) a FROM w", null},
                    {"SELECT k, bool_or(CASE WHEN v < 4" + waits + " THEN v > 0 END) b, count() c FROM w", null},
                    // last() and sum() read every row, and the key of every row is read
                    {"SELECT k, last(CASE WHEN v <> 8" + waits + " THEN v END) l FROM w", "table is suspended"},
                    {"SELECT k, first(v) f, sum(CASE WHEN v <> 8" + waits + " THEN v END) s FROM w", "table is suspended"},
                    {"SELECT CASE WHEN v <> 8" + waits + " THEN k END g, first(v) f FROM w", "table is suspended"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] outcome : outcomes) {
                    final String sql = outcome[0];
                    final String legacy = aggregateOrderedOutcome(sql);
                    if (outcome[1] == null) {
                        Assert.assertTrue(sql + ": " + legacy, legacy.startsWith("rows "));
                    } else {
                        TestUtils.assertContains(sql, legacy, outcome[1]);
                    }
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertContains(sql, aggregateOrderedOutcome(sql), sql.startsWith("SELECT first(") ? "rows f\n1\n" : "table is suspended");
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateOrderedOfRandomValuesMatchesLegacy() throws Exception {
        // arguments, order keys and keys that draw a random value for each row
        assertMemoryLeak(() -> {
            for (String random : new String[]{"rnd_int()", "rnd_int(1, 9, 2)", "rnd_long()", "rnd_double()"}) {
                assertAggregatesOfRandomValuesMatchLegacy(random, "",
                        "SELECT x % 3 k, first($r) v, count() c FROM $rows",
                        "SELECT x % 3 k, last($r) v FROM $rows",
                        "SELECT x % 3 k, first_not_null($r) v FROM $rows",
                        "SELECT x % 3 k, last_not_null($r) v FROM $rows",
                        "SELECT x % 3 k, arg_max($r, x % 13) v FROM $rows",
                        "SELECT x % 3 k, arg_min(x, $r) v FROM $rows",
                        "SELECT x % 3 k, max($r) v FROM $rows",
                        "SELECT last($r) v, count() c FROM $rows",
                        "SELECT $r k, first(x) f, last(x) l, count() c FROM $rows",
                        "SELECT first(r) f, last_not_null(r) l, arg_max(w, r) am, bool_or(r > 8) bo FROM (SELECT x w, $r r FROM $rows)"
                );
                assertAggregatesOfRandomValuesMatchLegacy(random, " WHERE x % 7 <> 0",
                        "SELECT k, first(r) f, last(r) l, arg_max(r, w) am, bool_and(r > 1) ba, count() c FROM (SELECT x % 3 k, x w, $r r FROM $rows) WHERE w % 7 <> 0");
            }
            assertAggregatesOfRandomValuesMatchLegacy("rnd_boolean()", "", "SELECT x % 1_700 k, bool_or($r) v FROM $rows", "SELECT x % 1_700 k, bool_and($r) v FROM $rows");
        });
    }

    @Test
    public void testAggregateOrderedOfWaitingValuesResumesOverAParallelScan() throws Exception {
        // each driver computes the argument that waits for WAL progress of its rows; the one whose row waits suspends, and
        // first() and last() find the same rows as legacy
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE p AS (
                        SELECT timestamp_sequence(0, 10_000_000) ts, x v, x % 7 k FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String value = waitingValue("v", 1_501);
            final String[] queries = {
                    "SELECT k, count() c, sum(" + value + ") s, max(" + value + ") m, first(v) f, last(v) l FROM p GROUP BY k ORDER BY k",
                    "SELECT count() c, sum(" + value + ") s, min(" + value + ") m, first(v) f FROM p"
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.changePageFrameSizes(100, 100);
                for (String sql : queries) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
                    Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Table Scan") && line.endsWith("4 |")));
                    Assert.assertEquals(plan.toString(), 1, countPlanLines(plan.toString(), "Partial Group By", 4));
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            }
            // BATCH computes the value once for the two aggregates of it
            assertWaitSuspends(4, 100, false, queries);
        });
    }

    @Test
    public void testAggregateOrderedOfWalWaitingValueKeepsPartialStates() throws Exception {
        // the driver whose value waits for WAL progress suspends with its partial states, and goes on with that value
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createAggregateOrderedTable("ao", 5_000);
            final String waits = "CASE WHEN id <> 4 OR wait_wal_table('waiting') THEN v END";
            final String[] queries = {
                    "SELECT k, first(" + waits + ") FROM ao ORDER BY k",
                    // a key without ties, among which the workers of LEGACY choose by chance
                    "SELECT k, arg_max(" + waits + ", w * 5_001 + id) FROM ao ORDER BY k",
                    "SELECT k, bool_or(" + waits + " > 0) FROM ao ORDER BY k"
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    final StringSink sink = new StringSink();
                    TestUtils.printSql(engine, context, "EXPLAIN " + sql, sink);
                    Assert.assertEquals(sink.toString(), 1, countPlanLines(sink.toString(), "Partial Group By", 4));
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            }
            assertWaitSuspends(4, 100, false, queries);
        });
    }

    @Test
    public void testAggregateOrderedReadsValuesAtLegacyRowsOnly() throws Exception {
        // a value that fails at a row whose update does not read it fails nothing, as legacy's function never reads it
        // there: first() reads the first row of a group, last() and the _not_null forms every row, arg_max() and
        // arg_min() the rows whose key wins, bool_and() and bool_or() the rows before the group decides; a value that
        // fails where an update reads it fails the aggregation with the error legacy raises, at the earliest such row. The
        // batch engine reads the last row alone for last() without keys
        assertMemoryLeak(() -> {
            createAggregateOrderedTable("ao", 20_000);
            final String x1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String y1000 = "CASE WHEN id = 1_000 THEN 'y' ELSE '1' END::INT";
            final String y2000 = "CASE WHEN id = 2_000 THEN 'y' ELSE '1' END::INT";
            final String often = AGGREGATE_ORDERED_FAILS_OFTEN;
            final String oftenLong = "(CASE WHEN id % 3 = 0 AND id > 7 THEN 'x' ELSE '1' END::LONG + id)";
            // false at the first rows of every group of k, then failing often
            final String falseFirst = "CASE WHEN id % 3 = 0 AND id > 7 THEN 'x' WHEN id < 8 THEN '0' ELSE '1' END::INT > 0";
            final String trueFirst = "CASE WHEN id % 3 = 0 AND id > 7 THEN 'x' ELSE '1' END::INT > 0";
            final String[][] outcomes = {
                    // null: succeeds, otherwise the value whose conversion fails
                    {"SELECT first(" + x1000 + ") FROM ao", null},
                    {"SELECT k, first(" + often + "), count() FROM ao", null},
                    {"SELECT k, first(" + often + ") FROM ao WHERE id > 7", "x"},
                    {"SELECT k, bool_and(" + falseFirst + ") FROM ao", null},
                    {"SELECT k, bool_or(" + trueFirst + ") FROM ao", null},
                    {"SELECT bool_or(" + falseFirst + ") FROM ao", null},
                    {"SELECT bool_or(CASE WHEN id = 1_000 THEN 'x' ELSE '0' END::INT > 0) FROM ao", "x"},
                    {"SELECT k, bool_and(" + trueFirst + ") FROM ao", "x"},
                    {"SELECT k, arg_max(" + oftenLong + ", -id) FROM ao", null},
                    {"SELECT k, arg_min(" + often + ", id::DOUBLE) FROM ao", null},
                    {"SELECT k, arg_max(" + oftenLong + ", id) FROM ao", "x"},
                    {"SELECT last(" + x1000 + ") FROM ao", "x"},
                    {"SELECT k, last_not_null(" + often + ") FROM ao", "x"},
                    {"SELECT k, first(CASE WHEN id = 3 THEN 'x' ELSE '1' END::INT) FROM ao", "x"},
                    {"SELECT k, first(" + x1000 + "), last(" + y1000 + ") FROM ao", "y"},
                    {"SELECT first(" + x1000 + "), sum(" + y2000 + ") FROM ao", "y"},
                    {"SELECT k, first(" + often + "), sum(" + y2000 + ") FROM ao", "y"},
                    {"SELECT k, s, first(" + x1000 + ") FROM ao GROUP BY ROLLUP(k, s)", null},
                    {"SELECT k, s, last(" + x1000 + ") FROM ao GROUP BY ROLLUP(k, s)", "x"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] outcome : outcomes) {
                    final String sql = outcome[0];
                    final String legacy = aggregateOrderedOutcome(sql);
                    if (outcome[1] == null) {
                        Assert.assertTrue(sql + ": " + legacy, legacy.startsWith("rows "));
                    } else {
                        Assert.assertEquals(sql, "inconvertible value: " + outcome[1] + " [CHAR -> " + (sql.contains("::LONG") ? "LONG" : "INT") + "]", legacy);
                    }
                    final String expected = sql.startsWith("SELECT last(") ? "rows last\n1\n" : legacy;
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(sql, inGroupOrder(sql, expected), inGroupOrder(sql, aggregateOrderedOutcome(sql)));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            // a DECIMAL value that fails is an error of its cell in the argument's own type, which the update raises where
            // it reads it, as a batch or row by row
            final String decimal = "CASE WHEN id = 1_000 THEN 10 ELSE 0 END::DECIMAL(2, 2)";
            final String randomDecimal = "CASE WHEN id = 1_000 OR rnd_int() = 0 THEN 10 ELSE 0 END::DECIMAL(2, 2)";
            sqlExecutionContext.setParallelGroupByEnabled(false);
            for (String[] outcome : new String[][]{
                    {"SELECT k, first(" + decimal + ") FROM ao", null},
                    {"SELECT first(" + decimal + ") FROM ao", null},
                    {"SELECT k, last(" + decimal + ") FROM ao", "inconvertible value: 10 [INT -> DECIMAL(2,2)]"},
                    {"SELECT k, first_not_null(" + randomDecimal + ") FROM ao", "inconvertible value: 10 [INT -> DECIMAL(2,2)]"}
            }) {
                final String sql = outcome[0];
                final String legacy = aggregateOrderedOutcome(sql);
                if (outcome[1] == null) {
                    Assert.assertTrue(sql + ": " + legacy, legacy.startsWith("rows "));
                } else {
                    Assert.assertEquals(sql, outcome[1], legacy);
                }
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, inGroupOrder(sql, legacy), inGroupOrder(sql, aggregateOrderedOutcome(sql)));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            // the aggregation runs again after a failure
            assertAggregateKernelMatchesLegacy("SELECT k, first(v), last(d), arg_max(d, w) FROM ao");
        });
    }

    @Test
    public void testAggregateOrderedResumesAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates and resumes with the tokens, the groups and
        // the values it computed
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id
        assertMemoryLeak(() -> {
            createAggregateOrderedTable("ao", 5_000);
            final String value = "CASE WHEN test_latched_counter() AND id > 0 THEN v END";
            final String keyless = "SELECT first(" + value + ") f, last(" + value + ") l, arg_max(d, " + value + ") a, bool_or(" + value + " > 0) b FROM ao";
            final String keyed = "SELECT k, first(" + value + ") f, last_not_null(" + value + ") l, arg_min(" + value + ", w) a FROM ao ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateOrderedResumesAfterWalWaits() throws Exception {
        // an argument or a key that waits for WAL progress is computed ahead of the groups: a wait suspends the row that
        // waits, and the same row resumes there with the values computed before the wait, so every function runs as
        // often as in a run without a wait
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END";
            // legacy computes an argument only for the rows that its aggregate reads
            assertWaitSuspends(1, -1, false,
                    "SELECT k, first(" + value + ") f, last(" + value + ") l, arg_max(v, " + value + ") a, bool_or(" + value + " > 2) b FROM w ORDER BY k",
                    // and once for each of them; count() counts the row that waits once
                    "SELECT count() c, first(v) f, last_not_null(" + value + ") l, sum(" + value + ") s FROM w");
            assertWaitSuspends(1,
                    "SELECT " + value + " g, first(v) f, last(v) l FROM w ORDER BY g",
                    // last() reads the value of v = 5, which waits in the order-sensitive chain
                    "SELECT k, first(r) f, last(r) l, arg_min(r, v) a FROM (SELECT k, v, CASE WHEN v <> 5 OR wait_wal_table('waiting') THEN rnd_int(1, 1_000, 0) END r "
                            + "FROM w) ORDER BY k"
            );
            for (String sql : new String[]{
                    "SELECT k, first(" + value + ") f FROM w",
                    "SELECT " + value + " g, first(v) f FROM w",
                    "SELECT k, first(r) f FROM (SELECT k, CASE WHEN v <> 5 OR wait_wal_table('waiting') THEN rnd_int(1, 1_000, 0) END r FROM w)"
            }) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateOverAndUnderOtherOperators() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT a_symbol, count() c, sum(a_int) s FROM all_types) WHERE c > 1_000 AND a_symbol <> 'ZZZ'",
                    "SELECT a_symbol, max(a_int) + 1 m, count() * 2 c2 FROM all_types",
                    "SELECT k, sum(x) s, count() c FROM (SELECT a_int % 3 k, a_long * 2 x FROM all_types WHERE a_boolean)",
                    "SELECT * FROM (SELECT a_int % 5 k, first(a_symbol) f, last(a_symbol) l FROM all_types) WHERE f = l OR f IS NULL",
                    "SELECT c, count() n FROM (SELECT a_symbol, a_boolean, count() c FROM all_types)",
                    "SELECT s, count() n, max(c) m FROM (SELECT a_symbol s, a_byte, count() c FROM all_types WHERE a_int > 0) WHERE s IS NOT NULL",
                    "SELECT max(c) m, min(c) mi FROM (SELECT a_varchar, count() c FROM all_types)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
            }
        });
    }

    @Test
    public void testAggregateParComputedKeysKeepPartialStates() throws Exception {
        // the drivers keep partial groups by computed keys too, and by the time of a table in its order
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ak AS (" + aggregateParTableQuery(40_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                // {query, the operator of the drivers}
                final String[][] queries = {
                        {"SELECT timestamp_floor('10m', ts) b, count() c, max(v) mv, sum(v) sv, min(d) md FROM ak GROUP BY b ORDER BY b", "Stream Group By"},
                        {"SELECT ts, count() c, max(v) mv, sum(v) sv FROM ak SAMPLE BY 10m ORDER BY ts", "Stream Group By"},
                        {"SELECT k % 5 m, h::DOUBLE hd, count() c, bit_or(v) bo FROM ak GROUP BY m, hd ORDER BY m, hd", "Partial Group By"},
                        {"SELECT concat(s, '-', k % 3) t, count() c, max(d) md FROM ak GROUP BY t ORDER BY t", "Partial Group By"}
                };
                for (String[] query : queries) {
                    final String sql = query[0];
                    TestUtils.assertEquals(sql, printRows(compiler, serial, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql, plan, query[1]);
                    TestUtils.assertNotContains(sql, plan, "runs on one driver");
                    Assert.assertEquals(sql, 0, aggregateParLegacyCalls(engine, compiler, context, sql));
                }
            }
        });
    }

    @Test
    public void testAggregateParDenseAndMappedInputsShareOnlyTheSameColumn() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE selected_args AS (SELECT (x % 16)::INT k,"
                    + " CASE WHEN x % 31 = 0 THEN NULL ELSE (x * 7)::INT END i,"
                    + " CASE WHEN x % 23 = 0 THEN NULL ELSE x * -3L END j,"
                    + " CASE x % 3 WHEN 1 THEN 1.0E9 WHEN 2 THEN -1.0E9 ELSE x::DOUBLE END d, (x % 10)::DECIMAL(4, 0) n,"
                    + " timestamp_sequence(0, 1000) ts FROM long_sequence(90000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT k, min(i), max(i), min(j), max(j), sum(d), max(d), count(), sum(n) FROM ("
                    + "SELECT k, i, j, d, n FROM selected_args UNION ALL SELECT k, i, j, d, n FROM selected_args WHERE i % 5 <> 0)";
            assertAggregateParRowsWithinBudgets(compiler, context, sql, 0, 4L << 20, 0);
        });
    }

    @Test
    public void testAggregateParDriversRaiseTheFailureOfARow() throws Exception {
        // the drivers of a join fail at rows of their own, of which the query raises one; the execution after a failure
        // starts clean
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE af AS (" + aggregateParTableQuery(20_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute(AGGREGATE_PAR_KEYS, context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (int first : new int[]{700, 1_301, 2_047, 9_000}) {
                    final String sql = "SELECT k, sum(" + aggregateParFailing(first, 41) + ") s, stddev(d) sd, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM af JOIN ak ON k = kk";
                    final String expected = fuzzFixRows(compiler, serial, sql, QueryEngine.LEGACY);
                    TestUtils.assertContains(sql, expected, "error: inconvertible value: " + first * 100_000L + " [LONG -> DECIMAL(5,0)]");
                    assertAggregateParFailure(sql, fuzzFixRows(compiler, context, sql, QueryEngine.BATCH), new int[]{first, 41});
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                }
                // {the first row whose key fails, the first row whose argument fails}
                for (int[] rows : new int[][]{{700, 1_300}, {1_300, 700}, {3_000, 12_000}}) {
                    final String sql = "SELECT " + aggregateParFailing(rows[0], 37) + " b, sum(" + aggregateParFailing(rows[1], 41)
                            + ") s, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM af JOIN ak ON k = kk GROUP BY b";
                    final String expected = fuzzFixRows(compiler, serial, sql, QueryEngine.LEGACY);
                    TestUtils.assertContains(sql, expected, "error: inconvertible value: " + Math.min(rows[0], rows[1]) * 100_000L + " [LONG -> DECIMAL(5,0)]");
                    assertAggregateParFailure(sql, fuzzFixRows(compiler, context, sql, QueryEngine.BATCH), new int[]{rows[0], 37}, new int[]{rows[1], 41});
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                }
                final String clean = "SELECT k, sum(d) s, stddev(d) sd, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM af JOIN ak ON k = kk";
                assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, clean, QueryEngine.LEGACY)),
                        sortedRows(printTypedRows(compiler, context, clean, QueryEngine.BATCH)));
            }
        });
    }

    @Test
    public void testAggregateParGroupsMergeInAnyOrder() throws Exception {
        // the final aggregate merges the partial groups of the drivers as they come, for keys of every kind, for few
        // groups and for many: the rows are those of a serial execution, up to the rounding of the floating-point sums,
        // and an ORDER BY sorts them. A factory answers from the rows its table holds at each execution, none, a table
        // full of them or one
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(512, 512);
            engine.execute("CREATE TABLE gm (id LONG, few SYMBOL, many SYMBOL CAPACITY 4_096, i INT, l LONG, vc VARCHAR, d DOUBLE, f FLOAT, w DOUBLE, y DOUBLE, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] keys = {"few", "many", "i", "l", "vc", "many, i", "few, l"};
            final String calls = "sum(d) sd, avg(d) ad, ksum(d) kd, nsum(d) nd, sum(f) sf, avg(f) af, avg(v) av, stddev(w) dw, "
                    + "geomean(w) gw, weighted_avg(d, w) wa, vwap(w, w) vw, sum(y) sy, avg(y) ay, sum(v) sv, count(d) cd, count() c, min(d) mi, max(v) ma";
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            // the tables the factories read, each a list of the inserts between their executions
            final String[][] tables = {{null, mergeOrderRows(1, 20_000), mergeOrderRows(20_001, 7_000)}, {mergeOrderRows(5, 1)}};
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String[] table : tables) {
                    engine.execute("TRUNCATE TABLE gm", context);
                    for (String key : keys) {
                        final String sql = "SELECT " + key + ", " + calls + " FROM gm GROUP BY " + key;
                        final String plan = explainBatch(compiler, context, sql);
                        TestUtils.assertContains(sql, plan, "Partial Group By");
                        TestUtils.assertContains(sql, plan, "merges partial groups");
                        TestUtils.assertNotContains(sql, plan, "Gather");
                        context.setQueryEngine(QueryEngine.BATCH);
                        factories.add(compiler.compile(sql, context).getRecordCursorFactory());
                        factories.add(compiler.compile(sql + " ORDER BY " + key, context).getRecordCursorFactory());
                        context.setQueryEngine(QueryEngine.LEGACY);
                    }
                    for (String rows : table) {
                        if (rows != null) {
                            engine.execute("INSERT INTO gm " + rows, context);
                        }
                        for (int i = 0; i < keys.length; i++) {
                            final String sql = "SELECT " + keys[i] + ", " + calls + " FROM gm GROUP BY " + keys[i] + " ORDER BY " + keys[i];
                            final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                            context.setQueryEngine(QueryEngine.BATCH);
                            for (int run = 0; run < 2; run++) {
                                // the text of the keys, each unique, orders the lines before any rounded value does
                                assertWithinNumericRule(sortedRows(expected), sortedRows(aggregateParRows(factories.getQuick(2 * i), context)));
                                assertWithinNumericRule(expected, aggregateParRows(factories.getQuick(2 * i + 1), context));
                            }
                            context.setQueryEngine(QueryEngine.LEGACY);
                        }
                    }
                    Misc.freeObjListAndClear(factories);
                }
            } finally {
                Misc.freeObjList(factories);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testAggregateParGroupsMergeInAnyOrderUnderEveryConsumer() throws Exception {
        // whatever reads the groups of a GROUP BY reads the same set of them, of native and Parquet partitions and of a
        // column added after the first rows, and gives its own rows the order it promises
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(512, 512);
            engine.execute("CREATE TABLE gm AS (" + mergeOrderRows(1, 9_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE gm ADD COLUMN late DOUBLE", context);
            engine.execute("INSERT INTO gm SELECT *, id / 3.0 FROM (" + mergeOrderRows(9_001, 9_000) + ")", context);
            engine.execute("ALTER TABLE gm CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T02'", context);
            context.getBindVariableService().setLong(0, 700);
            final String groups = "SELECT i, sum(d) s, avg(late) a, count() c FROM gm WHERE id > $1 GROUP BY i";
            // {query, whether the query orders its rows}
            final Object[][] queries = {
                    {groups, false},
                    {groups + " ORDER BY i", true},
                    {groups + " ORDER BY i DESC LIMIT 7", true},
                    {groups + " ORDER BY i LIMIT -7", true},
                    {groups + " ORDER BY c DESC, i LIMIT 11", true},
                    {"SELECT * FROM (" + groups + ") WHERE s > 100 OR a = NULL", false},
                    {"SELECT i % 5 m, sum(s) s, max(a) a, sum(c) c FROM (" + groups + ") GROUP BY m", false},
                    {"SELECT DISTINCT i, c FROM (" + groups + ")", false},
                    {"WITH g AS (" + groups + ") SELECT p.i, p.s, q.a FROM g p JOIN g q ON p.i = q.i", false},
                    {"WITH g AS (" + groups + ") SELECT p.i, p.s, q.a FROM g p LEFT JOIN (g WHERE i > 0) q ON p.i = q.i", false},
                    {"SELECT gm.id, g.s FROM gm JOIN (" + groups + ") g ON gm.i = g.i WHERE gm.id % 97 = 0", false},
                    {"SELECT i, c FROM (" + groups + ") UNION SELECT i, count() FROM gm GROUP BY i", false},
                    {"SELECT i, c FROM (" + groups + ") EXCEPT SELECT i, count() FROM gm GROUP BY i", false},
                    {"SELECT i, c FROM (" + groups + ") INTERSECT SELECT i, count() FROM gm GROUP BY i", false},
                    {"SELECT i, s, row_number() OVER (ORDER BY i) r, sum(c) OVER (PARTITION BY i % 7 ORDER BY i) sc FROM (" + groups + ")", false},
                    {"SELECT l, sum(d) s, avg(w) a FROM gm JOIN (SELECT DISTINCT few kf FROM gm) k ON few = kf GROUP BY l", false}
            };
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (Object[] query : queries) {
                    final String sql = (String) query[0];
                    final boolean isOrdered = (boolean) query[1];
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql, plan, "Partial Group By");
                    TestUtils.assertNotContains(sql, plan, "order for Group By");
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                    assertWithinNumericRule(isOrdered ? expected : sortedRows(expected), isOrdered ? actual : sortedRows(actual));
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testAggregateParKeyedFamiliesThatRoundMergePartialGroups() throws Exception {
        // the families whose partial states merge with rounding, and computed keys over them, keep partial groups in the
        // drivers of scans, UNION ALL and join probes: their rows equal legacy's serial rows but for the rounding of sums
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ao AS (" + aggregateParTableQuery(60_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute(AGGREGATE_PAR_KEYS, context);
            final String ordered = "sum(d) s, avg(d) a, ksum(d) ks, nsum(d) ns, stddev(d) sd, var_samp(d) vs, skewness(d) sk, kurtosis(d) ku, "
                    + "corr(d, v) co, covar_pop(d, v) cp, regr_slope(d, v) rs, weighted_avg(d, w) wa, vwap(d, w) vw, geomean(w) g, sum(f) sf, "
                    + "avg(v) av, sum(dec) sdec, avg(dec) adec, first(d) fd, last(d) ld, arg_max(d, v) am, count() c, " + AGGREGATE_PAR_DECIMAL_SUM;
            final String union = aggregateParUnion("ao", 30_000);
            final String[] queries = {
                    "SELECT h, " + ordered + " FROM ao",
                    "SELECT k, " + ordered + " FROM " + union,
                    "SELECT h, " + ordered + " FROM ao JOIN ak ON k = kk WHERE id % 3 <> 0",
                    "SELECT s, k, " + ordered + " FROM " + union,
                    "SELECT k % 4 m, v % 7 b, sum(d) s, avg(d) a, stddev(d) sd, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM ao JOIN ak ON k = kk GROUP BY m, b",
                    "SELECT k, sum(d * 2) s, avg(v + 1) a, first(d - 1) fd, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM ao JOIN ak ON k = kk",
                    "SELECT dec, sum(d) s, count() c, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM " + union,
                    // ties of the keys of arg_max() and arg_min() across the drivers keep the earliest row
                    "SELECT k, arg_max(id, v % 3) amx, arg_min(id, h % 5) amn, sum(d) s, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM ao JOIN ak ON k = kk"
            };
            // Timestamp-ordered join preserves ao.ts, so grouping by timestamp_floor streams in parallel.
            final String streamed = "SELECT k % 4 m, timestamp_floor('1h', ts) b, sum(d) s, avg(d) a, stddev(d) sd, "
                    + AGGREGATE_PAR_DECIMAL_SUM + " FROM ao JOIN ak ON k = kk GROUP BY m, b";
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    final String batch = printTypedRows(compiler, context, sql, QueryEngine.BATCH);
                    // legacy lays its groups out by its own maps, which order no row of a GROUP BY without ORDER BY
                    assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, sql, QueryEngine.LEGACY)), sortedRows(batch));
                    assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, sql, QueryEngine.BATCH)), sortedRows(batch));
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql, plan, "Partial Group By");
                    TestUtils.assertContains(sql, plan, "merges partial groups");
                    TestUtils.assertNotContains(sql, plan, "runs on one driver");
                    Assert.assertEquals(sql, 0, aggregateParLegacyCalls(engine, compiler, context, sql));
                }
                final String streamedBatch = printTypedRows(compiler, context, streamed, QueryEngine.BATCH);
                assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, streamed, QueryEngine.LEGACY)), sortedRows(streamedBatch));
                assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, streamed, QueryEngine.BATCH)), sortedRows(streamedBatch));
                final String streamedPlan = explainBatch(compiler, context, streamed);
                TestUtils.assertContains(streamed, streamedPlan, "Stream Group By");
                TestUtils.assertNotContains(streamed, streamedPlan, "runs on one driver");
                Assert.assertEquals(streamed, 0, aggregateParLegacyCalls(engine, compiler, context, streamed));
            }
        });
    }

    @Test
    public void testAggregateParKeylessMorselStatesGiveOneResultForEveryDriverCount() throws Exception {
        // D1 combines the states of a keyless floating reduction in morsel scan order. Factories prepared or opened
        // with 1, 2, 4 or 8 drivers must return identical bits. Legacy's serial reductions agree within document 16's
        // relative 1e-12 rule for DOUBLE, or exactly where no addition rounds. The rows that a join finds stay in the
        // morsel of the row that finds them, and with one of them for a row at most, in its place.
        runParallel(8, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE am AS (" + aggregateParTableQuery(400_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute(AGGREGATE_PAR_KEYS, context);
            assertAggregateParKeylessBits(engine, compiler, context, "SELECT sum(d * kk) s, avg(d) a, stddev(d) sd, count() c FROM am JOIN ak ON k = kk");
            assertAggregateParKeylessBits(engine, compiler, context, "SELECT sum(d * coalesce(kk, 3)) s, avg(d) a, stddev(d) sd, count() c FROM am LEFT JOIN ak ON k = kk AND kk <> 5");
            final String sql = "SELECT sum(d) s, avg(d) a, ksum(d) ks, nsum(d) ns, stddev(d) sd, var_pop(d) vp, skewness(d) sk, kurtosis_samp(d) ku, "
                    + "avg(v) av, count() c, count(d) cd, min(d) mi, max(d) ma, sum(v) sv, first(d) fd, last(d) ld FROM am WHERE id % 7 <> 3";
            assertAggregateParKeylessBits(engine, compiler, context, sql);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                // the moments of a constant merge across the morsels with equal means kept exact (D4): no variance, and
                // NULL for the skewness and the kurtosis, as a serial execution gives
                final String constant = "SELECT stddev(c) sd, var_samp(c) vs, skewness(c) sk, kurtosis_samp(c) ku, avg(c) a FROM (SELECT 7.25 + k * 0 c FROM am)";
                TestUtils.assertEquals(printRows(compiler, serial, constant, QueryEngine.LEGACY), printRows(compiler, context, constant, QueryEngine.BATCH));
                TestUtils.assertContains(explainBatch(compiler, context, constant), "merges the partial states of the morsels in scan order");
            }
            Assert.assertEquals(0, aggregateParLegacyCalls(engine, compiler, context, sql));
        });
    }

    @Test
    public void testAggregateParKeylessMorselStatesOverRuntimeIntervalsGiveOneResultForEveryDriverCount() throws Exception {
        // D1 over a scan whose intervals each execution evaluates: the frames of the plan's first execution, which the
        // planning extracts, and those of every later execution split into the same morsels whatever the drivers the
        // plan was compiled or opened with, so all of them return the bits of the same rows read without intervals,
        // which every driver count agrees on. Intervals of a function the template cannot build again generate the plan
        // for each execution, as its first; those of a bind variable build from the template of the plan.
        runParallel(8, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE am AS (" + aggregateParTableQuery(400_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String calls = "SELECT sum(d) s, avg(d) a, ksum(d) ks, stddev(d) sd, var_pop(d) vp, skewness(d) sk, kurtosis_samp(d) ku FROM am ";
            // 3000-01-01, after every row
            context.getBindVariableService().setTimestamp(0, 32_503_680_000_000_000L);
            final long[] expectedBits;
            try (SqlExecutionContextImpl planning = aggregateParContext(engine, context, 0)) {
                planning.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(calls + "WHERE id % 7 <> 3", planning).getRecordCursorFactory()) {
                    expectedBits = aggregateParKeylessBits(factory, planning);
                }
            }
            for (String interval : new String[]{"ts < $1", "ts < dateadd('y', 1_000, now())"}) {
                final String sql = calls + "WHERE " + interval + " AND id % 7 <> 3";
                for (int drivers : new int[]{1, 2, 4, 8}) {
                    try (SqlExecutionContextImpl planning = aggregateParContext(engine, context, drivers)) {
                        TestUtils.assertContains(sql, explainBatch(compiler, planning, sql), "merges the partial states of the morsels in scan order");
                        planning.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, planning).getRecordCursorFactory()) {
                            Assert.assertArrayEquals(sql + ": first execution of the plan of drivers " + drivers, expectedBits,
                                    aggregateParKeylessBits(factory, planning));
                            for (int executing : new int[]{1, 2, 4, 8}) {
                                try (SqlExecutionContextImpl opening = aggregateParContext(engine, context, executing)) {
                                    Assert.assertArrayEquals(sql + ": plan of drivers " + drivers + " opened with " + executing, expectedBits,
                                            aggregateParKeylessBits(factory, opening));
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateParKeylessMorselsMergeOnlyMatchingFilterStates() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 256);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE mf AS (SELECT x, x::DOUBLE d, x::TIMESTAMP ts FROM long_sequence(8192)) TIMESTAMP(ts)", context);
            final String sql = "SELECT sum(d) FILTER (WHERE x BETWEEN 1001 AND 1050) s, avg(d) FILTER (WHERE x > 8000) a, "
                    + "first(x) FILTER (WHERE x > 4000) f, last(x) FILTER (WHERE x < 700) l, count(*) FILTER (WHERE x < 0) c FROM mf";
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                for (int drivers : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl planning = aggregateParContext(engine, context, drivers)) {
                        planning.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertContains(explainBatch(compiler, planning, sql), "merges the partial states of the morsels in scan order");
                        try (RecordCursorFactory factory = compiler.compile(sql, planning).getRecordCursorFactory()) {
                            for (int open = 0; open < 2; open++) {
                                TestUtils.assertEquals(expected, aggregateParRows(factory, planning));
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateParKeysOfEveryTypeRunPartitioned() throws Exception {
        // the drivers of a UNION ALL or a join partition their groups by a key of every type, alone or with another, or by
        // a computed one: each hashes a key alike, so the groups of a key meet in one partition, and the rows equal legacy's
        // serial rows but for the rounding of the sums
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            final String union = "(SELECT * FROM all_types WHERE ts < '2024-01-02' UNION ALL SELECT * FROM all_types WHERE ts >= '2024-01-02')";
            engine.execute("CREATE TABLE ab AS (SELECT x % 2 = 0 bb FROM long_sequence(2))", context);
            final String[] keys = {"a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date", "a_double",
                    "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16", "a_decimal32", "a_decimal64", "a_decimal128",
                    "a_decimal256", "a_uuid", "a_long128", "a_long256", "a_string", "a_varchar", "a_binary", "a_symbol", "a_array", "ts", "a_symbol, a_varchar",
                    "a_int, a_string, a_long256", "a_decimal256, a_array, a_binary"};
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String key : keys) {
                    final String sql = "SELECT " + key + ", sum(a_double) s, avg(a_float) a, sum(a_decimal8) sd, count() c FROM " + union;
                    assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, sql, QueryEngine.LEGACY)),
                            sortedRows(printTypedRows(compiler, context, sql, QueryEngine.BATCH)));
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                }
                // computed keys over the rows of a join
                for (String key : new String[]{"a_long::DOUBLE k", "a_int % 7 k", "concat(a_string, a_symbol) k", "timestamp_floor('1h', a_date) k", "ts::TIMESTAMP_NS k"}) {
                    final String sql = "SELECT " + key + ", sum(a_double) s, avg(a_float) a, sum(a_decimal8) sd, count() c FROM all_types JOIN ab ON a_boolean = bb GROUP BY k";
                    assertWithinNumericRule(sortedRows(printTypedRows(compiler, serial, sql, QueryEngine.LEGACY)),
                            sortedRows(printTypedRows(compiler, context, sql, QueryEngine.BATCH)));
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                }
            }
        });
    }

    @Test
    public void testAggregateParPartitionsReuseComputedKeys() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        runParallel(4, (engine, compiler, context) -> {
            final int rowCount = 6_000;
            engine.execute("CREATE TABLE agkeys AS (" + aggregateParTableQuery(rowCount) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String source = aggregateParUnion("agkeys", rowCount / 2);
            final String key = "timestamp_floor('1h', test_timestamp_counter(ts))";
            final String sql = "SELECT " + key + " bucket, h, dec, sum(d) total, first(d) f FROM " + source;
            final String reference = "SELECT timestamp_floor('1h', ts) bucket, h, dec, sum(d) total, first(d) f FROM " + source;
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String expected = printRows(compiler, serial, reference, QueryEngine.BATCH);
                TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                TestTimestampCounterFactory.COUNTER.set(0);
                // the drivers deliver their batches as they are ready, so the groups come in no fixed order
                TestUtils.assertEquals(sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                Assert.assertEquals(rowCount, TestTimestampCounterFactory.COUNTER.get());
            } finally {
                TestTimestampCounterFactory.COUNTER.set(0);
            }
        });
    }

    @Test
    public void testAggregateParPlansFollowTheMergeRules() throws Exception {
        // the drivers of a keyed aggregate keep partial groups whatever the merge of the states does, exact, by the place of
        // the rows, or with rounding; without keys, those of floating-point sums and moments keep a state per morsel, which
        // merge in the order of the morsels; isOrdered(), whose states merge in the order of the rows alone, runs on one
        // driver
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ar AS (" + aggregateParTableQuery(30_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ar2 AS (SELECT (x % 13)::INT k, x * 3 u FROM long_sequence(40))", context);
            engine.execute(AGGREGATE_PAR_KEYS, context);
            final String partial = "Partial Group By";
            final String morsels = "merges the partial states of the morsels in scan order";
            // {query, a fragment of its plan}
            final String[][] queries = {
                    {"SELECT k, count() c, min(d) mi, max(v) ma, bit_xor(v) bx, sum(v) sv FROM ar", partial},
                    {"SELECT k, first(d) f, last(v) l, arg_min(d, v) am FROM ar", partial},
                    {"SELECT k, sum(d) s, avg(d) a FROM ar", partial},
                    {"SELECT k, sum(d) s, avg(d) a FROM " + aggregateParUnion("ar", 15_000), partial},
                    {"SELECT k, sum(d) s, avg(d) a, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM ar", partial},
                    {"SELECT k, sum(d) s, avg(d) a, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM " + aggregateParUnion("ar", 15_000), partial},
                    {"SELECT k, isOrdered(v) o FROM ar", "runs on one driver as it accumulates values in input order"},
                    {"SELECT k, mode(v % 10) m FROM ar", partial},
                    {"SELECT k, string_agg(s, ',') sa FROM ar", partial},
                    {"SELECT " + aggregateParFailing(Integer.MAX_VALUE, 2) + " b, count() c FROM ar GROUP BY b", partial},
                    {"SELECT " + aggregateParFailing(Integer.MAX_VALUE, 2) + " b, sum(d) s FROM ar JOIN ak ON k = kk GROUP BY b", partial},
                    {"SELECT " + aggregateParFailing(Integer.MAX_VALUE, 2) + " b, " + AGGREGATE_PAR_DECIMAL_SUM + " FROM ar JOIN ak ON k = kk GROUP BY b", partial},
                    {"SELECT k::SYMBOL b, sum(d) s FROM ar GROUP BY b", partial},
                    {"SELECT count() c, min(d) mi, sum(v) sv FROM ar", partial},
                    {"SELECT sum(d) s, avg(d) a, count() c FROM ar", morsels},
                    {"SELECT ksum(d) ks, nsum(d) ns, var_samp(d) vs FROM ar", morsels},
                    {"SELECT sum(dec) sd, count() c FROM ar", partial},
                    {"SELECT sum(dec::DECIMAL(4, 2)) sd, count() c FROM ar", partial},
                    {"SELECT corr(d, v) co, geomean(w) g FROM ar", morsels},
                    // each row of ar2 with one k has the same u % 39, whichever of them the join finds first
                    {"SELECT ar.k, first(ar2.u % 39) f, last(ar2.u % 39) l, sum(ar.d) s FROM ar JOIN ar2 ON ar.k = ar2.k", partial}
            };
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                    if (query[1].equals(partial) && (sql.contains("sum(d)") || sql.contains("sum(ar.d)"))) {
                        assertWithinNumericRule(sortedRows(expected), sortedRows(actual));
                    } else if (sql.contains(" k,") || sql.contains("GROUP BY")) {
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                    } else {
                        assertWithinNumericRule(expected, actual);
                    }
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql, plan, query[1]);
                }
            }
        });
    }

    @Test
    public void testAggregateParProjectedBucketsKeepInterleavedRowsOfTheSameGroup() throws Exception {
        final CairoConfiguration bucketConfiguration = new CairoConfigurationWrapper(configuration) {
            @Override
            public int getSqlPageFrameMaxRows() {
                return 16384;
            }

            @Override
            public int getSqlPageFrameMinRows() {
                return 2048;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("projected-bucket-order", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, bucketConfiguration, (engine, compiler, context) -> {
            // values whose sums are exact in any order, as the kernels add the rows of a group in lanes
            engine.execute("CREATE TABLE bucket_cycles AS (SELECT ((x-1) * 250L)::TIMESTAMP ts, "
                    + "(CASE WHEN x < 16000 THEN x % 16 WHEN x % 31337 = 0 THEN NULL ELSE CASE x % 4 WHEN 1 THEN 0 WHEN 3 THEN 2 ELSE 1 END END)::INT k, "
                    + "CASE x % 8 WHEN 2 THEN 1099511627776.0 WHEN 4 THEN 1.0 WHEN 6 THEN -1099511627776.0 WHEN 0 THEN 1.0 ELSE x * 0.125 END d, (x % 10)::DECIMAL(4, 0) n "
                    + "FROM long_sequence(262144)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // Fifty milliseconds emits several batches of groups.
            for (String interval : new String[]{"1s", "50T"}) {
                for (String sql : new String[]{
                        "SELECT ts,k,avg(d),count(),sum(n) FROM bucket_cycles SAMPLE BY " + interval + " ALIGN TO CALENDAR ORDER BY ts,k",
                        "SELECT timestamp_floor('" + interval + "',ts) bucket,k,avg(d),count(),sum(n) FROM bucket_cycles GROUP BY bucket,k"
                }) {
                    final LongList expected = new LongList();
                    try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                        serial.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(serial)) {
                            final Record rec = cursor.getRecord();
                            while (cursor.hasNext()) {
                                expected.add(rec.getTimestamp(0));
                                expected.add(rec.getInt(1));
                                expected.add(Double.doubleToRawLongBits(rec.getDouble(2)));
                                expected.add(rec.getLong(3));
                            }
                        }
                    }
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "Stream Group By");
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (long limit : new long[]{0, 4L << 20, 2L << 20, 0}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            if (limit == 4L << 20 && expected.size() / 4 > BatchRuntime.BATCH_ROW_COUNT) {
                                try (RecordCursor partial = factory.getCursor(context)) {
                                    for (int i = 0; i <= BatchRuntime.BATCH_ROW_COUNT; i++) {
                                        Assert.assertTrue(partial.hasNext());
                                    }
                                    partial.toTop();
                                    Assert.assertTrue(partial.hasNext());
                                    Assert.assertEquals(expected.get(0), partial.getRecord().getTimestamp(0));
                                    Assert.assertEquals(expected.get(1), partial.getRecord().getInt(1));
                                    Assert.assertEquals(expected.get(2), Double.doubleToRawLongBits(partial.getRecord().getDouble(2)));
                                    Assert.assertEquals(expected.get(3), partial.getRecord().getLong(3));
                                }
                            }
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                int i = 0;
                                final Record rec = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    Assert.assertEquals(expected.get(i++), rec.getTimestamp(0));
                                    Assert.assertEquals(expected.get(i++), rec.getInt(1));
                                    Assert.assertEquals(expected.get(i++), Double.doubleToRawLongBits(rec.getDouble(2)));
                                    Assert.assertEquals(expected.get(i++), rec.getLong(3));
                                }
                                Assert.assertEquals(expected.size(), i);
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateParRepeatedCountKeepsNullableArgumentsAndReopensAfterCancellation() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE counted_keys AS (SELECT "
                    + "(CASE WHEN x <= 163840 THEN CASE WHEN x % 16 = 0 THEN NULL ELSE x % 16 END "
                    + "WHEN x = 241111 THEN -7 ELSE x % 257 END)::INT k, "
                    + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 1.0E9 WHEN 2 THEN -1.0E9 ELSE x * 0.125 END d, "
                    + "CASE WHEN x % 31 = 0 THEN NULL ELSE x END n, (x % 10)::DECIMAL(4, 0) w, timestamp_sequence(0, 25000) ts "
                    + "FROM long_sequence(310000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT k, sum(d), count(), count(d), count(n), min(n), max(n), sum(w), max(test_timestamp_counter(ts)) FROM counted_keys";
            final String expected;
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                expected = sortedRows(printRows(compiler, serial, sql, QueryEngine.LEGACY));
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // while the drivers still read rows
                new CounterCanceller(engine, 155_000).assertCancels(context, factory);
                assertAggregateParRowsWithinBudgets(factory, context, expected, 0, 2L << 20, 64L << 20, 0);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParRepeatedKeysOfAStreamAddUp() throws Exception {
        // batches whose keys repeat those of the batch before update the groups a worker holds with no lookup, in a
        // stream of any order and in the ordered one that a key of ascending values needs behind a join: each row
        // counts once. The DOUBLE values are whole numbers, whose sums are exact in any order of the rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE rk AS (SELECT (x % 16)::INT k, x % 16 l, (x % 100)::INT r, "
                    + "CASE WHEN x % 100 = 0 THEN NULL ELSE 's' || x % 100 END::SYMBOL s, (x % 1_000)::DOUBLE d, x v, timestamp_sequence(0, 25_000) ts "
                    + "FROM long_sequence(310_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String key : new String[]{"k", "l", "r", "s", "bucket"}) {
                    final String source = key.equals("bucket")
                            ? "(SELECT timestamp_floor('30m', ts)::LONG bucket, * FROM rk) JOIN (SELECT DISTINCT k kk FROM rk) ON k = kk" : aggregateParStream("rk");
                    // first() takes the value of the earliest row that any driver read
                    for (String calls : new String[]{"sum(d) s1, count() c, min(v) mi, max(v) ma", "sum(d) s1, avg(v) a", "sum(d) s1, first(v) f"}) {
                        final String sql = "SELECT " + key + ", " + calls + " FROM " + source;
                        TestUtils.assertContains(sql, explainBatch(compiler, context, sql), key.equals("bucket") ? "Stream Group By" : "Partial Group By");
                        final String expected = sortedRows(printRows(compiler, serial, sql, QueryEngine.LEGACY));
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (int run = 0; run < 2; run++) {
                                TestUtils.assertEquals(sql, expected, sortedRows(aggregateParRows(factory, context)));
                            }
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateParStreamReadsBackwardForDescendingGroups() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // groups by time that a consumer reads newest first come from a scan that reads its table backward, so a LIMIT ends
        // the scan early, while first(), last() and the texts of a group keep the order of the table
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(1_000, 1_000);
            engine.execute("CREATE TABLE newest AS (SELECT x v, (x % 7)::INT k, 't' || x t, timestamp_sequence(0, 10_000) ts "
                    + "FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String calls = "first(v) f, last(v) l, first(t) ft, last(t) lt, arg_max(t, v) am, sum(v) s, max(test_timestamp_counter(ts)) c";
            for (String sql : new String[]{
                    "SELECT timestamp_floor('10s', ts) h, " + calls + " FROM newest GROUP BY h ORDER BY h DESC",
                    "SELECT timestamp_floor('10s', ts) h, " + calls + " FROM newest WHERE k <> 3 GROUP BY h ORDER BY h DESC",
                    "SELECT ts, " + calls + " FROM newest SAMPLE BY 10s ORDER BY ts DESC",
                    "SELECT * FROM (SELECT ts, " + calls + " FROM newest SAMPLE BY 10s ORDER BY ts DESC) WHERE f % 2 = 1"
            }) {
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(sql, plan, "Stream Group By");
                TestUtils.assertContains(sql, plan, "order: ts desc");
                TestUtils.assertNotContains(sql, plan, "Sort");
                assertParallelMatchesLegacy(compiler, context, sql);
                assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 3");
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT timestamp_floor('1s', ts) h, " + calls
                    + " FROM newest GROUP BY h ORDER BY h DESC LIMIT 3", context).getRecordCursorFactory()) {
                TestTimestampCounterFactory.COUNTER.set(0);
                Assert.assertEquals(3, count(factory, context));
                final long rows = TestTimestampCounterFactory.COUNTER.get();
                Assert.assertTrue("rows read: " + rows, rows > 0 && rows < 200_000);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParSymbolCodesRebindAfterTruncateAndColumnTops() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE symbol_codes AS (SELECT x::DOUBLE d, (x * 1000000L)::TIMESTAMP ts FROM long_sequence(4096)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE symbol_codes ADD COLUMN s SYMBOL", context);
            final String insert = "INSERT INTO symbol_codes SELECT (x + 4096L)::DOUBLE, ((x + 4096L) * 1000000L)::TIMESTAMP, "
                    + "CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN '%s' WHEN 2 THEN '%s' ELSE '%s' END FROM long_sequence(18000)";
            engine.execute(String.format(insert, "red", "blue", "green"), context);
            final String sql = "SELECT s, sum(d), sum((d % 10)::DECIMAL(4, 0)), count() FROM symbol_codes GROUP BY s ORDER BY s";
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context);
                 SqlExecutionContextImpl one = aggregateParContext(engine, context, 0)) {
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(plan, "Partial Group By");
                one.setQueryEngine(QueryEngine.BATCH);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory oneFactory = compiler.compile(sql, one).getRecordCursorFactory();
                     RecordCursorFactory fourFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int pass = 0; pass < 2; pass++) {
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        for (int kib : new int[]{0, 4096, 0}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, kib * 1024L);
                            TestUtils.assertEquals(expected, aggregateParRows(oneFactory, one));
                            TestUtils.assertEquals(expected, aggregateParRows(fourFactory, context));
                        }
                        if (pass == 0) {
                            engine.execute("TRUNCATE TABLE symbol_codes", serial);
                            engine.execute(String.format(insert, "green", "red", "blue"), serial);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParVariableBucketResultsKeepTheWorkersText() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE bucket_text AS (SELECT ((x - 1) * 250L)::TIMESTAMP ts, "
                    + "(x % 16)::INT k, ('λ-' || (x % 509) || '-a variable-width value for this row')::VARCHAR t, "
                    + "(x % 17) * 0.5 d, (x % 10)::DECIMAL(4, 0) n FROM long_sequence(262144)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT timestamp_floor('50T', ts) bucket, k, first(t), last(t), avg(d), sum(n) "
                    + "FROM bucket_text GROUP BY bucket, k ORDER BY bucket, k";
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Stream Group By", 4));
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (long limit : new long[]{0, 32L << 20, 8L << 20, 16L << 20, 0}) {
                        if (memoryFloorRows(factory, context, limit, actual) == null) {
                            Assert.assertEquals(sql, 8L << 20, limit);
                            continue;
                        }
                        TestUtils.assertEquals("query memory limit " + limit, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testAggregateParWalWaitingValuesRunInDrivers() throws Exception {
        // the driver whose value waits for WAL progress suspends, over a scan and over a join, and the partial states of
        // first(), arg_max() and bool_or() lose and repeat no row
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE aw AS (" + aggregateParTableQuery(5_000) + ") TIMESTAMP(ts) PARTITION BY HOUR");
            execute(AGGREGATE_PAR_KEYS);
            final String waits = "CASE WHEN id <> 4 OR wait_wal_table('waiting') THEN v END";
            final String calls = "first(" + waits + ") f, arg_max(" + waits + ", w) am, bool_or(" + waits + " > 0) bo";
            final String[] queries = {"SELECT k, " + calls + " FROM aw ORDER BY k", "SELECT k, " + calls + " FROM aw JOIN ak ON k = kk ORDER BY k"};
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    final StringSink sink = new StringSink();
                    TestUtils.printSql(engine, context, "EXPLAIN " + sql, sink);
                    Assert.assertEquals(sink.toString(), 1, countPlanLines(sink.toString(), "Partial Group By", 4));
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            }
            assertWaitSuspends(4, 100, false, queries);
        });
    }

    @Test
    public void testAggregateParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            assertBatchMatchesLegacyUnordered("SELECT a_varchar, count() c, first(a_string) f, last(a_array) l, count_distinct(a_symbol) cd FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT a_symbol, a_string, a_binary, count() c, sum(a_long) s FROM all_types WHERE a_int > 0");
            assertBatchMatchesLegacyUnordered("SELECT count() c, max(a_varchar) m, string_agg(a_string, ',') s, last(a_decimal256) l FROM all_types");
        });
    }

    @Test
    public void testAggregatePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT s, a % 2 k, count(), sum(a) FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s, a % 2 AS k]
                          values: [count(), sum(a)]
                    """);
            assertExplain("SELECT max(a) + 1 m FROM t WHERE a > 0", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Group By     |       |       1 |
                    |* 2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [max + 1 AS m]
                      1 - values: [max(a)]
                      2 - filter: a > 0
                    """);
        });
    }

    @Test
    public void testAggregateReadsTheVolatileValuesOfTheWinningRows() throws Exception {
        // legacy draws txid_current() for the rows a group reads, the batch engine for every row, in the order of the rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x score, x::INT i, (x % 16)::INT k FROM long_sequence(6000))");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String value = "count_reads(i) + txid_current()";
            final String[] calls = {"first(" + value + ")", "arg_max(" + value + ", -score)", "arg_min(" + value + ", score)", "arg_max(" + value + ", -i::LONG)",
                    "last(" + value + ")", "arg_max(" + value + ", score)"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < calls.length; q++) {
                        final boolean readsEveryRow = q >= 4;
                        final long reads = readsEveryRow ? 6000 : 16;
                        final String sql = "SELECT sum(v) total FROM (SELECT k, " + calls[q] + " v FROM votes)";
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                // The winning rows are 1..16 or 5985..6000. Each contributes i plus its transaction id.
                                final long sum = 16 * before + (readsEveryRow ? 191760 : 272);
                                TestUtils.assertEquals(sql, "total\n" + sum + "\n", print(factory));
                                Assert.assertEquals(sql, mode == QueryEngine.BATCH ? 6000 : reads, TxIDCurrentFunctionFactory.getTxID() - before);
                                if (mode == QueryEngine.BATCH) {
                                    Assert.assertEquals(sql, 6000, probe.reads.get());
                                }
                            }
                        }
                    }
                    final String badKey = "SELECT arg_max(txid_current(), (CASE WHEN i = 3 THEN 'x' ELSE '1' END)::INT) FROM votes";
                    final long before = TxIDCurrentFunctionFactory.getTxID();
                    TestUtils.assertContains(badKey, failure(badKey), "inconvertible value: x [CHAR -> INT]");
                    if (mode == QueryEngine.LEGACY) {
                        Assert.assertEquals(badKey, 1, TxIDCurrentFunctionFactory.getTxID() - before);
                    }
                }
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateReusesFactoryAfterNewData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory keyed = select("SELECT s, count() c, sum(a) sa FROM t");
                    RecordCursorFactory keyless = select("SELECT count() c, sum(a) sa, last(s) l FROM t")
            ) {
                TestUtils.assertEquals(sortedRows("s\tc\tsa\nx\t1\t1\n"), printSorted(keyed, false));
                TestUtils.assertEquals("c\tsa\tl\n1\t1\tx\n", printSorted(keyless, false));
                execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 2, 'y'), ('2024-01-02T01:00:00.000000Z', 3, 'x')");
                TestUtils.assertEquals(sortedRows("s\tc\tsa\nx\t2\t4\ny\t1\t2\n"), printSorted(keyed, false));
                TestUtils.assertEquals("c\tsa\tl\n3\t6\tx\n", printSorted(keyless, false));
                execute("TRUNCATE TABLE t");
                TestUtils.assertEquals("s\tc\tsa\n", printSorted(keyed, false));
                TestUtils.assertEquals("c\tsa\tl\n0\tnull\t\n", printSorted(keyless, false));
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 5, 'z')");
                TestUtils.assertEquals(sortedRows("s\tc\tsa\nz\t1\t5\n"), printSorted(keyed, false));
                TestUtils.assertEquals("c\tsa\tl\n1\t5\tz\n", printSorted(keyless, false));
                execute("ALTER TABLE t ADD COLUMN b INT");
                try (RecordCursor ignored = keyed.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "expectedMetadataVersion=0, actualMetadataVersion=1");
                }
            }
        });
    }

    @Test
    public void testAggregateSeqFailuresMatchLegacy() throws Exception {
        // what legacy's functions raise as they aggregate fails the aggregation with legacy's first error, at legacy's
        // position: a value that fails, a negative value of a histogram, a result past its size limit, which the buffer
        // size of 300 rounds to 512 bytes, and a percentile that legacy's function reads as it opens; and the aggregation
        // runs again after it
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 300);
        setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 50);
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 5_000, "HOUR"));
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::DOUBLE";
            final String[][] failures = {
                    {"SELECT k, string_agg(st, ','), array_agg(" + failsAt1000 + ") FROM seq WHERE id BETWEEN 990 AND 1_010", "inconvertible value: x [CHAR -> DOUBLE]"},
                    {"SELECT percentile_cont(" + failsAt1000 + ", 0.5), twap(d, ts) FROM seq", "inconvertible value: x [CHAR -> DOUBLE]"},
                    // the limit of STRING counts the texts of all the groups, past 512 bytes in all
                    {"SELECT h, string_agg(st, ',') FROM seq WHERE id < 200", "[21] string_agg() result exceeds max size of 512 bytes"},
                    {"SELECT k, string_agg(vc, ',') a, string_agg(st, ',') b FROM seq WHERE id < 300", "[44] string_agg() result exceeds max size of 512 bytes"},
                    {"SELECT k, array_agg(d) FROM seq WHERE id < 400", "array_agg: array size exceeds configured maximum [maxArrayElementCount=50]"},
                    {"SELECT array_agg(arr) FROM seq WHERE id < 200", "array_agg: array size exceeds configured maximum [maxArrayElementCount=50]"},
                    {"SELECT sparkline(d) FROM seq WHERE id < 1_000", "[17] sparkline() result exceeds max size of 510 bytes"},
                    // one value, or 6 bytes of text, past each limit: 170 bars of 3 bytes, 512 bytes and 50 values
                    {"SELECT sparkline(id::DOUBLE) FROM seq WHERE id <= 171", "[19] sparkline() result exceeds max size of 510 bytes"},
                    {"SELECT string_agg('ab', ',') FROM seq WHERE id <= 86", "[18] string_agg() result exceeds max size of 512 bytes"},
                    {"SELECT array_agg(id::DOUBLE) FROM seq WHERE id <= 51", "array_agg: array size exceeds configured maximum [maxArrayElementCount=50]"},
                    {"SELECT approx_percentile(l, 0.5) FROM seq", "Histogram recorded value cannot be negative."}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] failure : failures) {
                    final String expected = aggregateSeqFailure(failure[0]);
                    TestUtils.assertContains(failure[0], expected, failure[1]);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(failure[0], expected, aggregateSeqFailure(failure[0]));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            // a percentile of a histogram fails as the execution opens, through a bind variable too
            bindVariableService.clear();
            bindVariableService.setDouble(0, 1.5);
            for (String sql : new String[]{"SELECT k, approx_percentile(p, 1.5) FROM seq", "SELECT approx_percentile(p, -0.1) FROM seq",
                    "SELECT k, approx_percentile(p, $1) FROM seq"}) {
                final String expected = aggregateSeqFailure(sql);
                TestUtils.assertEquals(sql, sql.startsWith("SELECT k") ? "[10] percentile must be between 0.0 and 1.0"
                        : "[7] percentile must be between 0.0 and 1.0", expected);
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, aggregateSeqFailure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            assertAggregateKernelMatchesLegacy("SELECT k, string_agg(st, ','), array_agg(d), sparkline(d) FROM seq WHERE id < 40");
            // at each limit
            assertAggregateKernelMatchesLegacy("SELECT sparkline(id::DOUBLE) a, string_agg('ab', ',') b FROM seq WHERE id <= 85");
            assertAggregateKernelMatchesLegacy("SELECT sparkline(id::DOUBLE) a, array_agg(id::DOUBLE) b FROM seq WHERE id <= 50");
            assertAggregateKernelMatchesLegacy("SELECT sparkline(id::DOUBLE) FROM seq WHERE id <= 170");
        });
    }

    @Test
    public void testAggregateSeqIsOrderedReadsLikeLegacy() throws Exception {
        // isOrdered() reads its argument while the values of its group stay ordered: an argument that fails at a row of a
        // group that is no longer ordered is never read
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 5_000, "HOUR"));
            // the groups of k lose their order within their first rows, and only row 4_000 fails
            final String fallible = "isOrdered(CASE WHEN id = 4_000 THEN 'x' WHEN id % 2 = 0 THEN '1' ELSE '2' END::LONG)";
            for (String sql : new String[]{"SELECT " + fallible + " FROM seq", "SELECT k, " + fallible + ", array_agg(d) FROM seq"}) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            // an ordered group reads the value that fails
            TestUtils.assertContains(aggregateSeqFailure("SELECT k, isOrdered(CASE WHEN id = 4_000 THEN 'x' ELSE '1' END::LONG) FROM seq"),
                    "inconvertible value: x [CHAR -> LONG]");
            for (String sql : new String[]{"SELECT isOrdered(id) a, isOrdered(5_000 - id) b, isOrdered(x4) c FROM seq", "SELECT k, isOrdered(l * 2) FROM seq"}) {
                assertAggregateKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAggregateSeqMatchLegacyInEveryMode() throws Exception {
        // every family of AG-SEQ over each type it reads, keyless and keyed at low and high cardinality, over all rows,
        // the rows of a filter, a few rows of each batch, one row and none, runs on kernels and returns legacy's rows
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 20_000, "HOUR"));
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.75);
            bindVariableService.setStr(1, "b");
            final String computed = "string_agg(st || 'x', ',') a, string_agg(lower(vc), ';') b, isOrdered(l + 1) c, isOrdered(id * 2) e, "
                    + "percentile_cont(d * 2, 0.5) f, percentile_disc(l % 100, 0.5) g, percentile_cont(d / 3, ARRAY[0.2, 0.8]) m, "
                    + "approx_percentile(p + 1, 0.5) n, array_agg(d * 2) o, array_agg(CASE WHEN k > 2 THEN arr END) q, "
                    + "array_elem_sum(CASE WHEN k > 1 THEN arr2 END) r, sparkline(d / 2) t, twap(d + 1, ts) u, string_agg(CASE WHEN k > 3 THEN st END, '|') v";
            final String constants = "string_agg('q', ',') a, string_agg($2, ',') b, isOrdered(7L) c, percentile_cont(1.5, 0.5) e, percentile_disc(4L, $1) f, "
                    + "percentile_cont(d, $1) g, approx_percentile(9L, 0.5) h, array_agg(2.5) i, array_agg(ARRAY[1.0, 2.0]) j, array_elem_max(ARRAY[[1.0], [2.0]]) m, "
                    + "sparkline(3.0) n, twap(4.0, ts) o, approx_percentile(p, $1) q";
            for (String sql : new String[]{
                    "SELECT " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id % 13 = 0",
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq",
                    "SELECT h, " + AGGREGATE_SEQ_CALLS + " FROM seq",
                    "SELECT k, h % 3 hh, " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id % 3 <> 0",
                    // about 7 rows of each batch, then one row of each batch
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id % 293 = 0",
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id % 2_048 = 0",
                    "SELECT " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id < 0",
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id < 0",
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq WHERE id = 1",
                    "SELECT " + computed + " FROM seq WHERE id % 7 = 0",
                    "SELECT k, " + computed + " FROM seq",
                    "SELECT " + constants + " FROM seq WHERE id % 11 = 0",
                    "SELECT h, " + constants + " FROM seq WHERE id % 7 = 0"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
            // a NULL constant that a SYMBOL argument reads holds no key that a dictionary resolves
            assertAggregateKernelMatchesLegacy("SELECT approx_count_distinct(NULL) a, string_agg(st, ',') b FROM seq WHERE id < 50");
            assertAggregateKernelMatchesLegacy("SELECT k, approx_count_distinct(NULL) a, count_distinct(NULL::SYMBOL) b, array_agg(d) c FROM seq WHERE id < 50");
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT k, string_agg(st, ',') s, twap(d, ts) t FROM seq) WHERE k > 2 ORDER BY k",
                    "WITH g AS (SELECT h, percentile_cont(d, 0.5) p, array_agg(d) a FROM seq) SELECT count(), sum(p), max(array_count(a)) FROM g",
                    "SELECT a.k, a.s, b.c FROM (SELECT k, sparkline(d) s FROM seq) a JOIN (SELECT k, count() c FROM seq) b ON a.k = b.k ORDER BY a.k"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT k, x4, string_agg(st, ','), isOrdered(l), percentile_disc(d, 0.5) + 0.0, approx_median(p), array_agg(d), twap(d, ts) FROM seq "
                            + "WHERE id % 5 = 0 GROUP BY ROLLUP(k, x4)",
                    "SELECT k, x4, sparkline(d), array_elem_avg(arr2) FROM seq WHERE id < 0 GROUP BY CUBE(k, x4)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateSeqParallelModesMatchLegacy() throws Exception {
        // the families whose partial states merge run in parallel and merge to legacy's serial result: the values of
        // array_agg(), sparkline() and twap() in table order whatever split of the rows each driver read, as those of
        // string_agg() and array_elem_*(); isOrdered() runs on one driver. Of the zeros that an exact percentile of a
        // DOUBLE meets legacy picks one by the order of the rows, so the percentiles read the values with their zeros
        // made one
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(aggregateSeqTable("seq", 60_000, "HOUR"), context);
            final String merged = "array_agg(d) aa, array_agg(arr) aaa, sparkline(d) sp, sparkline(d, 0, 100, 7) spw, twap(d, ts) tw, "
                    + "percentile_cont(d + 0.0, 0.5) pc, percentile_disc(l, 0.9) pdl, percentile_disc(d + 0.0, ARRAY[0.1, 0.9]) mpd, "
                    + "approx_percentile(p, 0.5) ap, approx_median(p) am";
            for (String sql : new String[]{
                    "SELECT " + merged + " FROM seq WHERE id % 50 = 0",
                    "SELECT k, " + merged + " FROM seq ORDER BY k",
                    "SELECT h, " + merged + " FROM seq ORDER BY h",
                    "SELECT x4, " + merged + " FROM seq WHERE id % 3 = 0 ORDER BY x4",
                    "SELECT k, string_agg(st, ',') s, twap(d, ts) t FROM seq ORDER BY k",
                    "SELECT k, approx_percentile(p, ARRAY[0.2, 0.99]) a FROM seq ORDER BY k"
            }) {
                assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                TestUtils.assertNotContains(sql, explainBatch(compiler, context, sql), "runs on one driver");
            }
            // sums of floating-point values, which round otherwise as partial groups merge
            final String sums = "SELECT k, array_elem_sum(arr) s, array_elem_avg(arr2) a, array_elem_max(arr2) m FROM seq ORDER BY k";
            context.setParallelGroupByEnabled(false);
            final String expected = printTypedRows(compiler, context, sums, QueryEngine.LEGACY);
            context.setParallelGroupByEnabled(true);
            assertWithinNumericRule(expected, printTypedRows(compiler, context, sums, QueryEngine.BATCH));
            TestUtils.assertNotContains(sums, explainBatch(compiler, context, sums), "runs on one driver");
            final String serial = "SELECT h, isOrdered(l) o, array_agg(d) a FROM seq ORDER BY h";
            assertAggregateOrderedMatchesSerialLegacy(compiler, context, serial);
            TestUtils.assertContains(serial, explainBatch(compiler, context, serial), "runs on one driver as it accumulates values in input order");
            // a computed argument keeps the token of its row, by which the merge orders the values
            final String computed = "SELECT k, array_agg(d * 2) a FROM seq ORDER BY k";
            assertAggregateOrderedMatchesSerialLegacy(compiler, context, computed);
            TestUtils.assertNotContains(computed, explainBatch(compiler, context, computed), "runs on one driver");
        });
    }

    @Test
    public void testAggregateSeqReadColumnTopsParquetAndNewBindValues() throws Exception {
        // columns added after data exists read as NULL where the column has no data, Parquet partitions decode the text
        // and array arguments, and a compiled query reads the bind values of each execution
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 20_000, "HOUR"));
            execute("ALTER TABLE seq ADD COLUMN late_d DOUBLE, late_st STRING, late_vc VARCHAR, late_arr DOUBLE[], late_l LONG");
            execute("INSERT INTO seq (id, k, ts, late_d, late_st, late_vc, late_arr, late_l) SELECT 20_000 + x, (x % 7)::INT, "
                    + "('1970-01-01T05:33:20'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, CASE WHEN x % 4 = 0 THEN NULL ELSE x / 4.0 END, "
                    + "rnd_str('p', 'qq', '', NULL), rnd_varchar('p', 'qq', '', NULL), CASE WHEN x % 3 = 0 THEN NULL ELSE ARRAY[x * 1.0, 2.0] END, "
                    + "CASE WHEN x % 5 = 0 THEN NULL ELSE x END FROM long_sequence(5_000)");
            final String late = "string_agg(late_st, ',') a, string_agg(late_vc, ';') b, isOrdered(late_l) c, percentile_cont(late_d, 0.3) e, "
                    + "percentile_disc(late_l, 0.7) f, approx_median(late_l) g, array_agg(late_d) h, array_agg(late_arr) i, array_elem_avg(late_arr) j, "
                    + "sparkline(late_d) m, twap(late_d, ts) n";
            final String[] queries = {
                    "SELECT " + late + " FROM seq",
                    "SELECT k, " + late + " FROM seq",
                    "SELECT k, " + AGGREGATE_SEQ_CALLS + " FROM seq"
            };
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            execute("ALTER TABLE seq CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'");
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            final String sql = "SELECT k, percentile_cont(d, $1) + 0.0 a, percentile_disc(l, $1) b, approx_percentile(p, $1) c FROM seq ORDER BY k";
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.25);
            final String first = aggregateSeqRows(sql);
            try (RecordCursorFactory factory = aggregateSeqBatchFactory(sql)) {
                assertFactory(first, factory);
                bindVariableService.setDouble(0, 0.75);
                final String second = aggregateSeqRows(sql);
                Assert.assertNotEquals(first, second);
                assertFactory(second, factory);
            }
        });
    }

    @Test
    public void testAggregateSeqResumeAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates, and the groups resume with their values
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 5_000, "HOUR"));
            final String keyless = "SELECT string_agg(CASE WHEN test_latched_counter() AND id > 0 THEN st END, ',') a, array_agg(d) b, "
                    + "percentile_cont(d, 0.5) c, sparkline(d) e, twap(d, ts) f FROM seq";
            final String keyed = "SELECT k, array_agg(CASE WHEN test_latched_counter() AND id > 0 THEN d END) a, isOrdered(l) b, "
                    + "array_elem_sum(arr) c, approx_median(p) e, string_agg(vc, ',') f FROM seq ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateSetsCellErrorsFailLikeLegacy() throws Exception {
        // an argument of a set family that fails at a row fails the aggregation with legacy's first error, and the
        // aggregation runs again after it
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN id = 500 THEN 'y' ELSE '1' END::INT";
            final String[][] failures = {
                    {"SELECT count_distinct(" + failsAt1000 + ") FROM sets", "x"},
                    {"SELECT k, mode(l), count_distinct(" + failsAt1000 + ") FROM sets", "x"},
                    {"SELECT k, min(vc), string_distinct_agg(st, ','), approx_count_distinct(" + failsAt1000 + "), count_distinct(" + failsAt500 + ") FROM sets", "y"},
                    {"SELECT " + failsAt1000 + " kk, count_distinct(vc), mode(s) FROM sets", "x"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] failure : failures) {
                    final String expected = failure(failure[0]);
                    TestUtils.assertContains(failure[0], expected, "inconvertible value: " + failure[1] + " [CHAR -> INT]");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(failure[0], expected, failure(failure[0]));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            assertAggregateKernelMatchesLegacy("SELECT k, count_distinct(i), mode(l), min(vc), string_distinct_agg(st, ',') FROM sets");
        });
    }

    @Test
    public void testAggregateSetsHeapHoldsTheDistinctValues() throws Exception {
        // the heap of the set families grows with the distinct values of the groups, not with their rows: over the same
        // values eight times the rows hold the same bytes, a set of distinct values holds at most twice the slots its
        // load factor takes, the copies it outgrew included, one of small numbers a byte or two for each, and the
        // execution frees everything when it ends
        assertMemoryLeak(() -> {
            final int distinct = 50_000;
            for (String table : new String[]{"heap_small", "heap_large"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x % 7 k, x % " + distinct + " n, x % " + distinct + " * 1_000_003 l, "
                        + "(x % 997)::VARCHAR vc, rnd_symbol('a', 'b', 'c') s "
                        + "FROM long_sequence(" + (table.equals("heap_small") ? distinct : 8 * distinct) + "))");
            }
            final long slotBytes = 8L * Numbers.ceilPow2((int) (distinct / configuration.getCountDistinctLoadFactor()));
            final long chunk = configuration.getGroupByAllocatorDefaultChunkSize();
            final long[] held = new long[2];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String shape : new String[]{
                        // count() keeps the optimizer from rewriting a lone count_distinct() into a GROUP BY of its argument
                        "SELECT count_distinct(l), count() FROM %s",
                        "SELECT count_distinct(n), count() FROM %s",
                        "SELECT k, count_distinct(vc), mode(vc), string_distinct_agg(s, ','), max(vc), approx_count_distinct(l) FROM %s"
                }) {
                    for (int t = 0; t < 2; t++) {
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "heap_small" : "heap_large"))) {
                            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                            for (int execution = 0; execution < 2; execution++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    held[t] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                                }
                                assertIdleGroupMemory(shape, before);
                            }
                        }
                    }
                    Assert.assertEquals(shape, held[0], held[1]);
                    if (shape.startsWith("SELECT count_distinct(n)")) {
                        Assert.assertTrue(held[0] + " bytes", held[0] >= distinct);
                        Assert.assertTrue(held[0] + " bytes", held[0] <= 2L * distinct + 2 * chunk);
                    } else if (shape.startsWith("SELECT count_distinct")) {
                        Assert.assertTrue(held[0] + " bytes", held[0] >= 8L * distinct);
                        Assert.assertTrue(held[0] + " bytes", held[0] <= 2 * slotBytes + 2 * chunk);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateSetsMatchLegacyInEveryMode() throws Exception {
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 20_000);
            bindVariableService.clear();
            bindVariableService.setInt(0, 42);
            bindVariableService.setStr(1, "b");
            // a CASE over a SYMBOL is a STRING, which a cast turns into a computed symbol
            final String computed = "count_distinct(i + 1) a, count_distinct((CASE WHEN k > 2 THEN s END)::SYMBOL) b, approx_count_distinct(l * 2) c, "
                    + "mode(lower(st)) f, string_distinct_agg((CASE WHEN k > 2 THEN s END)::SYMBOL, ',') g, "
                    + "string_distinct_agg(vc || 'x', ',') h2, min(upper(st)) mi, max(vc || '') ma, count_distinct(st || vc) cc, mode(d * 2) md2, "
                    + "count_distinct(s::STRING) cs, mode(i::LONG) mil, approx_count_distinct(vc::SYMBOL) av, "
                    + "string_distinct_agg(st::SYMBOL, ';') sg, count_distinct(CASE WHEN k > 2 THEN s END) cst";
            final String constants = "count_distinct(5) a, count_distinct('x') b, count_distinct(NULL::INT) n, mode(7L) c, mode('q') d, "
                    + "string_distinct_agg('z', ',') e, min('m') f, max('m'::VARCHAR) g, approx_count_distinct(3) h, count_distinct($1) bi, "
                    + "mode($2) bs, mode(true) mt";
            for (String sql : new String[]{
                    "SELECT " + AGGREGATE_SETS_CALLS + " FROM sets",
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets",
                    "SELECT h, " + AGGREGATE_SETS_CALLS + " FROM sets",
                    "SELECT s, " + AGGREGATE_SETS_CALLS + " FROM sets",
                    "SELECT k, s, " + AGGREGATE_SETS_CALLS + " FROM sets",
                    "SELECT " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id % 3 <> 0",
                    // about 7 rows of each batch, then one row of each batch
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id % 293 = 0",
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id % 2_048 = 0",
                    "SELECT " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id < 0",
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id < 0",
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets WHERE id = 1",
                    "SELECT " + computed + " FROM sets",
                    "SELECT k, " + computed + " FROM sets",
                    "SELECT " + constants + " FROM sets",
                    "SELECT h, " + constants + " FROM sets WHERE id % 7 = 0",
                    // the groups come out in the order of the map legacy picks for the width of its values
                    "SELECT h, approx_count_distinct(i) a, approx_count_distinct(l) b FROM sets",
                    "SELECT k, string_distinct_agg(s, ',') a, string_distinct_agg(st, ',') b FROM sets",
                    // the delimiter joins a VARCHAR as its low byte, as legacy's sink writes it, and leaves the text's ASCII
                    // flag as it is: over ASCII values the low byte of '§' is a UTF-8 continuation byte, which length()
                    // counts only in a text flagged ASCII
                    "SELECT k, length(string_distinct_agg(CASE WHEN id % 8 > 3 THEN vc END, '§')) a, length(string_distinct_agg(vc, ',')) b FROM sets"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            // a SYMBOL result keeps its argument's dictionary through a filter, a join and a sub-query
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT k, mode(s) m FROM sets) WHERE m = 'a' ORDER BY k",
                    "SELECT a.k, a.m, b.c FROM (SELECT k, mode(s) m FROM sets) a JOIN (SELECT s, count() c FROM sets) b ON a.m = b.s ORDER BY a.k",
                    "WITH g AS (SELECT h, mode(s) m, count_distinct(vc) c FROM sets) SELECT m, sum(c) FROM g ORDER BY m"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // the keys of a computed symbol depend on the drivers, so of the texts with the most rows mode() takes the one
            // whose first row comes first, where legacy takes the one whose key its map has first
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String symbol : new String[]{"(CASE WHEN k > 2 THEN s END)::SYMBOL", "i::SYMBOL"}) {
                    final String mode = "SELECT k, mode(" + symbol + ") m FROM sets";
                    final String reference = "SELECT k, m FROM (SELECT k, m, row_number() OVER (PARTITION BY k ORDER BY c DESC, f) n FROM "
                            + "(SELECT k, m, count(m) c, min(id) f FROM (SELECT k, id, " + symbol + " m FROM sets))) WHERE n = 1";
                    for (String sql : new String[]{
                            "SELECT * FROM (@) ORDER BY k",
                            "SELECT * FROM (@) WHERE m <> 'b' ORDER BY k",
                            "SELECT a.k, a.m, b.c FROM (@) a JOIN (SELECT " + symbol + " s, count() c FROM sets) b ON a.m = b.s ORDER BY a.k"
                    }) {
                        assertParallelMatchesLegacyOf(compiler, sqlExecutionContext, sql.replace("@", mode), sql.replace("@", reference));
                    }
                    Assert.assertEquals(mode, 0, aggregateKernelLegacyCalls(mode));
                }
            }
            for (String sql : new String[]{
                    "SELECT k, s, count_distinct(i), mode(l), min(vc), approx_count_distinct(s), string_distinct_agg(st, ',') FROM sets GROUP BY ROLLUP(k, s)",
                    "SELECT k, s, count_distinct(vc), mode(s) FROM sets WHERE id < 0 GROUP BY CUBE(k, s)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateSetsParallelModesMatchLegacy() throws Exception {
        // the families whose partial states merge exactly run in parallel and merge to legacy's serial result,
        // approx_count_distinct()'s estimate bits included, also mode(), whose ties the tokens of its rows break, and
        // the text sets of count_distinct() and string_distinct_agg()
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(aggregateSetsTable("sets", 40_000, "HOUR"), context);
            final String exact = "count_distinct(i) a, count_distinct(l) b, count_distinct(x4) c, count_distinct(s) e, count_distinct(u) f, "
                    + "count_distinct(w) g, approx_count_distinct(i) h1, approx_count_distinct(l, 18) h2, approx_count_distinct(s, 6) h3, "
                    + "approx_count_distinct(x4) h4, mode(t) mt, min(st) mi, max(vc) ma, min(vc) mi2, max(st) ma2";
            for (String sql : new String[]{
                    "SELECT " + exact + " FROM sets",
                    "SELECT k, " + exact + " FROM sets ORDER BY k",
                    "SELECT h, " + exact + " FROM sets ORDER BY h",
                    "SELECT s, " + exact + " FROM sets WHERE id % 3 = 0 ORDER BY s",
                    "SELECT k, mode(l) m FROM sets ORDER BY k",
                    "SELECT k, mode(vc) m, count_distinct(i) c FROM sets ORDER BY k",
                    "SELECT k, count_distinct(vc) c FROM sets ORDER BY k",
                    "SELECT h, string_distinct_agg(s, ',') g FROM sets ORDER BY h"
            }) {
                assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                TestUtils.assertNotContains(sql, explainBatch(compiler, context, sql), "runs on one driver");
            }
        });
    }

    @Test
    public void testAggregateSetsPrecisionErrorsMatchLegacy() throws Exception {
        // approx_count_distinct() validates its precision as legacy's factory does, at the same position
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 100);
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            for (String sql : new String[]{
                    "SELECT approx_count_distinct(i, 3) FROM sets",
                    "SELECT approx_count_distinct(l, 19) FROM sets",
                    "SELECT k, approx_count_distinct(x4, 30) FROM sets",
                    "SELECT k, approx_count_distinct(s, -1) FROM sets",
                    "SELECT approx_count_distinct(i, $1) FROM sets"
            }) {
                final String expected = failure(sql);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, failure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            TestUtils.assertEquals("[7] precision must be between 4 and 18", failure("SELECT approx_count_distinct(i, 3) FROM sets"));
            assertAggregateKernelMatchesLegacy("SELECT k, approx_count_distinct(i, 4) a, approx_count_distinct(l, 18) b FROM sets");
        });
    }

    @Test
    public void testAggregateSetsReadCastColumnArguments() throws Exception {
        // a column cast to the type it has is a column expression that no expression kernel computes: the kernels read
        // it through its function, as legacy's functions do, keyless, keyed and over the column tops of a late column
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 5_000);
            execute("ALTER TABLE sets ADD COLUMN late_d DOUBLE");
            execute("INSERT INTO sets (id, k, ts, late_d) SELECT 5_000 + x, (x % 7)::INT, ('1970-01-01T01:23:20'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, "
                    + "(x % 5) / 2.0 FROM long_sequence(1_000)");
            final String calls = "mode(d::DOUBLE) a, approx_count_distinct(l::LONG) b, count_distinct(l::LONG) c, mode(late_d::DOUBLE) e, "
                    + "count_distinct(i::INT) f, sum(l::LONG) g, avg(d::DOUBLE) h, mode(s::SYMBOL) m, string_distinct_agg(s::SYMBOL, ',') n, "
                    + "approx_count_distinct(s::SYMBOL) o, count_distinct(s::SYMBOL) p, min(st::STRING) q, max(vc::VARCHAR) r";
            assertAggregateKernelMatchesLegacy("SELECT " + calls + " FROM sets");
            assertAggregateKernelMatchesLegacy("SELECT k, " + calls + " FROM sets");
        });
    }

    @Test
    public void testAggregateSetsReadColumnTopsAndParquet() throws Exception {
        // columns added after data exists read as NULL where the column has no data, and Parquet partitions decode the
        // text arguments as slices
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 20_000);
            execute("ALTER TABLE sets ADD COLUMN late_i INT, late_s SYMBOL, late_st STRING, late_vc VARCHAR, late_u UUID, late_w LONG256");
            execute("INSERT INTO sets (id, k, ts, late_i, late_s, late_st, late_vc, late_u, late_w) SELECT 20_000 + x, (x % 7)::INT, "
                    + "('1970-01-01T05:33:20'::TIMESTAMP + x * 1_000_000)::TIMESTAMP, (x % 17)::INT, rnd_symbol('p', 'q', NULL), "
                    + "rnd_str('p', 'qq', '', NULL), rnd_varchar('p', 'qq', '', NULL), to_uuid(x % 5, 0), to_long256(x % 6, 0, 0, 0) FROM long_sequence(5_000)");
            final String late = "count_distinct(late_i) a, count_distinct(late_s) b, count_distinct(late_st) c, count_distinct(late_vc) e, "
                    + "count_distinct(late_u) f, count_distinct(late_w) g, approx_count_distinct(late_i) h, mode(late_s) m1, mode(late_vc) m2, "
                    + "string_distinct_agg(late_st, ',') sd, min(late_vc) mi, max(late_st) ma";
            final String[] queries = {
                    "SELECT " + late + " FROM sets",
                    "SELECT k, " + late + " FROM sets",
                    "SELECT k, " + AGGREGATE_SETS_CALLS + " FROM sets"
            };
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            execute("ALTER TABLE sets CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'");
            for (String sql : queries) {
                assertAggregateKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAggregateSetsResumeAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates, and the groups resume with their sets
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id
        assertMemoryLeak(() -> {
            createAggregateSetsTable("sets", 5_000);
            final String keyless = "SELECT count_distinct(CASE WHEN test_latched_counter() AND id > 0 THEN i END) a, min(vc) b, count_distinct(st) c, "
                    + "approx_count_distinct(l) e FROM sets";
            final String keyed = "SELECT k, count_distinct(CASE WHEN test_latched_counter() AND id > 0 THEN vc END) a, mode(l) b, "
                    + "string_distinct_agg(s, ',') c, max(st) e FROM sets ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateSharedAfterDomainColumnPruning() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades AS (SELECT x % 5 k, x v FROM long_sequence(100))");
            execute("CREATE TABLE rates AS (SELECT x n FROM long_sequence(10))");
            final String sql = "SELECT o.high, l.c FROM ("
                    + "SELECT k, sum(v) total, max(v) high FROM trades WHERE test_latched_counter() GROUP BY k"
                    + ") o JOIN LATERAL (SELECT count() c FROM rates WHERE n < o.total) l ON true";
            final String expected = "high\tc\n100\t10\n96\t10\n97\t10\n98\t10\n99\t10\n";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 0; i < 2; i++) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    TestUtils.assertEquals(expected, printSorted(factory, false));
                    Assert.assertEquals(100, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacyUnordered(sql);
        });
    }

    @Test
    public void testAggregateSharedByDomainReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, 2), (0, 1), (20, 1)");
            execute("INSERT INTO b VALUES (20, 1), (21, 1), (11, 3), (12, 5)");
            // both branches read the decorrelation domain of o, which re-reads o
            final String sql = """
                    SELECT o.id, l.v FROM (SELECT * FROM o WHERE test_latched_counter()) o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """;
            assertBatchMatchesLegacy(sql);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                TestLatchedCounterFunctionFactory.reset(null);
                assertFactory("""
                        id	v
                        1	10
                        1	20
                        1	20
                        1	21
                        2	12
                        3	11
                        3	11
                        """, factory);
                // the master and the domain read o once each
                Assert.assertEquals(6, TestLatchedCounterFunctionFactory.getCount());
                final String plan = explain(sql);
                Assert.assertEquals(plan, 1, occurrences(plan, "Shared Result #1"));
                Assert.assertEquals(plan, 1, occurrences(plan, "Shared Read #1"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the domain fails to open with its master's filter, and the factory then reads new rows
            final String failing = sql.replace("test_latched_counter()", "id::STRING ~ $1");
            bindVariableService.clear();
            bindVariableService.setStr(0, "(");
            final String failure;
            try (RecordCursorFactory legacy = select(failing)) {
                failure = failureOf(legacy);
            }
            TestUtils.assertContains(failure, "Unclosed group");
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(failing)) {
                TestUtils.assertEquals(failure, failureOf(factory));
                execute("INSERT INTO a VALUES (13, 2)");
                bindVariableService.setStr(0, ".");
                assertFactory("""
                        id	v
                        1	10
                        1	20
                        1	20
                        1	21
                        2	12
                        2	13
                        3	11
                        3	11
                        """, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testAggregateStatsCellErrorsFailLikeLegacy() throws Exception {
        // an argument of a call of several arguments that fails at a row fails the aggregation with the error legacy
        // raises first: the earliest row, at a row the arguments of a call in their order, the calls in theirs
        assertMemoryLeak(() -> {
            createAggregateStatsTable("st", 20_000);
            final String x1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String y1000 = "CASE WHEN id = 1_000 THEN 'y' ELSE '1' END::INT";
            final String y500 = "CASE WHEN id = 500 THEN 'y' ELSE '1' END::INT";
            final String[][] failures = {
                    {"SELECT corr(" + x1000 + ", y) FROM st", "x"},
                    {"SELECT k, covar_pop(y, " + x1000 + ") FROM st", "x"},
                    {"SELECT k, covar_samp(" + x1000 + ", " + y500 + ") FROM st", "y"},
                    {"SELECT k, weighted_avg(" + y1000 + ", " + x1000 + ") FROM st", "y"},
                    {"SELECT k, stddev(" + x1000 + "), vwap(y, " + y500 + ") FROM st", "y"},
                    {"SELECT k, vwap(y, " + y1000 + "), stddev(" + x1000 + ") FROM st", "y"},
                    {"SELECT haversine_dist_deg(lat, lon, (" + x1000 + ")::TIMESTAMP) FROM st", "x"},
                    {"SELECT k, haversine_dist_deg(" + y1000 + ", lon, (" + x1000 + ")::TIMESTAMP) FROM st", "y"},
                    {"SELECT k, s, grouping_id(k, s), corr(y, " + x1000 + ") FROM st GROUP BY ROLLUP(k, s)", "x"},
                    // the failing values of a projection under the aggregate
                    {"SELECT k, weighted_avg(a, b) FROM (SELECT k, " + y1000 + " a, " + x1000 + " b FROM st)", "y"},
                    {"SELECT k, weighted_avg(b, a) FROM (SELECT k, " + y1000 + " a, " + x1000 + " b FROM st)", "x"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] failure : failures) {
                    final String expected = failure(failure[0]);
                    TestUtils.assertContains(failure[0], expected, "inconvertible value: " + failure[1] + " [CHAR -> INT]");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(failure[0], expected, failure(failure[0]));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            // the aggregation runs again after a failure
            assertAggregateKernelSumsMatchLegacy("SELECT k, corr(y, z), haversine_dist_deg(lat, lon, pt) FROM st");
        });
    }

    @Test
    public void testAggregateStatsFamiliesMatchLegacy() throws Exception {
        // every statistical family over columns holding NaN, the infinities, -0.0, the smallest DOUBLE and values whose
        // sums lose bits, over converted columns, computed values, constants and a bind variable, keyless and keyed, over
        // all rows, the rows a filter keeps, one row and none, and in a sub-query, a CTE and a UNION
        assertMemoryLeak(() -> {
            createAggregateStatsTable("st", 20_000);
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.25);
            final String calls = aggregateStatsCalls();
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM st",
                    "SELECT k, " + calls + " FROM st",
                    "SELECT s, " + calls + " FROM st",
                    "SELECT h, " + calls + " FROM st",
                    "SELECT k % 3 kk, s, " + calls + " FROM st",
                    "SELECT " + calls + " FROM st WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM st WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM st WHERE id < 0",
                    "SELECT " + calls + " FROM st WHERE id < 0",
                    "SELECT " + calls + " FROM st WHERE id = 1",
                    "SELECT k, " + calls + " FROM st WHERE id <= 9",
                    "SELECT * FROM (SELECT k, corr(y, z) c, haversine_dist_deg(lat, lon, pt) d FROM st) WHERE c > 0",
                    "WITH q AS (SELECT s, stddev(y) sd, weighted_avg(y, w) wa FROM st) SELECT * FROM q ORDER BY sd DESC LIMIT 2",
                    "SELECT k, covar_pop(y, z) v FROM st WHERE k < 3 UNION ALL SELECT k, regr_intercept(y, z) FROM st WHERE k > 4"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
            // Parquet partitions, and a column added after data exists, NULL in the rows before it
            execute("ALTER TABLE st CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'");
            assertParquetPartitions("st", 3);
            execute("ALTER TABLE st ADD COLUMN v DOUBLE");
            execute("INSERT INTO st SELECT id + 20_000, k, h, s, y, z, w, lat, lon, pt, i, f, l, dateadd('s', 20_000, ts), y * 0.5 FROM st WHERE id <= 3_000");
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM st",
                    "SELECT k, " + calls + " FROM st",
                    "SELECT corr(y, v) c, stddev(v) sd, weighted_avg(v, w) wa, haversine_dist_deg(lat, v, pt) d FROM st",
                    "SELECT k, corr(y, v) c, kurtosis(v) ku, vwap(v, w) vw, regr_slope(v, z) rs FROM st"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
        });
    }

    @Test
    public void testAggregateStatsGroupingSetsMatchLegacy() throws Exception {
        // GROUPING() and GROUPING_ID() take the bitmask of each grouping set, also the set that rolls up every key, which
        // has its group without input rows, and over 31 keys, which sets every bit of an INT but the sign
        assertMemoryLeak(() -> {
            createAggregateStatsTable("st", 20_000);
            final StringBuilder keys = new StringBuilder();
            final StringBuilder columns = new StringBuilder();
            for (int i = 1; i <= 31; i++) {
                keys.append(i > 1 ? ", " : "").append('c').append(i);
                columns.append(", ((x / ").append(1 << (i % 4)).append(") % 2)::INT c").append(i);
            }
            execute("CREATE TABLE wide AS (SELECT x id, rnd_double() y" + columns + " FROM long_sequence(200))");
            for (String sql : new String[]{
                    "SELECT k, s, grouping(k) gk, grouping(s) gs, grouping_id(k, s) g, grouping_id(s, k) g2, stddev(y) sd, corr(y, z) c, count() n "
                            + "FROM st GROUP BY ROLLUP(k, s)",
                    "SELECT k, s, grouping_id(k, s) g, weighted_avg(y, w) wa, haversine_dist_deg(lat, lon, pt) d FROM st GROUP BY CUBE(k, s)",
                    "SELECT k, s, h, grouping_id(h, k, s) g, grouping(h) gh, kurtosis(y) ku FROM st WHERE id < 2_000 GROUP BY GROUPING SETS ((k, s), (h), ())",
                    "SELECT k, s, grouping_id(k, s) g, var_samp(y) v, count() n FROM st WHERE id < 0 GROUP BY ROLLUP(k, s)",
                    "SELECT " + keys + ", grouping_id(" + keys + ") g, count() n FROM wide GROUP BY ROLLUP(" + keys + ")",
                    "SELECT " + keys + ", grouping_id(" + keys + ") g, count() n FROM wide WHERE id < 0 GROUP BY ROLLUP(" + keys + ")"
            }) {
                final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
                sqlExecutionContext.setParallelGroupByEnabled(false);
                try {
                    assertBatchSumsMatchLegacy(sql, AbstractBatchEngineTest::sortedRows);
                } finally {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                }
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            // the grand total of 31 rolled-up keys, an independent value: bits 0 to 30 set
            assertBatch("SELECT grouping_id(" + keys + ") g FROM wide WHERE id < 0 GROUP BY ROLLUP(" + keys + ")", "g\n2147483647\n", null);
        });
    }

    @Test
    public void testAggregateStatsParallelModesMatchLegacy() throws Exception {
        // the statistical families keep partial groups, also those of grouping sets, and round as these merge;
        // haversine_dist_deg(), whose states merge in the order of the rows alone, runs on one driver; the rows equal
        // legacy's serial rows but for the rounding of sums, whatever the drivers
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE st AS (" + aggregateStatsTableQuery(40_000) + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)) {
                serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                serial.setParallelGroupByEnabled(false);
                context.getBindVariableService().clear();
                context.getBindVariableService().setDouble(0, 0.25);
                final String ordered = "Partial Group By";
                final String orderedSum = ", sum((id % 10)::DECIMAL(4, 0)) os";
                // {query, the note of its aggregate}
                final ObjList<String[]> queries = new ObjList<>();
                queries.add(new String[]{"SELECT " + aggregateStatsCalls() + " FROM st", null});
                // the products of y with the largest values of z would leave the range of DOUBLE in some orders of the rows
                queries.add(new String[]{"SELECT h, stddev(y) sd, corr(y, z * 1e-10) c, vwap(y, w) vw" + orderedSum + " FROM st WHERE id % 3 = 0 ORDER BY h", ordered});
                queries.add(new String[]{"SELECT s, haversine_dist_deg(lat, lon, pt) d, count() n FROM st ORDER BY s",
                        "runs on one driver as it accumulates values in input order"});
                queries.add(new String[]{"SELECT k, s, grouping_id(k, s) g, corr(y, z) c FROM st GROUP BY ROLLUP(k, s) ORDER BY k, s, g", ordered});
                // each family alone, whose rule alone decides the plan
                for (String call : new String[]{"stddev(y)", "stddev_pop(y)", "stddev_samp(y)", "variance(y)", "var_pop(y)", "var_samp(y)",
                        "skewness(y)", "skewness_pop(y)", "skewness_samp(y)", "kurtosis(y)", "kurtosis_pop(y)", "kurtosis_samp(y)", "covar_pop(y, z)",
                        "covar_samp(y, z)", "corr(y, z)", "regr_slope(y, z)", "regr_intercept(y, z)", "regr_r2(y, z)", "weighted_avg(y, w)",
                        "weighted_stddev(y, w)", "weighted_stddev_rel(y, w)", "weighted_stddev_freq(y, w)", "vwap(y, w)"}) {
                    queries.add(new String[]{"SELECT k, " + call + " v" + orderedSum + " FROM st ORDER BY k", ordered});
                }
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String[] query = queries.getQuick(i);
                    assertWithinNumericRule(printTypedRows(compiler, serial, query[0], QueryEngine.LEGACY), printTypedRows(compiler, context, query[0], QueryEngine.BATCH));
                    if (query[1] != null) {
                        TestUtils.assertContains(query[0], explainBatch(compiler, context, query[0]), query[1]);
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateStatsResumeAfterWaits() throws Exception {
        // an argument after the first of a call, which waits, pauses the batch before any group updates, and the batch
        // resumes with the groups it looked up and the arguments it computed
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id
        assertMemoryLeak(() -> {
            createAggregateStatsTable("st", 5_000);
            final String keyless = "SELECT corr(y, CASE WHEN test_latched_counter() AND id > 0 THEN z END) c, haversine_dist_deg(lat, lon, "
                    + "CASE WHEN test_latched_counter() AND id > 0 THEN pt END) d, stddev(y) sd FROM st";
            final String keyed = "SELECT k, covar_pop(y, CASE WHEN test_latched_counter() AND id > 0 THEN z END) c, vwap(y, w) vw FROM st ORDER BY k";
            final String grouping = "SELECT k, s, grouping_id(k, s) g, weighted_avg(y, CASE WHEN test_latched_counter() AND id > 0 THEN w END) wa FROM st "
                    + "GROUP BY ROLLUP(k, s) ORDER BY k, s, g";
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String sql : new String[]{keyless, keyed, grouping}) {
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    assertPendingMatchesLegacy(sql, 7, AbstractBatchEngineTest::assertWithinNumericRule);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateStoreResumesAtTheInterruptedAggregate() throws Exception {
        // the wait interrupts the update of a row that adds to its group, v = 59 of k = 2, v = 60 of its bucket or u.v = 7
        // of the window of w.v = 4, in an aggregate after count() and sum(), which updated the group already: the update
        // resumes at the interrupted aggregate, so they count the row once, by key, in the single group, in grouping
        // sets, in SAMPLE BY buckets and in WINDOW JOIN windows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE w AS (
                        SELECT x::TIMESTAMP ts, x v, x % 3 k, ('y' || (x % 4))::SYMBOL sy FROM long_sequence(60)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
            final String last = "last(" + waitingValue("v::VARCHAR", 59) + ")";
            final String lastOfBucket = "last(" + waitingValue("v::VARCHAR", 60) + ")";
            final String lastOfWindow = "last(CASE WHEN test_latched_counter() AND (w.v <> 4 OR u.v <> 7 OR wait_wal_table('waiting'))"
                    + " THEN u.v::VARCHAR END)";
            assertWaitSuspends(1,
                    "SELECT k, count(), sum(v), " + last + " FROM w GROUP BY k ORDER BY k",
                    "SELECT count(), sum(v), " + last + " FROM w",
                    "SELECT ts, k, count(), sum(v), " + lastOfBucket + " FROM w SAMPLE BY 4U ALIGN TO FIRST OBSERVATION",
                    "SELECT w.v, count(), sum(u.v), " + lastOfWindow
                            + " FROM w WINDOW JOIN u ON (k) RANGE BETWEEN 3 microsecond PRECEDING AND 3 microsecond FOLLOWING"
            );
            // the grouping sets share the arguments of a row, which legacy computes for each set
            assertWaitSuspends(1, -1, false, "SELECT k, sy, count(), sum(v), " + last + " FROM w GROUP BY ROLLUP(k, sy) ORDER BY k, sy");
        });
    }

    @Test
    public void testAggregateSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, u SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'x', 'p'),
                    ('2024-01-01T01:00:00.000000Z', 'x', 'q'),
                    ('2024-01-02T00:00:00.000000Z', 'y', 'r')
                    """);
            assertBatchUnordered("SELECT * FROM (SELECT s, first(u) f, last(u) l FROM t) WHERE s <> 'y' AND f = 'p'", "s\tf\tl\nx\tp\tq\n");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            sink.put("key=value/value\n");
            try (
                    RecordCursorFactory factory = select("SELECT s, last(u) l FROM t");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                final SymbolTable keys = cursor.newSymbolTable(0);
                final SymbolTable values = cursor.newSymbolTable(1);
                try {
                    while (cursor.hasNext()) {
                        sink.put(keys.valueOf(record.getInt(0))).put('=').put(values.valueOf(record.getInt(1)))
                                .put('/').put(cursor.getSymbolTable(1).valueOf(record.getInt(1))).put('\n');
                    }
                } finally {
                    Misc.freeIfCloseable(keys);
                    Misc.freeIfCloseable(values);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals("key=value/value\nx=q/q\ny=r/r\n", sortedRows(sink));
            execute("INSERT INTO t VALUES ('2024-01-02T01:00:00.000000Z', NULL, 'r'), ('2024-01-02T02:00:00.000000Z', 'z', NULL)");
            assertBatch("SELECT coalesce(s, u, 'none') c FROM t", "c\nx\nx\ny\nr\nz\n", null);
            assertBatch("SELECT * FROM (SELECT s, first(u) f, last(u) l FROM t) WHERE f::string < l::string ORDER BY s", "s\tf\tl\nx\tp\tq\n", null);
        });
    }

    @Test
    public void testAggregateTextFamiliesMatchLegacy() throws Exception {
        // first(), last() and their _not_null forms over STRING, VARCHAR and arrays of each dimension, and arg_max() and
        // arg_min() of a VARCHAR at an INT, a LONG, a TIMESTAMP and a DOUBLE key, over columns, converted, computed and
        // constant values and a bind variable, keyed, keyless, filtered, over one row and over none, and under grouping
        // sets, run on kernels and return legacy's rows
        assertMemoryLeak(() -> {
            createAggregateTextTable("at", 20_000);
            bindVariableService.clear();
            bindVariableService.setStr(0, "bound 𝄞");
            final String calls = AGGREGATE_TEXT_CALLS + ", arg_max(st, i) amst, first(s::VARCHAR) fsv, last(vc || 'é') lcat, "
                    + "first(CASE WHEN k > 3 THEN st END) fcs, last(CASE WHEN k > 3 THEN vc END) lcv, first_not_null(CASE WHEN k > 3 THEN a2 END) fnca, "
                    + "last_not_null(CASE WHEN id % 5 = 0 THEN a1 END) lnca, arg_min(CASE WHEN k > 3 THEN vc END, d) anc, first('constant') fk, "
                    + "arg_max('é', i) amk, last($1) lb, first_not_null($1) fnb";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM at",
                    "SELECT k, " + calls + " FROM at",
                    "SELECT s, " + calls + " FROM at",
                    "SELECT h, " + calls + " FROM at",
                    "SELECT k % 3 kk, s, " + calls + " FROM at",
                    "SELECT vc, count() c, first(st) fst, last(a2) la2, arg_max(vc, l) aml FROM at",
                    "SELECT " + calls + " FROM at WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM at WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM at WHERE id < 0",
                    "SELECT " + calls + " FROM at WHERE id < 0",
                    "SELECT " + calls + " FROM at WHERE id = 1"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT k, s, " + AGGREGATE_TEXT_CALLS + " FROM at GROUP BY ROLLUP(k, s)",
                    "SELECT k, s, first(vc), last(a1), arg_max(vc, d) FROM at GROUP BY CUBE(k, s)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateTextHeapHoldsOneCopyPerGroup() throws Exception {
        // a group's copy of its value lives in the heap of its aggregation, which charges the query's tracker, and the
        // group's next value reuses it: over the same values, eight times the rows hold the same bytes, but for the
        // buffers of a batch, whose size depends on where the values lie that the groups take; the execution
        // frees everything when it ends, and copies past the query's memory limit fail the aggregation with the tracker's
        // error, which a batch of the input alone stays under
        assertMemoryLeak(() -> {
            // every group of k and of h meets every length of the values, which grow and shrink
            for (String table : new String[]{"heap_small", "heap_large"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x % 7 k, x % 200 h, rpad('v', (x % 37)::INT, 'é') vc, (x % 37)::INT i, "
                        + "CASE WHEN x % 5 = 0 THEN NULL ELSE ARRAY[x * 1.0, (x % 37) * 1.0] END a FROM long_sequence("
                        + (table.equals("heap_small") ? 37_000 : 8 * 37_000) + "))");
            }
            final long[] held = new long[2];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String shape : new String[]{
                        "SELECT k, last(vc), last(vc::STRING), last(a), last_not_null(a), arg_max(vc, i) FROM %s",
                        "SELECT h, last(vc), first_not_null(a), last(CASE WHEN i %% 3 = 0 THEN NULL ELSE ARRAY[[i * 1.0]] END) FROM %s"
                }) {
                    for (int t = 0; t < 2; t++) {
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "heap_small" : "heap_large"))) {
                            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                            for (int execution = 0; execution < 2; execution++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    held[t] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                                }
                                assertIdleGroupMemory(shape, before);
                            }
                        }
                    }
                    Assert.assertTrue(shape + ": " + held[0] + ", " + held[1], Math.abs(held[0] - held[1]) <= 8 * 1024);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // 20_000 groups keep copies of 1_000 bytes, 20 MB in buffers of 1 KiB, past a limit of 16 MiB that batches of
            // 2_048 values, 2 MB each, stay under
            execute("CREATE TABLE heap_wide AS (SELECT x % 20_000 h, rpad(x::VARCHAR, 1_000, 'x') vc FROM long_sequence(40_000))");
            final String sql = "SELECT h, last(vc) FROM heap_wide";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024 * 1024);
            try {
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
                // a fifth of the groups fit
                assertAggregateKernelMatchesLegacy("SELECT h, last(vc) FROM heap_wide WHERE h < 4_000");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            assertAggregateKernelMatchesLegacy("SELECT k, last(vc), last(a) FROM heap_small");
        });
    }

    @Test
    public void testAggregateTextMergesByTokenInParallel() throws Exception {
        // the partial states of the ordered families of variable-size values keep their rows' scan row ids and merge,
        // in any order, to the serial result; a merge takes the other state's copy of its value
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(AGGREGATE_TEXT_TABLE.formatted("at", 40_000, AGGREGATE_ORDERED_PARTITIONING), context);
            for (String sql : new String[]{
                    "SELECT " + AGGREGATE_TEXT_CALLS + " FROM at",
                    "SELECT k, " + AGGREGATE_TEXT_CALLS + " FROM at ORDER BY k",
                    "SELECT h, " + AGGREGATE_TEXT_CALLS + " FROM at ORDER BY h",
                    "SELECT s, " + AGGREGATE_TEXT_CALLS + " FROM at WHERE id % 3 = 0 ORDER BY s"
            }) {
                assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                TestUtils.assertNotContains(sql, explainBatch(compiler, context, sql), "runs on one driver");
            }
        });
    }

    @Test
    public void testAggregateTextOfRandomValuesMatchesLegacy() throws Exception {
        // text and array arguments, order keys and keys that draw a random value for each row, and an argument that a key
        // of its own value reads once
        assertMemoryLeak(() -> {
            for (String random : new String[]{"rnd_str(1, 9, 2)", "rnd_varchar(1, 40, 3)", "rnd_str('ü', '𝄞', NULL)"}) {
                assertAggregatesOfRandomValuesMatchLegacy(random, "",
                        "SELECT x % 3 k, first($r) v, count() c FROM $rows",
                        "SELECT x % 3 k, last($r) v FROM $rows",
                        "SELECT x % 3 k, first_not_null($r) v FROM $rows",
                        "SELECT x % 3 k, last_not_null($r) v FROM $rows",
                        "SELECT x % 3 k, arg_max($r, x % 13) v FROM $rows",
                        "SELECT x % 3 k, arg_min($r, x % 13) v FROM $rows",
                        "SELECT last($r) v, count() c FROM $rows",
                        "SELECT k, first(r) f, last(r) l, last_not_null(r) n, arg_max(r, w) a FROM (SELECT x % 3 k, x w, $r r FROM $rows)"
                );
            }
            // rnd_double_array() of fixed shapes: one of a count of dimensions alone draws fewer at random
            for (String random : new String[]{"rnd_double_array(2, 1, 0, 2, 3)", "rnd_double_array(1, 2)"}) {
                assertAggregatesOfRandomValuesMatchLegacy(random, "",
                        "SELECT x % 3 k, first($r) v, count() c FROM $rows",
                        "SELECT x % 3 k, last_not_null($r) v FROM $rows",
                        "SELECT last($r) v, count() c FROM $rows",
                        "SELECT k, first(r) f, last(r) l, first_not_null(r) n FROM (SELECT x % 3 k, $r r FROM $rows)"
                );
            }
            assertAggregatesOfRandomValuesMatchLegacy("rnd_int(0, 3, 0)", "", "SELECT $r k, first(x::VARCHAR) f, last(x::STRING) l FROM $rows");
            assertAggregatesOfRandomValuesMatchLegacy("rnd_double()", "", "SELECT x % 3 k, arg_min(x::VARCHAR, $r) f, arg_max(x::STRING, x) l FROM $rows");
            createAggregateTextTable("at", 5_000);
            // the store reads the keys of a batch's rows again when its map grows, but computes them once
            assertAggregateKernelMatchesLegacy("SELECT timestamp_sequence(0, 1) t, first(vc) f, last(a2) l, arg_min(vc, d) am FROM at");
        });
    }

    @Test
    public void testAggregateTextReadsValuesAtLegacyRowsOnly() throws Exception {
        // a text value that fails at a row whose update does not read it fails nothing, as legacy's function never reads
        // it there: first() reads the first row of a group, arg_max() and arg_min() the rows whose key wins, last() and
        // the _not_null forms every row; a value that fails where an update reads it fails the aggregation with legacy's
        // error
        assertMemoryLeak(() -> {
            createAggregateTextTable("at", 20_000);
            final String often = AGGREGATE_TEXT_FAILS_OFTEN;
            final String[][] outcomes = {
                    {"SELECT k, first(" + often + "), count() FROM at", null},
                    {"SELECT first(" + often + ") FROM at", null},
                    {"SELECT k, first(" + often + ") FROM at WHERE id > 7", "x"},
                    {"SELECT k, arg_max(" + often + ", -id) FROM at", null},
                    {"SELECT k, arg_min(" + often + ", id::DOUBLE) FROM at", null},
                    {"SELECT k, arg_max(" + often + ", id) FROM at", "x"},
                    {"SELECT k, last(" + often + ") FROM at", "x"},
                    {"SELECT k, first_not_null(" + often + ") FROM at", "x"},
                    // the first rows of the groups of (k, s) are rows past the first ones of k, which the demand pass of
                    // each set lists, as for a fixed-width value
                    {"SELECT k, s, first(" + often + ") FROM at GROUP BY ROLLUP(k, s)", "x"},
                    {"SELECT k, s, first(" + AGGREGATE_ORDERED_FAILS_OFTEN + ") FROM at GROUP BY ROLLUP(k, s)", "x"}
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                for (String[] outcome : outcomes) {
                    final String sql = outcome[0];
                    final String legacy = aggregateOrderedOutcome(sql);
                    if (outcome[1] == null) {
                        Assert.assertTrue(sql + ": " + legacy, legacy.startsWith("rows "));
                    } else {
                        Assert.assertEquals(sql, "inconvertible value: " + outcome[1] + " [CHAR -> INT]", legacy);
                    }
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.assertEquals(sql, inGroupOrder(sql, legacy), inGroupOrder(sql, aggregateOrderedOutcome(sql)));
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
            // the aggregation runs again after a failure
            assertAggregateKernelMatchesLegacy("SELECT k, first(vc), last(a1), arg_max(vc, d) FROM at");
        });
    }

    @Test
    public void testAggregateTextRejectsArraysOfOtherDimensions() throws Exception {
        // rnd_double_array(3, ...) draws values of one to three dimensions under its type of three: legacy's first() and
        // last() write three lengths into a buffer sized for fewer, and a batch buffer of the type would read the value
        // as one of three dimensions; a batch value of other dimensions than its column's fails the query with an error
        // that names both, keyed and keyless, for each family and in row mode, and nothing leaks; a sort whose payload
        // stays with its batch passes the value on with its own dimensions, as legacy does;
        // the row that fails is the first of the seeded sequence, a value of two dimensions, as legacy's projection shows
        assertMemoryLeak(() -> {
            final String rows = "long_sequence(5_000, 42, 7)";
            final String firstValue = aggregateOrderedOutcome("SELECT rnd_double_array(3, 1) a FROM long_sequence(1, 42, 7)");
            Assert.assertTrue(firstValue, firstValue.contains("[[null") && !firstValue.contains("[[["));
            final String mismatch = "array dimensionality mismatch [expected=DOUBLE[][][], actual=DOUBLE[][]]";
            for (String sql : new String[]{
                    "SELECT last(rnd_double_array(3, 1)) FROM " + rows,
                    "SELECT first(rnd_double_array(3, 1)) FROM " + rows,
                    "SELECT x % 3 k, last(rnd_double_array(3, 1)) FROM " + rows,
                    "SELECT x % 3 k, first(rnd_double_array(3, 1)), count() FROM " + rows,
                    "SELECT x % 3 k, first_not_null(rnd_double_array(3)), last_not_null(rnd_double_array(3, 2)) FROM " + rows
            }) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    Assert.assertEquals(sql, mismatch, aggregateOrderedOutcome(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            assertBatchMatchesLegacy("SELECT x, rnd_double_array(3) a FROM long_sequence(4, 42, 7) ORDER BY x DESC");
            // the engine answers on: values of fixed shapes, of one call each, as a batch draws the values of a call for all of
            // its rows at once
            assertAggregateKernelMatchesLegacy("SELECT x % 3 k, first(rnd_double_array(3, 1, 0, 1, 2, 2)) FROM " + rows);
            assertAggregateKernelMatchesLegacy("SELECT x % 3 k, last(rnd_double_array(2, 0, 0, 2, 3)) FROM " + rows);
        });
    }

    @Test
    public void testAggregateTextResumesAfterWaits() throws Exception {
        // a text or an array argument that waits pauses the batch before any group updates and resumes with the tokens,
        // the groups and the values it computed
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id
        assertMemoryLeak(() -> {
            createAggregateTextTable("at", 5_000);
            final String text = "CASE WHEN test_latched_counter() AND id > 0 THEN vc END";
            final String array = "CASE WHEN test_latched_counter() AND id > 0 THEN a2 END";
            final String keyless = "SELECT first(" + text + ") f, last(" + array + ") l, arg_max(" + text + ", d) a, last_not_null(" + text + ") ln FROM at";
            final String keyed = "SELECT k, first(" + array + ") f, last_not_null(" + array + ") l, arg_min(" + text + ", i) a FROM at ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateTextResumesAfterWalWaits() throws Exception {
        // a text or an array argument that waits for WAL progress is computed row by row ahead of the groups: a wait
        // suspends at the call that waits and resumes there, and no function runs again for a row it ran for before
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k, CASE WHEN x % 4 = 0 THEN NULL ELSE rpad('t', (x % 30)::INT, '𝄞') END vc, "
                    + "CASE WHEN x % 5 = 0 THEN NULL ELSE ARRAY[[x * 1.0], [-1.0]] END a FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String text = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN vc END";
            final String array = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN a END";
            final String[] queries = {
                    "SELECT k, first(" + text + ") f, last(" + text + ") l, first_not_null(" + array + ") fa, arg_max(" + text + ", v) am FROM w ORDER BY k",
                    "SELECT count() c, last(" + array + ") l, last_not_null(" + text + ") ln, arg_min(vc, CASE WHEN test_latched_counter() AND "
                            + "(v <> 6 OR wait_wal_table('waiting')) THEN v END) an FROM w"
            };
            assertWaitSuspends(1, -1, false, queries);
            for (String sql : queries) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateTimestampParameterReadsOnlyWinningScoresOnEachOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bind_times AS (SELECT x id, to_uuid(0L,x) score, (x*1000000L)::TIMESTAMP ts"
                    + " FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE bind_times_empty AS (SELECT * FROM bind_times WHERE id<0) TIMESTAMP(ts)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (boolean varchar : new boolean[]{false, true}) {
                        for (boolean empty : new boolean[]{false, true}) {
                            final String table = empty ? "bind_times_empty" : "bind_times";
                            for (boolean hasScores : new boolean[]{false, true}) {
                                final String argMax = "arg_max($1," + (hasScores ? "t.score" : "CASE WHEN t.id<0 THEN t.score END") + ")";
                                final boolean demanded = !empty && hasScores;
                                assertTimestampParameterOpens("SELECT " + argMax + " FROM " + table + " t", varchar, demanded, 1);
                                assertTimestampParameterOpens("SELECT t.id%2 k, " + argMax + " FROM " + table + " t ORDER BY k",
                                        varchar, demanded, empty ? 0 : 2);
                                assertTimestampParameterOpens("SELECT t.ts, " + argMax + " FROM " + table + " t SAMPLE BY 2s ALIGN TO FIRST OBSERVATION",
                                        varchar, demanded, empty ? 0 : 2);
                                assertTimestampParameterOpens("SELECT m.ts, " + argMax + " FROM bind_times m WINDOW JOIN " + table
                                                + " t RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                                        varchar, demanded, 3);
                            }
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateWeightedDeviationsOfHugeValuesAreExact() throws Exception {
        // the values are their own weights: over x = c, 2c, ... nc the sums of the powers of x are integers
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tango AS (SELECT 100_000_000 * x x FROM long_sequence(1_000_000))");
            final BigInteger n = BigInteger.valueOf(1_000_000);
            final BigInteger c = BigInteger.valueOf(100_000_000);
            final BigInteger next = n.add(BigInteger.ONE);
            final BigInteger ones = n.multiply(next).shiftRight(1);
            final BigInteger squares = n.multiply(next).multiply(n.shiftLeft(1).add(BigInteger.ONE)).divide(BigInteger.valueOf(6));
            final BigDecimal weights = new BigDecimal(ones.multiply(c));
            final BigDecimal squaredWeights = new BigDecimal(squares.multiply(c.pow(2)));
            final BigDecimal cubes = new BigDecimal(ones.pow(2).multiply(c.pow(3)));
            final MathContext precision = new MathContext(60);
            final BigDecimal spread = cubes.subtract(squaredWeights.pow(2).divide(weights, precision));
            final BigDecimal frequency = spread.divide(weights.subtract(BigDecimal.ONE), precision).sqrt(precision);
            final BigDecimal reliability = spread.divide(weights.subtract(squaredWeights.divide(weights, precision)), precision).sqrt(precision);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT weighted_stddev_freq(x, x), weighted_stddev_rel(x, x), weighted_stddev(x, x) FROM tango");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                final Record record = cursor.getRecord();
                Assert.assertEquals(frequency.doubleValue(), record.getDouble(0), 4 * Math.ulp(frequency.doubleValue()));
                Assert.assertEquals(reliability.doubleValue(), record.getDouble(1), 4 * Math.ulp(reliability.doubleValue()));
                Assert.assertEquals(record.getDouble(1), record.getDouble(2), 0);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testAggregateWideCellErrorsFailLikeLegacy() throws Exception {
        // a computed DECIMAL argument, whose values the batch holds at the argument's own precision and scale, fails at
        // a row as legacy fails there: a text that is no number, and a DOUBLE past the precision; of two calls that fail at
        // different rows either error is reported
        assertMemoryLeak(() -> {
            createAggregateWideTable("aw", 5_000);
            for (String type : new String[]{"DECIMAL(2, 0)", "DECIMAL(4, 1)", "DECIMAL(9, 2)", "DECIMAL(18, 3)", "DECIMAL(38, 4)", "DECIMAL(76, 5)"}) {
                final String text = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::" + type;
                final String large = "CASE WHEN id = 2_000 THEN 1e80 ELSE 1.5 END::" + type;
                for (String sql : new String[]{
                        "SELECT count(" + text + ") FROM aw",
                        "SELECT k, sum(" + text + ") FROM aw",
                        "SELECT k, avg(" + large + ") FROM aw",
                        "SELECT k, min(" + large + "), max(" + text + ") FROM aw",
                        "SELECT avg(" + text + ", 2) FROM aw"
                }) {
                    final String failure = sql.contains("'x'") ? "inconvertible value: `x`" : "inconvertible value: 1.0E80";
                    assertAggregateWideOutcome(sql, failure, sql.contains("1e80") ? "[14] inconvertible value: 1.0E80" : null);
                }
            }
        });
    }

    @Test
    public void testAggregateWideColumnTopsAndParquetMatchLegacy() throws Exception {
        // a column added after data exists reads as NULL before its top, and a Parquet partition decodes VARCHAR as
        // slices: the kernels count and sum both as legacy does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE aw_tops (id LONG, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO aw_tops SELECT x, (x % 5)::INT, timestamp_sequence('2024-01-01', 60_000_000) FROM long_sequence(3_000)");
            execute("ALTER TABLE aw_tops ADD COLUMN d64 DECIMAL(18, 4)");
            execute("ALTER TABLE aw_tops ADD COLUMN d128 DECIMAL(38, 5)");
            execute("ALTER TABLE aw_tops ADD COLUMN d256 DECIMAL(76, 6)");
            execute("ALTER TABLE aw_tops ADD COLUMN l256 LONG256");
            execute("ALTER TABLE aw_tops ADD COLUMN u UUID");
            execute("ALTER TABLE aw_tops ADD COLUMN sym SYMBOL");
            execute("ALTER TABLE aw_tops ADD COLUMN s STRING");
            execute("ALTER TABLE aw_tops ADD COLUMN v VARCHAR");
            execute("""
                    INSERT INTO aw_tops SELECT x + 3_000, (x % 5)::INT, timestamp_sequence('2024-01-03T02', 60_000_000),
                    rnd_decimal(18, 4, 3), rnd_decimal(38, 5, 3), rnd_decimal(60, 6, 3), rnd_long256(3), rnd_uuid4(3), rnd_symbol(4, 1, 3, 3),
                    rnd_str(1, 6, 3), rnd_varchar(1, 40, 3) FROM long_sequence(3_000)""");
            final String calls = "count(d64) c64, count(d128) c128, count(d256) c256, count(l256) cl, count(u) cu, count(sym) cs, count(s) cst, "
                    + "count(v) cv, sum(d64) s64, sum(d128) s128, sum(d256) s256, sum(l256) sl, avg(d64) a64, avg(d256) a256, min(d128) mi, max(d256) ma";
            for (String sql : new String[]{"SELECT " + calls + " FROM aw_tops", "SELECT k, " + calls + " FROM aw_tops", "SELECT k, " + calls + " FROM aw_tops WHERE id % 4 = 1"}) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            execute("ALTER TABLE aw_tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            for (String sql : new String[]{"SELECT " + calls + " FROM aw_tops", "SELECT k, " + calls + " FROM aw_tops", "SELECT k, " + calls + " FROM aw_tops WHERE id % 4 = 1"}) {
                assertAggregateKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAggregateWideComputedDecimalsMatchBigDecimal() throws Exception {
        // the aggregates of a product, whose type has 76 digits, read it in the bits that the digits of its operands
        // need: at the last digit of 64 bits and the first of 128, at the last of 128 and the first of 256
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            for (int[] types : new int[][]{{2, 1, 2, 1}, {9, 2, 9, 2}, {9, 2, 10, 2}, {18, 2, 18, 0}, {19, 4, 19, 4}, {20, 4, 19, 4}, {18, 18, 9, 9}}) {
                final int scaleA = types[1];
                final int scaleB = types[3];
                execute("CREATE TABLE aw_computed (k INT, a DECIMAL(" + types[0] + ", " + scaleA + "), b DECIMAL(" + types[2] + ", " + scaleB + "))");
                final StringBuilder insert = new StringBuilder("INSERT INTO aw_computed VALUES ");
                final StringBuilder expected = new StringBuilder("k\tc\ts\ta\tr\tlo\thi\tnet\tpart\n");
                final int scale = scaleA + scaleB;
                for (int k = 0; k < 4; k++) {
                    final ObjList<BigDecimal> products = new ObjList<>();
                    BigDecimal net = null;
                    BigDecimal part = null;
                    for (int i = 0; i < 40; i++) {
                        // group 0 holds the largest values, group 1 values of both signs, group 2 NULLs too, group 3 NULLs alone
                        final BigDecimal a = k == 3 || k == 2 && i % 5 == 0 ? null : randomDecimal(rnd, types[0], scaleA, k == 0);
                        final BigDecimal b = k == 2 && i % 7 == 0 ? null : randomDecimal(rnd, types[2], scaleB, k == 0);
                        insert.append('(').append(k).append(", ").append(a == null ? "NULL" : a.toPlainString() + "m").append(", ")
                                .append(b == null ? "NULL" : b.toPlainString() + "m").append("), ");
                        if (a != null && b != null) {
                            products.add(a.multiply(b));
                            final BigDecimal rest = a.multiply(BigDecimal.ONE.subtract(b));
                            net = net == null ? rest : net.add(rest);
                        }
                        final BigDecimal chosen = b == null || b.signum() <= 0 ? BigDecimal.ZERO.setScale(scale, RoundingMode.UNNECESSARY)
                                : a == null ? null : a.multiply(b);
                        if (chosen != null) {
                            part = part == null ? chosen : part.add(chosen);
                        }
                    }
                    expected.append(k).append('\t').append(products.size()).append('\t');
                    if (products.size() > 0) {
                        BigDecimal sum = BigDecimal.ZERO;
                        BigDecimal low = products.getQuick(0);
                        BigDecimal high = low;
                        for (int i = 0, n = products.size(); i < n; i++) {
                            sum = sum.add(products.getQuick(i));
                            low = low.min(products.getQuick(i));
                            high = high.max(products.getQuick(i));
                        }
                        final BigDecimal count = BigDecimal.valueOf(products.size());
                        expected.append(sum.toPlainString()).append('\t').append(sum.divide(count, scale, RoundingMode.HALF_EVEN).toPlainString()).append('\t')
                                .append(sum.divide(count, 1, RoundingMode.HALF_EVEN).toPlainString()).append('\t')
                                .append(low.toPlainString()).append('\t').append(high.toPlainString()).append('\t').append(net.toPlainString());
                    } else {
                        expected.append("\t\t\t\t\t");
                    }
                    expected.append('\t').append(part == null ? "" : part.toPlainString()).append('\n');
                }
                insert.setLength(insert.length() - 2);
                execute(insert.toString());
                final String calls = "count(a * b) c, sum(a * b) s, avg(a * b) a, avg(a * b, 1) r, min(a * b) lo, max(a * b) hi, sum(a * (1 - b)) net, "
                        + "sum(CASE WHEN b > 0 THEN a * b ELSE 0 END) part";
                for (String sql : new String[]{
                        "SELECT k, " + calls + " FROM aw_computed ORDER BY k",
                        "SELECT k, " + calls.replace("a * b)", "p)").replace("a * b,", "p,") + " FROM (SELECT k, a, b, a * b p FROM aw_computed) ORDER BY k"
                }) {
                    final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previous);
                    }
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                }
                assertAggregateKernelMatchesLegacy("SELECT " + calls + " FROM aw_computed");
                execute("DROP TABLE aw_computed");
            }
        });
    }

    @Test
    public void testAggregateWideDecimalOverflowFailsLikeLegacy() throws Exception {
        // a DECIMAL sum or average past its precision fails the cell of its group when a consumer reads it, and one past
        // 256 bits fails the query at the row, with legacy's error at the call's position; a group whose failing cell no
        // consumer reads returns its rows
        assertMemoryLeak(() -> {
            final String max = "9".repeat(76) + "m";
            execute("CREATE TABLE aw_overflow (id LONG, k INT, d DECIMAL(76, 0), f DECIMAL(5, 5))");
            // group 1 sums past 76 digits, group 3 past 256 bits, group 2 neither
            execute("INSERT INTO aw_overflow VALUES (1, 1, " + max + ", 0.5m), (2, 2, 1m, 0.25m), (3, 1, " + max + ", 0.125m), (4, 2, -3m, NULL)");
            final String fails256 = "INSERT INTO aw_overflow SELECT x + 10, 3, " + max + ", 0.00001m FROM long_sequence(7)";
            final String[][] outcomes = {
                    {"SELECT k, sum(d) FROM aw_overflow ORDER BY k", "[10] sum aggregation failed: an overflow occurred"},
                    {"SELECT k, avg(d) FROM aw_overflow ORDER BY k", "[10] avg aggregation failed: an overflow occurred"},
                    {"SELECT sum(d) FROM aw_overflow", "[7] sum aggregation failed: an overflow occurred"},
                    {"SELECT k, sum(d) s FROM aw_overflow ORDER BY k DESC LIMIT 1", null},
                    {"SELECT k FROM (SELECT k, sum(d) s, avg(d) a FROM aw_overflow) WHERE k = 2", null},
                    {"SELECT count() FROM (SELECT k, sum(d) s FROM aw_overflow)", null},
                    // the result of avg(f, 76) needs a 77th decimal place to divide
                    {"SELECT k, avg(f, 76) FROM aw_overflow ORDER BY k", "[10] avg aggregation failed: Overflow in division: resulting scale would exceed maximum (76)"},
                    {"SELECT k, avg(f, 75) FROM aw_overflow ORDER BY k", null}
            };
            for (String[] outcome : outcomes) {
                assertAggregateWideOutcome(outcome[0], outcome[1]);
            }
            execute(fails256);
            final String[][] failures = {
                    {"SELECT k, sum(d) FROM aw_overflow", "[10] sum aggregation failed: Overflow in addition: result exceeds 256-bit capacity"},
                    {"SELECT k, sum(d) s FROM aw_overflow ORDER BY k LIMIT 1", "[10] sum aggregation failed: Overflow in addition: result exceeds 256-bit capacity"},
                    {"SELECT avg(d) FROM aw_overflow", "[7] avg aggregation failed: Overflow in addition: result exceeds 256-bit capacity"},
                    {"SELECT k, count(), avg(d) FROM aw_overflow", "[19] avg aggregation failed: Overflow in addition: result exceeds 256-bit capacity"}
            };
            for (String[] failure : failures) {
                assertAggregateWideOutcome(failure[0], failure[1]);
            }
            // the aggregation runs again after a failure
            assertAggregateKernelMatchesLegacy("SELECT k, sum(f), avg(f) FROM aw_overflow");
        });
    }

    @Test
    public void testAggregateWideDecimalsMatchBigDecimal() throws Exception {
        // sum() and avg() over every DECIMAL width, at the widest precision of the width, against BigDecimal: a group's
        // sum exactly, past the 64 or 128 bits of a narrow sum too, its average rounded half to even at the argument's
        // scale, and avg(value, scale) at a scale of more and of fewer decimal places
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            for (int[] type : new int[][]{{2, 1}, {4, 0}, {9, 3}, {18, 2}, {38, 10}, {76, 5}}) {
                final int precision = type[0];
                final int scale = type[1];
                final int moreScale = Math.min(scale + 2, Decimals.MAX_PRECISION - precision + scale);
                execute("CREATE TABLE aw_oracle (k INT, d DECIMAL(" + precision + ", " + scale + "))");
                final StringBuilder insert = new StringBuilder("INSERT INTO aw_oracle VALUES ");
                final BigInteger magnitude = BigInteger.TEN.pow(precision);
                final StringBuilder expected = new StringBuilder("k\tc\ts\ta\tam\ta0\n");
                for (int k = 0; k < 5; k++) {
                    BigDecimal sum = BigDecimal.ZERO.setScale(scale, RoundingMode.UNNECESSARY);
                    int count = 0;
                    final int rows = k == 3 ? 1 : 40;
                    for (int i = 0; i < rows; i++) {
                        // group 2 holds some NULLs, group 4 NULLs alone
                        if (k == 4 || (k == 2 && i % 9 == 0)) {
                            insert.append("(").append(k).append(", NULL), ");
                            continue;
                        }
                        // group 0 halves at the last digit, group 1 sits next to the extremes, groups 2 and 3, a single row, are random
                        final BigInteger unscaled = switch (k) {
                            case 0 -> BigInteger.valueOf(i % 2 == 0 ? 5 : -15 + i);
                            // a DECIMAL256 group alternates its signs, so that its sum stays within the precision
                            case 1 -> magnitude.subtract(BigInteger.valueOf(1 + rnd.nextInt(3)))
                                    .multiply(BigInteger.valueOf((precision == Decimals.MAX_PRECISION ? i % 2 == 1 : i % 7 == 3) ? -1 : 1));
                            default -> {
                                BigInteger bits = BigInteger.ZERO;
                                for (int limb = 0; limb < 5; limb++) {
                                    bits = bits.shiftLeft(64).add(new BigInteger(Long.toUnsignedString(rnd.nextLong())));
                                }
                                // a magnitude below a 128th of the precision's keeps the sum of a group within it
                                yield bits.mod(magnitude.shiftRight(6)).subtract(magnitude.shiftRight(7));
                            }
                        };
                        final BigDecimal value = new BigDecimal(unscaled, scale);
                        insert.append("(").append(k).append(", ").append(value.toPlainString()).append("m), ");
                        sum = sum.add(value);
                        count++;
                    }
                    expected.append(k).append('\t').append(count).append('\t');
                    if (count == 0) {
                        expected.append("\t\t\t\n");
                    } else {
                        final BigDecimal countValue = BigDecimal.valueOf(count);
                        expected.append(sum.toPlainString()).append('\t')
                                .append(sum.divide(countValue, scale, RoundingMode.HALF_EVEN).toPlainString()).append('\t')
                                .append(sum.divide(countValue, moreScale, RoundingMode.HALF_EVEN).toPlainString()).append('\t')
                                .append(sum.divide(countValue, 0, RoundingMode.HALF_EVEN).toPlainString()).append('\n');
                    }
                }
                insert.setLength(insert.length() - 2);
                execute(insert.toString());
                final String sql = "SELECT k, count(d) c, sum(d) s, avg(d) a, avg(d, " + moreScale + ") am, avg(d, 0) a0 FROM aw_oracle ORDER BY k";
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                execute("DROP TABLE aw_oracle");
            }
        });
    }

    @Test
    public void testAggregateWideKeyedFallibleSumAddsEveryRowOnce() throws Exception {
        // the rows that start their groups in a batch pass through no shared scratch record of a sum that can fail:
        // a thousand groups of one value near the top of DECIMAL256 each sum to that value, though together they would
        // overflow 256 bits
        assertMemoryLeak(() -> {
            final String big = "9".repeat(75) + "m";
            execute("CREATE TABLE aw_groups (id LONG, k LONG, d DECIMAL(76, 0))");
            execute("INSERT INTO aw_groups SELECT x, x % 1_000, " + big + " FROM long_sequence(2_000)");
            for (String sql : new String[]{"SELECT k, sum(d) s, avg(d) a FROM aw_groups", "SELECT k, sum(d) s FROM aw_groups WHERE id % 3 <> 0"}) {
                assertAggregateKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAggregateWideModesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAggregateWideTable("aw", 20_000);
            bindVariableService.clear();
            bindVariableService.setStr(0, "x");
            // the routed families over columns of every width, computed values, constants and a bind variable
            final String calls = """
                    count(d8) c8, count(d16) c16, count(d32) c32, count(d64) c64, count(d128) c128, count(d256) c256, count(l256) cl,
                    count(u) cu, count(sym) cy, count(s) cs, count(v) cv, sum(d8) s8, sum(d16) s16, sum(d32) s32, sum(d64) s64,
                    sum(d128) s128, sum(d256) s256, sum(l256) sl, avg(d8) a8, avg(d16) a16, avg(d32) a32, avg(d64) a64, avg(d128) a128,
                    avg(d256) a256, avg(d8, 3) r8, avg(d16, 0) r16, avg(d32, 9) r32, avg(d64, 30) r64, avg(d128, 2) r128, avg(d256, 6) r256,
                    min(d8) i8, max(d16) x16, min(d32) i32, max(d64) x64, min(d128) i128, max(d128) x128, min(d256) i256, max(d256) x256,
                    count(s || 'y') cc, count(CASE WHEN k > 3 THEN v END) cvc, count(CASE WHEN k > 2 THEN sym END) cyc, count(sym::STRING) cys,
                    count(CASE WHEN id % 3 = 0 THEN NULL ELSE id END::SYMBOL) cyd,
                    sum(CASE WHEN k > 1 THEN d128 END) sc, avg(d64 + d64) ac, sum(1.5m) sk, count('x') ck, count(NULL::VARCHAR) cn, count($1) cb""";
            for (String sql : new String[]{
                    "SELECT " + calls + " FROM aw",
                    "SELECT k, " + calls + " FROM aw",
                    "SELECT sym, " + calls + " FROM aw",
                    "SELECT h, " + calls + " FROM aw",
                    "SELECT " + calls + " FROM aw WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM aw WHERE id % 4 = 0",
                    "SELECT k, " + calls + " FROM aw WHERE id < 0",
                    "SELECT " + calls + " FROM aw WHERE id < 0",
                    "SELECT " + calls + " FROM aw WHERE id = 1"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT k, sym, count(d256) c, sum(d64) s, avg(d128) a, min(d16) m, count(v) cv FROM aw GROUP BY ROLLUP(k, sym)",
                    "SELECT k, sym, sum(d256) s, max(d8) m, count(s) cs FROM aw GROUP BY CUBE(k, sym)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testAggregateWideParallelModesMatchLegacy() throws Exception {
        // the counts, min() and max() of DECIMAL, sum() of LONG256, the averages of DECIMAL of at most 128 bits and the
        // sums and averages of DECIMAL32 to DECIMAL128 and of products of at most 57 digits, also where a projection
        // below the aggregate computes them into a DECIMAL256 column or a cast to a DECIMAL256 of any precision keeps
        // their digits, or a GROUP BY below adds them up or picks one, merge partial states per driver: each adds up
        // its exact sum in any order, also those of DECIMAL8 and DECIMAL16 and of DECIMAL256 values of more than 57
        // digits, which can fail past 256 bits
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(aggregateWideTable("aw", 40_000), context);
            final String exact = "count(d8) c8, count(d128) c128, count(d256) c256, count(l256) cl, count(u) cu, count(sym) cy, count(s) cs, "
                    + "count(v) cv, min(d16) i16, max(d64) x64, min(d128) i128, max(d256) x256, sum(l256) sl, sum(d32) s32, sum(d64) s64, "
                    + "sum(d128) s128, sum(d64 * d64) sp, sum(d64 * d64 * d64) sq, avg(d8) a8, avg(d16) a16, avg(d64) a64, avg(d128) a128, "
                    + "avg(d32, 4) r32, avg(d64 * d32) ap, sum(d128::DECIMAL(57, 5)) s57, sum(d128::DECIMAL(76, 5)) s76";
            for (String sql : new String[]{
                    "SELECT " + exact + " FROM aw",
                    "SELECT k, " + exact + " FROM aw ORDER BY k",
                    "SELECT h, " + exact + " FROM aw ORDER BY h",
                    "SELECT sym, " + exact + " FROM aw WHERE id % 3 = 0 ORDER BY sym",
                    "SELECT k, sum(p) sp, avg(q) aq, count() c FROM (SELECT k, d64 * d64 p, d64 * d32 q FROM aw) ORDER BY k",
                    "SELECT sum(p) sp, avg(p) ap FROM (SELECT d64 * d64 * d64 p FROM aw)",
                    "SELECT k, sum(r) sr FROM (SELECT k, p + p r FROM (SELECT k, d64 * d64 p FROM aw WHERE id % 3 = 0)) ORDER BY k",
                    "SELECT k, sum(CASE sym WHEN 'a' THEN p ELSE 0 END) se, sum(CASE sym WHEN 'a' THEN p WHEN 'b' THEN -p END) sn, "
                            + "sum(abs(p)) sa FROM (SELECT k, sym, d64 * d64 p FROM aw) ORDER BY k",
                    "SELECT k, sum(s) ss, avg(s) sa, sum(x) sx, sum(i + f) si FROM (SELECT k, sym, sum(d64 * d64) s, max(d64 * d64) x, "
                            + "min(d64 * d64) i, last(d64 * d64) f FROM aw GROUP BY k, sym) ORDER BY k",
                    "SELECT p, sum(s) ss, sum(p) sp FROM (SELECT d32 * d32 p, sym, sum(d32 * d32) s FROM aw GROUP BY d32 * d32, sym) ORDER BY p"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertNotContains(sql, plan, "runs on one driver");
                TestUtils.assertContains(sql, plan, "Partial Group By");
            }
            for (String sql : new String[]{"SELECT k, sum(d16), count(v) FROM aw ORDER BY k", "SELECT k, avg(d256), min(d8) FROM aw ORDER BY k",
                    "SELECT k, sum(d8) FROM aw ORDER BY k", "SELECT k, sum(d128 * d32 * d64) FROM aw ORDER BY k",
                    "SELECT k, sum((d128 * d32 * d64)::DECIMAL(76, 12)) FROM aw ORDER BY k",
                    "SELECT k, sum(p) FROM (SELECT k, d128 * d32 * d64 p FROM aw) ORDER BY k",
                    "SELECT k, avg(p) FROM (SELECT k, d128 * d32 * d64 p FROM aw) ORDER BY k",
                    "SELECT k, sum(CASE sym WHEN 'a' THEN d128 * d32 * d64 ELSE 0 END) FROM aw ORDER BY k",
                    "SELECT k, sum(s) FROM (SELECT k, sym, sum(d64 * d128) s FROM aw GROUP BY k, sym) ORDER BY k"}) {
                assertParallelMatchesLegacy(compiler, context, sql);
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
            }
        });
    }

    @Test
    public void testAggregateWideResumesAfterWaits() throws Exception {
        // an argument that waits pauses the batch before any group updates and resumes with the groups it looked up;
        // test_latched_counter() reads the row's id as the LONG of the input's first column, so every query reads id,
        // the table's first column
        assertMemoryLeak(() -> {
            createAggregateWideTable("aw", 5_000);
            final String keyless = "SELECT count(CASE WHEN test_latched_counter() THEN v END) c, sum(CASE WHEN test_latched_counter() THEN d256 END) s, "
                    + "max(d128) m, count(id) i FROM aw";
            final String keyed = "SELECT k, count(CASE WHEN test_latched_counter() THEN s END) c, sum(CASE WHEN test_latched_counter() THEN l256 END) s, "
                    + "min(d64) m, count(id) i FROM aw ORDER BY k";
            for (String sql : new String[]{keyless, keyed}) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                assertPendingMatchesLegacy(sql, 7);
            }
        });
    }

    @Test
    public void testAggregateWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 'x'),
                    ('2024-01-01T01:00:00.000000Z', 2, 'y'),
                    ('2024-01-02T00:00:00.000000Z', 3, 'x'),
                    ('2024-01-02T01:00:00.000000Z', 4, 'y'),
                    ('2024-01-03T00:00:00.000000Z', 5, 'x')
                    """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setInt(1, 10);
            bindVariableService.setInt(2, 2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a % $1 k, sum(a * $2) sa, count() c FROM t WHERE a >= $3")) {
                TestUtils.assertEquals(sortedRows("k\tsa\tc\n0\t60\t2\n1\t80\t2\n"), printSorted(factory, false));
                bindVariableService.setInt(2, 4);
                TestUtils.assertEquals(sortedRows("k\tsa\tc\n0\t40\t1\n1\t50\t1\n"), printSorted(factory, false));
                bindVariableService.setInt(0, 3);
                bindVariableService.setInt(1, -1);
                TestUtils.assertEquals(sortedRows("k\tsa\tc\n1\t-4\t1\n2\t-5\t1\n"), printSorted(factory, false));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            assertBatchUnordered("SELECT * FROM (SELECT s, count() c FROM t) WHERE c > $1", "s\tc\nx\t3\n");
        });
    }

    @Test
    public void testArrayAggregateReportsShapeErrorOfAnyRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 16);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE shapes0 (k INT, a DOUBLE[][])", context);
            engine.execute("CREATE TABLE shapes1 (k INT, a DOUBLE[][])", context);
            engine.execute("CREATE TABLE shapes2 (k INT, a DOUBLE[][])", context);
            engine.execute("INSERT INTO shapes0 VALUES (1,ARRAY[[1d,1d,1d,1d,1d]]),(0,ARRAY[[1d,1d,1d,1d,1d,1d]])", context);
            engine.execute("INSERT INTO shapes1 VALUES (1,ARRAY[[1d],[1d],[1d],[1d],[1d]]),"
                    + "(0,ARRAY[[1d],[1d],[1d],[1d],[1d],[1d]]),(1,ARRAY[[1d],[1d],[1d],[1d],[1d],[1d],[1d],[1d],[1d],[1d]])", context);
            engine.execute("INSERT INTO shapes2 VALUES (1,ARRAY[[0d,1d,2d,3d,4d,5d,6d,7d]])", context);
            final String from = " FROM (SELECT k,a FROM shapes0 UNION ALL SELECT k,a FROM shapes1 UNION ALL SELECT k,a FROM shapes2)";
            // the drivers read the rows and merge their states in any order, so the shape that first holds more than 16
            // elements is that of any rows: the longest of their outer times the longest of their inner dimensions
            final Pattern cardinality = Pattern.compile("array element count exceeds max \\[max=16, cardinality=(\\d+)]");
            final Set<Integer> ofGroups = Set.of(5 * 5, 5 * 8, 10 * 5, 10 * 8, 6 * 6);
            final Set<Integer> ofAll = Set.of(5 * 5, 5 * 6, 5 * 8, 6 * 6, 6 * 8, 10 * 5, 10 * 6, 10 * 8);
            final StringSink sink = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String aggregate : new String[]{"array_elem_min(a)", "array_elem_max(a)", "array_elem_sum(a)", "array_elem_avg(a)"}) {
                    for (boolean grouped : new boolean[]{false, true}) {
                        final String sql = grouped ? "SELECT k," + aggregate + from + " GROUP BY k" : "SELECT " + aggregate + from;
                        final CairoException error = Assert.assertThrows(sql, CairoException.class, () -> TestUtils.printSql(compiler, context, sql, sink));
                        final String message = error.getFlyweightMessage().toString();
                        final Matcher matcher = cardinality.matcher(message);
                        Assert.assertTrue(message, matcher.find());
                        Assert.assertTrue(message, (grouped ? ofGroups : ofAll).contains(Integer.parseInt(matcher.group(1))));
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testArrayAggregateUsesCurrentLimitForStoredArrays() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE stored (k INT, a DOUBLE[])", context);
            engine.execute("INSERT INTO stored VALUES (1,ARRAY[1d]),(0,ARRAY[1d]),"
                    + "(1,ARRAY[1d,2d,3d,4d,5d,6d]),(0,ARRAY[1d,2d,3d,4d,5d,6d,7d])", context);
            setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 4);
            final StringSink sink = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{"SELECT array_elem_min(a) FROM stored",
                        "SELECT k,array_elem_max(a) FROM (SELECT k,a FROM stored UNION ALL SELECT k,a FROM stored) GROUP BY k"}) {
                    final CairoException error = Assert.assertThrows(sql, CairoException.class, () -> TestUtils.printSql(compiler, context, sql, sink));
                    TestUtils.assertContains(error.getFlyweightMessage(), "array element count exceeds max [max=4, cardinality=6]");
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testArraySumAndAverageMergePartialStates() throws Exception {
        // sums that are exact in any order of the rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE accum AS (
                        SELECT (x % 17)::INT k,
                               ARRAY[CASE WHEN x % 3 = 0 THEN 1e9::DOUBLE WHEN x % 3 = 1 THEN -1e9::DOUBLE ELSE 1.0 END] a,
                               CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                               timestamp_sequence('2024-01-01', 1000000) ts
                        FROM long_sequence(12321)
                    ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                    """, context);
            engine.execute("ALTER TABLE accum ALTER COLUMN s ADD INDEX", context);
            for (int i = 0; i < 3; i++) {
                engine.execute("CREATE TABLE part" + i + " (k INT, a DOUBLE[])", context);
            }
            engine.execute("INSERT INTO part0 VALUES (1,ARRAY[1e9])", context);
            engine.execute("INSERT INTO part1 VALUES (1,ARRAY[-1e9]),(1,ARRAY[1.0])", context);
            engine.execute("INSERT INTO part2 VALUES (1,ARRAY[0.0])", context);
            final String union = "(SELECT k,a FROM part0 UNION ALL SELECT k,a FROM part1 UNION ALL SELECT k,a FROM part2)";
            final StringSink actual = new StringSink();
            final StringSink expected = new StringSink();
            context.changePageFrameSizes(128, 128);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                for (String aggregate : new String[]{"array_elem_sum(a)", "array_elem_avg(a)"}) {
                    final String select = "SELECT " + aggregate + " FROM ";
                    final String grouped = "SELECT k," + aggregate + " FROM " + union + " GROUP BY k";
                    for (String sql : new String[]{select + "accum", select + "accum WHERE s='a'", select + union, grouped}) {
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                        TestUtils.assertContains(actual, "Partial Group By");
                        TestUtils.printSql(compiler, serial, sql, expected);
                        TestUtils.printSql(compiler, context, sql, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }
                TestUtils.printSql(compiler, context, "SELECT k,array_elem_sum(a) total,array_elem_avg(a) mean FROM " + union + " GROUP BY k", actual);
                TestUtils.assertEquals("k\ttotal\tmean\n1\t[1.0]\t[0.25]\n", actual);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCatalogueFunctionsBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            execute("INSERT INTO base VALUES ('c', 4.0, '2024-01-03T00:00'), ('d', 5.0, '2024-01-04T00:00')");
            drainWalAndMatViewQueues();
            assertBindingsMatchLegacy("SELECT sequencerTxn, structureVersion, rowCount FROM wal_transactions('base') WHERE sequencerTxn > $1",
                    new long[][]{{0}, {2}, {100}, {-1}});
            assertBindingsMatchLegacy("SELECT name, writerTxn FROM wal_tables() WHERE writerTxn >= $1", new long[][]{{0}, {2}, {100}});
            assertBindingsMatchLegacy("SELECT relname, relkind FROM pg_class() WHERE oid > $1 ORDER BY relname", new long[][]{{0}, {1_000_000}});
            assertBindingsMatchLegacy("SELECT table_name, ordinal_position FROM information_schema.columns() WHERE ordinal_position <= $1",
                    new long[][]{{1}, {2}, {0}});
        });
    }

    @Test
    public void testCompetingAggregateTimestampErrorsFollowInputAndCallOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE competing_times AS (SELECT x id, x%2 k, to_uuid(0L,x) u, (x*1000L)::TIMESTAMP ts"
                    + " FROM long_sequence(6)) TIMESTAMP(ts)");
            final String input = " FROM competing_times t";
            final String[] inputs = {input, input + " GROUP BY t.k", input + " SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION",
                    " FROM competing_times p WINDOW JOIN competing_times t RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"};
            final String competing = "arg_max(CASE WHEN t.id>0 THEN ('other_bad_'||t.id)::STRING END, CASE WHEN t.id=5 THEN t.u END)";
            final boolean groupBy = sqlExecutionContext.isParallelGroupByEnabled();
            final boolean joins = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int i = 0; i < inputs.length; i++) {
                        for (int badRow : new int[]{2, 5, 6}) {
                            final String cast = "arg_max(CASE WHEN t.id>0 THEN ('sibling_bad_'||t.id)::STRING END,"
                                    + "CASE WHEN t.id=" + badRow + " THEN t.u END)";
                            for (boolean castFirst : new boolean[]{false, true}) {
                                final String calls = castFirst ? cast + "," + competing : competing + "," + cast;
                                final String sql = "SELECT " + (i == 2 ? "t.ts," : "") + calls + inputs[i];
                                final boolean failsCast = badRow < 5 || (badRow == 5 && castFirst);
                                final int winner = Math.min(badRow, 5);
                                final int expectedPrefix = i == 2 ? (winner - 1) / 2 : i == 3 ? winner - 1 : 0;
                                try (RecordCursorFactory factory = select(sql)) {
                                    int count = 0;
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        while (cursor.hasNext()) {
                                            Assert.assertEquals(sql, Numbers.LONG_NULL, cursor.getRecord().getTimestamp(i == 2 ? 1 : 0));
                                            count++;
                                        }
                                        Assert.fail(sql);
                                    } catch (ImplicitCastException failure) {
                                        TestUtils.assertContains(failure.getFlyweightMessage(), failsCast ? "sibling_bad_" + badRow : "other_bad_5");
                                    }
                                    Assert.assertEquals(sql, expectedPrefix, count);
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(groupBy);
                sqlExecutionContext.setParallelWindowJoinEnabled(joins);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testComputedSymbolBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolSources();
            final String[] values = {"x", "", null, "zz", "ü"};
            final StringSink expected = new StringSink();
            for (String sql : new String[]{
                    "SELECT a, $1::symbol k FROM t",
                    "SELECT concat(v, $1)::symbol k, count() c FROM t ORDER BY k",
                    "SELECT * FROM (SELECT v::symbol k, a FROM t) WHERE k = $1",
                    "SELECT k, count() c FROM (SELECT concat($1, v)::symbol k FROM t) ORDER BY k"
            }) {
                bindVariableService.clear();
                bindVariableService.setStr(0, values[0]);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    for (String value : values) {
                        bindVariableService.setStr(0, value);
                        printSql(sql, expected);
                        assertFactory(expected, factory);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testConsumerChecksOncePerBatchAndReadsNoClock() throws Exception {
        // the consumer runs the only driver itself: it checks the breaker as it asks for a batch and after a step that
        // puts none out, of which there is one between two batches, and has no time slice to measure
        assertMemoryLeak(() -> {
            execute("CREATE TABLE clocked AS (SELECT x::DOUBLE d, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final Thread consumer = Thread.currentThread();
            final long[] checks = {0};
            final long[] reads = {0};
            testMicrosClock = () -> {
                if (Thread.currentThread() == consumer) {
                    reads[0]++;
                }
                return defaultMicrosecondClock.getTicks();
            };
            ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getState(long millis, long fd) {
                    if (Thread.currentThread() == consumer) {
                        checks[0]++;
                    }
                    return super.getState(millis, fd);
                }

                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    if (Thread.currentThread() == consumer) {
                        checks[0]++;
                    }
                    super.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT d + 1 e FROM clocked"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertTrue(batch.ensureRows());
                Assert.assertTrue("the test sees the clock of the drivers", reads[0] > 0);
                checks[0] = 0;
                reads[0] = 0;
                int batches = 1;
                long rows = batch.remaining();
                double sum = 0;
                while (true) {
                    while (batch.remaining() > 0) {
                        sum += batch.nextRow().getDouble(0);
                    }
                    if (!batch.ensureRows()) {
                        break;
                    }
                    batches++;
                    rows += batch.remaining();
                }
                Assert.assertEquals(100_000, rows);
                Assert.assertEquals(5_000_150_000d, sum, 0);
                Assert.assertTrue("batches " + batches, batches > 40);
                // in io mode each in-place disk wait arms a periodic control timer, never per batch
                Assert.assertTrue("clock reads " + reads[0], isExplicitRead() ? reads[0] <= 4 : reads[0] == 0);
                // two for each batch after the first, and a few where the partitions end
                Assert.assertTrue("checks " + checks[0], checks[0] >= batches - 1 && checks[0] < 2 * batches + 10);
            }
            // a consumer whose filter drops every batch returns at the end only, and checks for each range it reads, of
            // 65_536 rows at most, of which the partitions of 86_400 and 13_600 rows have three
            try (RecordCursorFactory factory = select("SELECT d + 1 e FROM clocked WHERE d + 1 < 0"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                checks[0] = 0;
                reads[0] = 0;
                Assert.assertFalse(cursor.hasNext());
                Assert.assertTrue("checks " + checks[0], checks[0] >= 3);
                Assert.assertTrue("clock reads " + reads[0], isExplicitRead() ? reads[0] <= 6 : reads[0] == 0);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                testMicrosClock = defaultMicrosecondClock;
            }
        });
    }

    @Test
    public void testCorrectEmptiedInputAuthorizesTheEmptyReadsItHolds() throws Exception {
        // an input the plan proves empty around a read of a table it also proves empty never opens that read, and checks
        // it in its place at each opening, as legacy's empty factory checks the reads it replaces: a denied read fails the
        // query with legacy's error, an allowed one records legacy's checks, and each execution of a cached plan checks
        // again, a new execution of it included. The engines check reads in orders of their own, as they do for the
        // inputs of any join, and legacy checks some twice, so the checks compare as sets
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(100)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-02', 600_000_000) ts FROM long_sequence(5)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW lv AS SELECT k, lk, ts FROM l");
            final String[] queries = {
                    "SELECT k + 1 v FROM (SELECT * FROM l WHERE 1 = 2 LIMIT 3) WHERE 1 = 2",
                    "SELECT count() c FROM (SELECT * FROM l WHERE 1 = 2 LIMIT 3) WHERE 1 = 2",
                    "SELECT r.k, f.k FROM r JOIN (SELECT * FROM l WHERE 1 = 2) f ON r.lk = f.lk AND false",
                    // a keyed step that NULL-extends an input empties it: the slave of a LEFT join, the master of a RIGHT one
                    "SELECT r.k, f.k FROM r LEFT JOIN (SELECT * FROM l WHERE 1 = 2) f ON r.lk = f.lk AND 1 = 2",
                    "SELECT f.k, r.k FROM (SELECT * FROM l WHERE 1 = 2) f RIGHT JOIN r ON f.lk = r.lk AND 1 = 2",
                    "SELECT f.k, sum(r.lk) FROM (SELECT * FROM l WHERE ts > '2025' AND ts < '2024') f WINDOW JOIN r ON (k)"
                            + " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING WHERE 1 = 2",
                    "SELECT k + 1 v FROM (SELECT * FROM lv WHERE 1 = 2 LIMIT 3) WHERE 1 = 2"
            };
            final CorrectReadRecorder recorder = new CorrectReadRecorder();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(recorder, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String sql : queries) {
                    // the reads one open of legacy's factory checks, and its error when the read of l is denied
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final String checked;
                    final String denied;
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        recorder.authorized.clear();
                        factory.getCursor(context).close();
                        checked = distinctLines(recorder.authorized);
                        TestUtils.assertContains(sql, checked, "select " + (sql.contains("lv") ? "view lv" : "l "));
                        recorder.isDenied = true;
                        denied = correctOpenFailure(factory, context);
                        recorder.isDenied = false;
                        Assert.assertNotNull(sql, denied);
                    }
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        // the plan's own execution, a new one while it is open, and the plan's own again
                        recorder.authorized.clear();
                        try (RecordCursor first = factory.getCursor(context)) {
                            Assert.assertNotNull(first.getRecord());
                            TestUtils.assertEquals(sql, checked, distinctLines(recorder.authorized));
                            recorder.authorized.clear();
                            factory.getCursor(context).close();
                            TestUtils.assertEquals(sql, checked, distinctLines(recorder.authorized));
                        }
                        recorder.authorized.clear();
                        factory.getCursor(context).close();
                        TestUtils.assertEquals(sql, checked, distinctLines(recorder.authorized));
                        recorder.isDenied = true;
                        Assert.assertEquals(sql, denied, correctOpenFailure(factory, context));
                        recorder.isDenied = false;
                        recorder.authorized.clear();
                        factory.getCursor(context).close();
                        TestUtils.assertEquals(sql, checked, distinctLines(recorder.authorized));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCorrectEmptyReadsStayOutOfTheTableVersionCheck() throws Exception {
        // the reads the plan proves empty are no table scans of the execution, whose table versions EXPLAIN checks: while
        // the WAL has not applied an ALTER of a table, the plans of statements that read it empty are unchanged, the
        // stub of an UPDATE of it included, which reads the write metadata the ALTER already changed
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (a INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w VALUES (1, 10, '2024-01-01'), (2, 20, '2024-01-02')");
            drainWalQueue();
            final String[] statements = {
                    "UPDATE w SET a = a + 1 WHERE 1 = 2",
                    "SELECT a + 1 v FROM (SELECT * FROM w WHERE 1 = 2 LIMIT 3) WHERE 1 = 2",
                    "SELECT a, f.k FROM w LEFT JOIN (SELECT b k FROM w WHERE 1 = 2) f ON w.b = f.k AND 1 = 2"
            };
            final String[] plans = new String[statements.length];
            for (int i = 0; i < statements.length; i++) {
                plans[i] = correctBatchPlan(statements[i]);
            }
            execute("ALTER TABLE w ADD COLUMN c INT");
            for (int i = 0; i < statements.length; i++) {
                TestUtils.assertEquals(statements[i], plans[i], correctBatchPlan(statements[i]));
            }
            assertBatchMatchesLegacy(statements[1]);
            assertBatchMatchesLegacy(statements[2]);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("w")));
        });
    }

    @Test
    public void testCorrectFlyweightFailuresEndTheBatchAtTheirRow() throws Exception {
        // EntryLockedException and LimitOverflowException reuse one instance per fiber, whose next failure on the fiber
        // rewrites it, so no cell keeps one: the batch ends at the row that fails, and the cursor raises the error, with
        // the message of that row, in place of the row, as legacy raises it. v = 4 and v = 6 fail, each with a message
        // of its own, in a projection's kernel and in the function a Top K calls for each row it emits
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[][] functions = {{"busy_at", "table busy [reason=row 4]"}, {"limit_at", "limit at row 4"}};
            for (String[] function : functions) {
                registerCorrectFlyweightFailure(function[0], function[0].startsWith("limit"));
            }
            try {
                for (String[] function : functions) {
                    final String sql = "SELECT v, " + function[0] + "(v) b FROM w";
                    assertRowsBeforeErrorOnBothEngines(sql, "1\t1\n2\t2\n3\t3\n", function[1]);
                    assertRowsBeforeErrorOnBothEngines("SELECT * FROM (" + sql + " ORDER BY v LIMIT 7)", "1\t1\n2\t2\n3\t3\n", function[1]);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int v = 1; v <= 3; v++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(v, cursor.getRecord().getLong(0));
                        }
                        TestUtils.assertEquals(function[1], Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    // a Top K over the scan evaluates the projection of the row it emits only, on either engine
                    assertBatch("SELECT v, b FROM (" + sql + ") ORDER BY v DESC LIMIT 1", "v\tb\n10\t10\n", null);
                    assertBatchMatchesLegacy("SELECT v, b FROM (" + sql + ") ORDER BY v DESC LIMIT 1");
                }
            } finally {
                for (String[] function : functions) {
                    engine.getFunctionFactoryCache().getFactories().remove(function[0]);
                }
            }
        });
    }

    @Test
    public void testCorrectFoldedFalseFilterOverSequencedUpdateOpensNoInput() throws Exception {
        // the plan of an UPDATE of a WAL table reads the table's stub, and the statement opens it to check its values
        // before the WAL records it: a filter that folds to false empties the stub, which the open never reads, as
        // legacy's empty table; the WAL then applies no change
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (a INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w VALUES (1, 10, '2024-01-01'), (2, 20, '2024-01-02')");
            drainWalQueue();
            final String[] statements = {"UPDATE w SET a = a + 1 WHERE 1 = 2", "UPDATE w SET a = b WHERE b > 5 AND 1 = 2"};
            assertExplain(statements[0], """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Update       | w     |       1 |
                    |  1 | └─Empty Scan |       |       1 |
                    ---------------------------------------
                    
                      0 - set: [a + 1 AS a]
                    """);
            final StringSink authorized = new StringSink();
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorized.put("select ").put(tableToken.getTableName()).put(columnNames).put('\n');
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    authorized.put("select any ").put(tableToken.getTableName()).put('\n');
                }

                @Override
                public void authorizeTableUpdate(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorized.put("update ").put(tableToken.getTableName()).put(columnNames).put('\n');
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0); SqlCompiler compiler = engine.getSqlCompiler()) {
                context.with(securityContext, bindVariableService, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String statement : statements) {
                    final StringSink expected = new StringSink();
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(queryEngine);
                        authorized.clear();
                        try (UpdateOperation update = compiler.compile(statement, context).getUpdateOperation()) {
                            Assert.assertNotNull(update.getClientPlan());
                            update.withContext(context);
                            update.validate();
                        }
                        if (queryEngine == QueryEngine.LEGACY) {
                            TestUtils.assertEquals("update w[a]\n", authorized);
                            expected.put(authorized);
                        } else {
                            TestUtils.assertEquals(statement, expected, authorized);
                        }
                    }
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String statement : statements) {
                    execute(statement);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("w")));
            assertQuery("SELECT a, b FROM w").noLeakCheck().expectSize().returns("a\tb\n1\t10\n2\t20\n");
        });
    }

    @Test
    public void testCorrectFoldedFalseFiltersOpenNoInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(100)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-02', 600_000_000) ts FROM long_sequence(5)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            // an input that fails when it opens: its scalar sub-query returns two rows
            final String failing = "(SELECT * FROM l WHERE lk > (SELECT x FROM long_sequence(2)))";
            assertBatchFailsLikeLegacy("SELECT * FROM " + failing + " LIMIT 3", "scalar sub-query returned more than one row");
            // a filter that folds to false empties its input, which nothing opens, as legacy reads an empty table in
            // its place: over a chain of the input, the joined rows of a join step, an UNNEST and a WINDOW JOIN
            final String[][] queries = {
                    {"SELECT * FROM (" + failing + " LIMIT 3) WHERE 1 = 2", "k\tlk\tts\n"},
                    {"SELECT k + 1 v FROM (" + failing + " LIMIT 3) WHERE 1 = 2", "v\n"},
                    {"SELECT count() c FROM (" + failing + " LIMIT 3) WHERE 1 = 2", "c\n0\n"},
                    {"SELECT * FROM long_sequence(3) WHERE 1 = 2", "x\n"},
                    {"SELECT r.k, f.k FROM r JOIN " + failing + " f ON r.lk = f.lk AND false", "k\tk1\n"},
                    {"SELECT r.k, q.k, f.k FROM r JOIN r q ON (lk) JOIN " + failing + " f ON r.lk = f.lk AND false", "k\tk1\tk2\n"},
                    {"SELECT f.k, u.v FROM " + failing + " f, UNNEST(ARRAY[1.0, 2.0]) u(v) WHERE 1 = 2", "k\tv\n"},
                    {"SELECT f.k, sum(r.lk) FROM " + failing + " f WINDOW JOIN r ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING"
                            + " WHERE 1 = 2", "k\tsum\n"}
            };
            for (String[] query : queries) {
                assertBatch(query[0], query[1], legacyTimestamp(query[0]));
                assertBatchMatchesLegacy(query[0]);
            }
            assertExplain(queries[0][0], """
                    -----------------------------
                    | Id | Operation  | Workers |
                    -----------------------------
                    |  0 | Empty Scan |       1 |
                    -----------------------------
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(queries[1][0], """
                    -------------------------------
                    | Id | Operation    | Workers |
                    -------------------------------
                    |  0 | Projection   |       1 |
                    |  1 | └─Empty Scan |       1 |
                    -------------------------------
                    
                      0 - columns: [k + 1 AS v]
                    """);
            assertExplain(queries[5][0], """
                    -------------------------------
                    | Id | Operation    | Workers |
                    -------------------------------
                    |  0 | Projection   |       1 |
                    |  1 | └─Empty Scan |       1 |
                    -------------------------------
                    
                      0 - columns: [r.k, q.k AS k1, f.k AS k2]
                    """);
            assertExplain(queries[7][0], """
                    -------------------------------
                    | Id | Operation    | Workers |
                    -------------------------------
                    |  0 | Projection   |       1 |
                    |  1 | └─Empty Scan |       1 |
                    -------------------------------
                    
                      0 - columns: [k, sum]
                    """);
            // the empty input still checks the reads of the tables of the input it replaces, at every opening
            final StringSink authorized = new StringSink();
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorizeSelectOnAnyColumn(tableToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    authorized.put(tableToken.getTableName()).put('\n');
                    if (isDenied[0] && Chars.equals(tableToken.getTableName(), "l")) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String[] query : queries) {
                    final StringSink expected = new StringSink();
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(queryEngine);
                        isDenied[0] = false;
                        authorized.clear();
                        try (RecordCursorFactory factory = engine.select(query[0], context)) {
                            factory.getCursor(context).close();
                            if (queryEngine == QueryEngine.LEGACY) {
                                expected.put(distinctLines(authorized));
                            } else {
                                TestUtils.assertEquals(query[0], expected, distinctLines(authorized));
                            }
                            if (Chars.contains(expected, "l")) {
                                isDenied[0] = true;
                                final CairoException denied = Assert.assertThrows(query[0], CairoException.class, () -> factory.getCursor(context).close());
                                TestUtils.assertContains(denied.getFlyweightMessage(), "permission denied");
                            }
                        }
                    }
                }
            }
            // with drivers, a join step whose joined rows a filter folded to false empties runs on one driver, and
            // the empty plan launches no driver
            final TestWorkerPool pool = new TestWorkerPool("folded-false", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (String[] query : queries) {
                    assertParallelMatchesLegacy(compiler, context, query[0]);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testCorrectJsonUnnestOfLargeDocumentMatchesLegacy() throws Exception {
        // documents of 5_000 and 9_000 objects, 69 KB and 125 KB, the sizes an earlier round saw return no rows: both
        // engines return every element, from native and Parquet partitions. A document that is not JSON returns no rows
        // on both, and one malformed byte anywhere makes it one, here the comma after its last object
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (n INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO r VALUES (5_000, '" + correctJsonObjects(5_000, "]") + "', '2024-01-01'), (9_000, '" + correctJsonObjects(9_000, "]")
                    + "', '2024-01-02'), (-9_000, '" + correctJsonObjects(9_000, ",]") + "', '2024-01-03')");
            final String unnest = " FROM r, UNNEST(r.j COLUMNS(s VARCHAR)) WITH ORDINALITY u(s, o)";
            final String[][] queries = {
                    {"SELECT r.n, count() c, max(u.o) m, max(length(u.s)) l" + unnest + " GROUP BY r.n ORDER BY r.n",
                            "n\tc\tm\tl\n5000\t5000\t5000\t5\n9000\t9000\t9000\t5\n"},
                    {"SELECT u.o, u.s" + unnest + " WHERE r.n = 9_000 AND u.o IN (1, 4_096, 4_097, 9_000)",
                            "o\ts\n1\tk1\n4096\tk4096\n4097\tk4097\n9000\tk9000\n"},
                    {"SELECT r.n, u.o, u.s" + unnest + " ORDER BY u.o DESC, r.n LIMIT 3",
                            "n\to\ts\n9000\t9000\tk9000\n9000\t8999\tk8999\n9000\t8998\tk8998\n"},
                    {"SELECT count() c" + unnest + " WHERE r.n = -9_000", "c\n0\n"}
            };
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    execute("ALTER TABLE r CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                }
                for (String[] query : queries) {
                    assertBatch(query[0], query[1], null);
                    assertBatchMatchesLegacy(query[0]);
                }
            }
        });
    }

    @Test
    public void testCorrectSubqueryBoundOfATimestampFunctionMatchesLegacy() throws Exception {
        // a scalar sub-query that bounds a monotonic function of the designated timestamp bounds the scan's intervals,
        // and the filter, which keeps the predicate, reads the value the intervals read: =, < and > with the sub-query
        // on either side, BETWEEN, NOT BETWEEN, a bound of nanoseconds over a scan of microseconds and the reverse, and
        // sub-queries that return NULL and no row, in one driver and in four, two opens each; each open reads the
        // sub-query once, as legacy's does
        final String[] predicates = {
                "dateadd('s', 3, ts) < (SELECT ts FROM {s} WHERE id = 5_000)",
                "dateadd('s', 3, ts) > (SELECT ts FROM {s} WHERE id = 5_000)",
                "dateadd('s', 3, ts) = (SELECT ts FROM {s} WHERE id = 5_000)",
                "(SELECT ts FROM {s} WHERE id = 5_000) > dateadd('s', 3, ts)",
                "(SELECT ts FROM {s} WHERE id = 5_000) < dateadd('s', 3, ts)",
                "(SELECT ts FROM {s} WHERE id = 5_000) = dateadd('s', 3, ts)",
                "dateadd('s', 3, ts) <= (SELECT ts FROM {s} WHERE id = 5_000) AND id % 7 = 0",
                "dateadd('m', -2, ts) >= (SELECT ts FROM {s} WHERE id = 5_000)",
                "dateadd('s', 3, ts) BETWEEN (SELECT ts FROM {s} WHERE id = 5_000) AND (SELECT ts FROM {s} WHERE id = 9_000)",
                "dateadd('s', 3, ts) NOT BETWEEN (SELECT ts FROM {s} WHERE id = 9_000) AND (SELECT ts FROM {s} WHERE id = 5_000)",
                "dateadd('s', 3, ts) < (SELECT ts FROM {s} WHERE id = -1)",
                "dateadd('s', 3, ts) > (SELECT NULL::TIMESTAMP FROM {s} WHERE id = 5_000)",
                "dateadd('s', 3, ts) = (SELECT max(ts) FROM {s} WHERE id < 0)"
        };
        final String table = "CREATE TABLE {t} AS (SELECT x id, timestamp_sequence('2024-01-01', 1_000_000){c} ts FROM long_sequence(12_000)) "
                + "TIMESTAMP(ts) PARTITION BY HOUR";
        final CustomisableRunnable comparison = (engine, compiler, context) -> {
            engine.execute(table.replace("{t}", "t").replace("{c}", ""), context);
            engine.execute(table.replace("{t}", "tn").replace("{c}", "::TIMESTAMP_NS"), context);
            for (String[] tables : new String[][]{{"t", "t"}, {"t", "tn"}, {"tn", "t"}}) {
                for (String predicate : predicates) {
                    assertParallelMatchesLegacy(compiler, context, "SELECT id, ts FROM " + tables[0] + " WHERE " + predicate.replace("{s}", tables[1]));
                }
            }
            engine.execute("CREATE TABLE b AS (SELECT '2024-01-01T01:23:20'::TIMESTAMP ts FROM long_sequence(1))", context);
            final String counted = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) < (SELECT ts FROM b WHERE test_latched_counter())";
            final String expected = printRows(compiler, context, counted.replace(" WHERE test_latched_counter()", ""), QueryEngine.LEGACY);
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(queryEngine);
                try (RecordCursorFactory factory = compiler.compile(counted, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        TestLatchedCounterFunctionFactory.reset(null);
                        final StringSink rows = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), rows);
                        }
                        TestUtils.assertEquals(queryEngine.name(), expected, rows);
                        Assert.assertEquals(queryEngine.name(), 1, TestLatchedCounterFunctionFactory.getCount());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            engine.execute("DROP TABLE t", context);
            engine.execute("DROP TABLE tn", context);
            engine.execute("DROP TABLE b", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                comparison.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, comparison);
    }

    @Test
    public void testCorrectVolatileProjectionForTableWriterMintsNoKey() throws Exception {
        // a random value makes the projection memoize its values, and the writer reads the text of a cast to SYMBOL
        // alone, so the cast mints no key, as legacy's writer reads the text of the cast: 30,000 distinct keys would
        // take more than a megabyte of dictionary
        assertMemoryLeak(() -> {
            for (String cast : new String[]{"('k' || x)::symbol", "x::symbol", "('v' || x)::varchar::symbol", "(x::double / 7)::symbol"}) {
                for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String table = engine == QueryEngine.LEGACY ? "legacy" : "batch";
                    execute("CREATE TABLE " + table + "_random (k SYMBOL, n LONG, r LONG)");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(engine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
                    try {
                        execute("INSERT INTO " + table + "_random SELECT " + cast + ", x, rnd_long() FROM long_sequence(30_000)");
                        execute("CREATE TABLE " + table + "_ctas AS (SELECT " + cast + " k, x n, rnd_long() r FROM long_sequence(30_000))");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                for (String table : new String[]{"random", "ctas"}) {
                    assertSqlCursors("SELECT k, n FROM legacy_" + table, "SELECT k, n FROM batch_" + table);
                    execute("DROP TABLE legacy_" + table);
                    execute("DROP TABLE batch_" + table);
                }
            }
        });
    }

    @Test
    public void testCountAnswersFromTheRowCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE large AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE empty (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            // a source that knows its row count answers without delivering a batch, whatever the count
            final long sequenceChecks = breakerChecks("SELECT count() FROM long_sequence(3)", "count\n3\n");
            Assert.assertEquals(sequenceChecks, breakerChecks("SELECT count() FROM long_sequence(3_000_000_000)", "count\n3000000000\n"));
            Assert.assertEquals(sequenceChecks, breakerChecks("SELECT count() FROM generate_series(1, 3_000_000_000)", "count\n3000000000\n"));
            Assert.assertEquals(sequenceChecks, breakerChecks("SELECT count(), count(*) c FROM long_sequence(3_000_000_000)", "count\tc\n3000000000\t3000000000\n"));
            final long tableChecks = breakerChecks("SELECT count() FROM small", "count\n3\n");
            Assert.assertEquals(tableChecks, breakerChecks("SELECT count() FROM large", "count\n300000\n"));
            for (String join : new String[]{"ASOF", "LT"}) {
                final String count = "SELECT count() FROM %s m " + join + " JOIN small s";
                Assert.assertEquals(breakerChecks(count.formatted("small"), "count\n3\n"), breakerChecks(count.formatted("large"), "count\n300000\n"));
            }
            final String cross = "SELECT count() FROM %s m CROSS JOIN small s";
            Assert.assertEquals(breakerChecks(cross.formatted("small"), "count\n9\n"), breakerChecks(cross.formatted("large"), "count\n900000\n"));
            assertBatch("SELECT count() FROM small CROSS JOIN empty", "count\n0\n", null);
            assertBatch("SELECT count() FROM empty CROSS JOIN small", "count\n0\n", null);
            final String union = "SELECT count() FROM (SELECT x FROM %s UNION ALL SELECT x FROM small)";
            Assert.assertEquals(breakerChecks(union.formatted("small"), "count\n6\n"), breakerChecks(union.formatted("large"), "count\n300003\n"));
            final long intervalChecks = breakerChecks("SELECT count() FROM small WHERE ts >= '1970-01-01T00'", "count\n3\n");
            Assert.assertEquals(intervalChecks, breakerChecks("SELECT count() FROM large WHERE ts >= '1970-01-01T01'", "count\n296400\n"));
            // the count passes through the operators that tell their rows from those of their input
            Assert.assertEquals(tableChecks, breakerChecks("SELECT count() FROM (SELECT * FROM large LIMIT 7)", "count\n7\n"));
            Assert.assertEquals(tableChecks, breakerChecks("SELECT count() FROM (SELECT * FROM large LIMIT 7, 2_000_000)", "count\n299993\n"));
            Assert.assertEquals(intervalChecks, breakerChecks("SELECT count() FROM (SELECT * FROM large WHERE ts >= '1970-01-01T01' LIMIT -5)", "count\n5\n"));
            // a count beside an aggregate that reads its rows, or over rows a filter selects, reads them
            Assert.assertTrue(breakerChecks("SELECT count(), max(x) FROM large", "count\tmax\n300000\t300000\n") > tableChecks);
            Assert.assertTrue(breakerChecks("SELECT count(), count(x) c FROM large", "count\tc\n300000\t300000\n") > tableChecks);
            Assert.assertTrue(breakerChecks("SELECT count(), first(x) FROM large", "count\tfirst\n300000\t1\n") > tableChecks);
            Assert.assertTrue(breakerChecks("SELECT count(), count_distinct(x) d FROM large", "count\td\n300000\t300000\n") > tableChecks);
            Assert.assertTrue(breakerChecks("SELECT count() FROM large WHERE x > 5", "count\n299995\n") > tableChecks);
            for (String sql : new String[]{
                    "SELECT count() FROM long_sequence(0)",
                    "SELECT count() FROM long_sequence(-3)",
                    "SELECT count() FROM long_sequence(2_049)",
                    "SELECT count(), count(*) c FROM long_sequence(5)",
                    "SELECT count() FROM generate_series(10, 1, -3)",
                    "SELECT count() FROM generate_series(1, 1)",
                    "SELECT count() FROM generate_series('2024-01-01', '2024-01-02', '1h')",
                    "SELECT count() FROM generate_series(0.0, 1.0, 0.25)",
                    "SELECT count() FROM empty",
                    "SELECT count() FROM large",
                    "SELECT count() FROM large WHERE ts >= '1970-01-01T01' AND ts < '1970-01-02'",
                    "SELECT count() FROM large WHERE x > 5",
                    "SELECT count() FROM (SELECT * FROM large LIMIT 7)",
                    "SELECT count() FROM (SELECT * FROM large LIMIT 7, 2_000_000)",
                    "SELECT count() FROM (SELECT * FROM large WHERE ts >= '1970-01-01T01' LIMIT -5)",
                    "SELECT count() FROM (SELECT * FROM large WHERE x > 5 LIMIT 7)",
                    "SELECT count(), max(x) FROM large",
                    "SELECT count(), count(x) c FROM large",
                    "SELECT count(), first(x) FROM large",
                    "SELECT count(), count_distinct(x) d FROM large",
                    "SELECT count() FROM large GROUP BY x % 2 ORDER BY 1"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testCountRespectsDifferentStartingKeysOfCompactWorkerTables() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4096);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE offset_counts AS (
                        SELECT CAST((x * 7919 % 4096) * 4 + ((x - 1) / 4096 % 4) * 8192 AS INT) k,
                               timestamp_sequence(0L, 27466L) ts
                        FROM long_sequence(393216)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, count(*) FROM offset_counts";
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int open = 0; open < 2; open++) {
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(factory, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testCountedParquetReadDecidesItsLateFramesAfresh() throws Exception {
        assertMemoryLeak(() -> {
            // 8 hourly Parquet frames of a row group each, of 999 rows and then 1_000, and a native frame of a row
            execute("CREATE TABLE t AS (SELECT (x * 3_600_000)::TIMESTAMP ts, x::INT k, x l, x * 3 m FROM long_sequence(7_999)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO t VALUES ('1970-01-02', 0, 0, 0)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 << 20);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                // the filter keeps 2 rows in 9, a share that turns the late filter off once it sampled a frame: the first
                // frame reads k alone and then the rest of the 222 rows it keeps, which its batches copy k of, as they
                // keep at most a row in 4; the other frames read whole
                final String filtered = "SELECT k, l, m FROM t WHERE (k % 9)::DECIMAL(3, 0) < 2";
                final PlanAnalysis fresh = decodeEvidence(compiler, serial, filtered, printRows(compiler, serial, filtered, QueryEngine.LEGACY));
                Assert.assertEquals(8 + nativeRowWindows(), fresh.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(222 * Integer.BYTES, fresh.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                // a LIMIT from the end of more rows than the memory limit is sure to hold counts the rows the filter
                // keeps, then reads them again: the read forgets the selectivity the count sampled and
                // reads its first frame late again, as a fresh execution does, where a read that kept the sample
                // would read every frame whole
                final String counted = filtered + " LIMIT -1_500";
                final PlanAnalysis read = decodeEvidence(compiler, serial, counted, printRows(compiler, serial, counted, QueryEngine.LEGACY));
                Assert.assertEquals(2 * fresh.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), read.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                Assert.assertEquals(2 * fresh.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES), read.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testCountedReadSizesItsBatchesFromItsOwnRows() throws Exception {
        assertMemoryLeak(() -> {
            // three hourly partitions of 3_600 rows of which the filter keeps a third, then an hour whose rows it all drops
            execute("CREATE TABLE t AS (SELECT (x * 1_000_000)::TIMESTAMP ts, x::INT k, x l FROM long_sequence(10_800)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO t SELECT ((10_800 + x) * 1_000_000)::TIMESTAMP, 1, x FROM long_sequence(3_600)");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32 << 20);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                // the projection sizes its reads from the text it wrote before
                final String filtered = "SELECT rpad(k::VARCHAR, 100, 'p')::VARCHAR p, l FROM t WHERE (k % 3)::DECIMAL(3, 0) = 0";
                final PlanAnalysis fresh = decodeEvidence(compiler, serial, filtered, printRows(compiler, serial, filtered, QueryEngine.LEGACY));
                // the first read of 32 rows tells the width of the text
                Assert.assertTrue(fresh.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS) > 32);
                Assert.assertTrue(fresh.getMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES) > 0);
                // a LIMIT from the end of more rows than the memory limit is sure to hold counts the rows the filter keeps,
                // then reads them again: the read sizes its batches from the rows of its own reads, as a fresh execution does
                final String counted = filtered + " LIMIT -3_000";
                final PlanAnalysis read = decodeEvidence(compiler, serial, counted, printRows(compiler, serial, counted, QueryEngine.LEGACY));
                // in io mode the late filter runs before the projection, so forward reads size on partition 0 (1_199 - 32 = 1_167)
                // while tail reads sample 1 row from partition 3 and then size on partition 2's full 1_200-row late batch
                Assert.assertEquals(isExplicitRead() ? 1_200 : fresh.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS), read.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS));
                Assert.assertTrue(read.getMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES) > 0);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testDecimalSumPastItsPrecisionFailsWhereLegacyReadsIt() throws Exception {
        // DECIMAL(76, 4) holds 72 integer digits: three of these pass the largest sum, which adds without checking
        // and fails when its value is read
        final String big = "4" + "0".repeat(71) + ".0000m";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ds (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ds VALUES ('a', " + big + ", '1970-01-01T00'), ('a', " + big + ", '1970-01-01T01'), ('a', " + big + ", '1970-01-01T02'),"
                    + " ('a', -" + big + ", '1970-01-01T03'), ('b', 1.5m, '1970-01-01T04'),"
                    + " ('c', " + big + ", '1970-01-01T05'), ('c', " + big + ", '1970-01-01T06'), ('c', " + big + ", '1970-01-01T07')");
            // the running sum of a passes the largest value and comes back
            assertBatchMatchesLegacy("SELECT k, sum(v) s, count() n FROM ds WHERE k <> 'c' GROUP BY k ORDER BY k");
            assertBatchMatchesLegacy("SELECT sum(v) s FROM ds WHERE k <> 'c'");
            // the sum of c stays past it: a consumer that does not read it does not fail
            assertBatchMatchesLegacy("SELECT k, s FROM (SELECT k, sum(v) s, count() n FROM ds GROUP BY k) WHERE n < 3");
            assertBatchFailsLikeLegacy("SELECT k, s FROM (SELECT k, sum(v) s, count() n FROM ds GROUP BY k) WHERE n = 3", "sum aggregation failed: an overflow occurred");
            assertBatchFailsLikeLegacy("SELECT k, sum(v) s FROM ds GROUP BY k", "sum aggregation failed: an overflow occurred");
            assertBatchFailsLikeLegacy("SELECT sum(v) s FROM ds", "sum aggregation failed: an overflow occurred");
            // a horizon join, as the fuzz ran it: c is unmatched on the first day and passes the largest sum on the second
            execute("CREATE TABLE hm (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hm VALUES ('a', '1970-01-01T00'), ('c', '1970-01-01T00'), ('a', '1970-01-02T00'), ('c', '1970-01-02T00')");
            final String horizon = "SELECT m.k, sum(d.v) s, count(d.ts) n FROM hm m HORIZON JOIN ds d ON (m.k = d.k) RANGE FROM 0h TO 4h STEP 2h AS h";
            assertBatchMatchesLegacy(horizon + " WHERE m.k = 'a' GROUP BY m.k");
            assertBatchFailsLikeLegacy(horizon + " GROUP BY m.k", "sum aggregation failed: an overflow occurred");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE dp (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            // the sum of each key passes the largest value on each even day, and the next day brings it back; the sum of
            // a key fits the 256 bits of the addition in any order
            engine.execute("INSERT INTO dp SELECT 'k' || (x % 3), CASE WHEN ((x - 1) / 9) % 2 = 0 THEN " + big + " ELSE -" + big + " END,"
                    + " (((x - 1) / 9) * 86_400_000_000L + x)::TIMESTAMP FROM long_sequence(54)", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT k, sum(v) s, count() n FROM dp GROUP BY k ORDER BY k");
            assertParallelMatchesLegacy(compiler, context, "SELECT sum(v) s, count() n FROM dp WHERE k = 'k1'");
        });
    }

    @Test
    public void testDirectColumnAggregateArguments() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, price INT, quantity INT, d DOUBLE)");
            execute("INSERT INTO t VALUES ('a', 3, 2, 1e19), ('b', 2147483647, 2, 5), "
                    + "('a', NULL, 3, -1e19), ('b', 1, NULL, 2), ('a', -1, 3, 1.5), (NULL, 0, 0, NULL)");
            assertBatchMatchesLegacy("SELECT sum(price*quantity), avg(price+quantity), min(d*quantity), max(price/quantity), count() FROM t");
            assertBatchMatchesLegacy("SELECT k, sum(price*quantity), sum(d*quantity) FROM t WHERE quantity>=0 GROUP BY k ORDER BY k");
            assertBatchMatchesLegacy("SELECT sum(d*quantity) FROM t WHERE quantity>100");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setInt(0, 2);
            try (RecordCursorFactory factory = select("SELECT sum(price * $1) s FROM t WHERE k='a'")) {
                assertFactory("s\n4\n", factory);
                bindVariableService.setInt(0, 5);
                assertFactory("s\n10\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectCursorArgumentsReadNativeTableFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table cursor_keys (s symbol)");
            execute("insert into cursor_keys values ('cursor_keys'), ('later_name')");
            execute("create table words as (select 'later_name'::varchar s from long_sequence(1))");
            writeParquet(engine, "words", "keys.parquet", 1);
            assertBatch("select s from cursor_keys where s in read_parquet('keys.parquet')", "s\nlater_name\n", null);
            assertBatchMatchesLegacy("select x = long_sequence(1) v from long_sequence(2)");

            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select s from cursor_keys where s in all_tables()")) {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        execute("create table later_name (x int)");
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals("cursor_keys", cursor.getRecord().getSymA(0));
                        if (pass == 1) {
                            Assert.assertTrue(cursor.hasNext());
                            TestUtils.assertEquals("later_name", cursor.getRecord().getSymA(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testDirectKernelsWithScalarArguments() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, s STRING, v VARCHAR)");
            execute("INSERT INTO t VALUES (-4, 'ab', 'Ω'), (0, '', 'b'), (NULL, NULL, ''), (1, '!', 'Ω')");
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertBatchMatchesLegacy("SELECT i=0 OR (SELECT min(i) < 0 FROM t) b FROM t");
                assertBatchMatchesLegacy("SELECT i FROM t WHERE i=0 OR (SELECT max(i) < 0 FROM t)");
                assertBatchMatchesLegacy("SELECT i + '12', i * '1.25'::string::double, i + concat('0','2') FROM t");
                assertBatchMatchesLegacy("SELECT i::timestamp * 2L, i::date * 2.0, i + '3'::char, abs(i::byte) FROM t");
                assertBatchMatchesLegacy("SELECT abs(i)+2 n, length(concat(s, v)) k FROM t");
                assertBatchMatchesLegacy("SELECT sum(abs(i)+2), sum(length(concat(s, v))) FROM t");
                assertBatchMatchesLegacy("SELECT i FROM t WHERE abs(i)+2 > 3 OR length(concat(s, v))>1");
                assertBatchMatchesLegacy("SELECT n+2 FROM (SELECT abs(i) n FROM t)");
                assertBatchMatchesLegacy("SELECT length(concat(i+1, s)) FROM t");
                assertSameRandomResult("SELECT rnd_int() a, length(concat(a+1,s)) k, k+1 b FROM t");
                assertSameRandomResult("SELECT sum(length(concat(a+1,s))) FROM (SELECT rnd_int() a, s FROM t)");
                assertBatchMatchesLegacy("SELECT length(concat(s,v)), length(concat(v,s)) FROM t");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.setInt(0, -3);
                try (RecordCursorFactory factory = select("SELECT abs(i+$1)+2 n FROM t WHERE i=1")) {
                    assertFactory("n\n4\n", factory);
                    bindVariableService.setInt(0, 3);
                    assertFactory("n\n6\n", factory);
                }
            } finally {
                sqlExecutionContext.setJitMode(saved);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDirectVariableLengthNullPredicates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (i INT, s STRING, v VARCHAR, b BINARY)");
            execute("INSERT INTO t VALUES (1, 'abc', NULL, NULL), (2, NULL, '', NULL), (3, '', '', NULL), (4, NULL, NULL, NULL)");
            execute("INSERT INTO t SELECT 5, NULL, '', rnd_bin(3, 3, 0) FROM long_sequence(1)");
            final int saved = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                assertBatchMatchesLegacy("SELECT s IS NULL, v IS NOT NULL, b IS NULL, b <> NULL, b != NULL FROM t");
                assertBatchMatchesLegacy("SELECT i FROM t WHERE s IS NULL AND v IS NOT NULL AND b IS NULL");
            } finally {
                sqlExecutionContext.setJitMode(saved);
            }
        });
    }

    @Test
    public void testExpressionPlumbAggregatesOfInfallibleValuesKeepPartialStates() throws Exception {
        // the partial state of each driver of bool_and(), bool_or(), or of first() and last() over a computed column,
        // reads the value at rows a serial execution does not read, such as the first row of each driver. A value that can
        // fail, as c, s and i at the rows x % 1000 = 1 past the first, thus returns the result of a serial execution or
        // raises the error of such a row, as legacy's parallel GROUP BY does, and nothing else
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, (x % 3)::INT g, (x % 7)::DOUBLE a, (x % 5)::DOUBLE b, (x % 11 - 5)::INT y, "
                    + "CASE WHEN x % 1000 = 1 AND x > 1 THEN 'x' ELSE '1' END::CHAR c, CASE WHEN x % 1000 = 1 AND x > 1 THEN 'x' ELSE '1' END::VARCHAR s, "
                    + "CASE WHEN x % 1000 = 1 AND x > 1 THEN 100 ELSE 1 END::INT i, timestamp_sequence('2024-01-01', 3_600_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)) {
                serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                // legacy's parallel GROUP BY reads the first row of every frame a worker takes
                serial.setParallelGroupByEnabled(false);
                // {query, the note of its parallel aggregate}
                final String[][] parallel = {
                        // a column the scan reads converts to nothing, whatever its type
                        {"SELECT g, first(c) c, last(s) s, first(ts) ts FROM t GROUP BY g ORDER BY g", "operation 3 merges partial groups"},
                        {"SELECT g, bool_and(y > -5) a, bool_or(y > 4) o FROM t GROUP BY g ORDER BY g", "operation 3 merges partial groups"},
                        {"SELECT g, first(v) f, last(v) l, bool_and(v > 0) p FROM (SELECT g, a * b - y v FROM t WHERE x > 1) GROUP BY g ORDER BY g",
                                "operation 3 merges partial groups"},
                        {"SELECT ts, last(v) l FROM (SELECT ts, a * b v FROM t) SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                                "operation 0 restores scan order for the result"},
                };
                for (String[] query : parallel) {
                    TestUtils.assertEquals(query[0], fuzzFixRows(compiler, serial, query[0], QueryEngine.LEGACY), fuzzFixRows(compiler, context, query[0], QueryEngine.BATCH));
                    final String plan = explainBatch(compiler, context, query[0]);
                    TestUtils.assertContains(plan, query[1]);
                    TestUtils.assertNotContains(plan, "runs on one driver");
                }
                // a CHAR read as a number, text read as a number and a decimal cast can fail
                for (String value : new String[]{"c + 1", "s + 1", "i::DECIMAL(2, 0)"}) {
                    for (String sql : new String[]{
                            "SELECT g, first(v) f FROM (SELECT g, " + value + " v FROM t) GROUP BY g ORDER BY g",
                            "SELECT g, bool_and(" + value + " > 0) a FROM t GROUP BY g ORDER BY g",
                    }) {
                        final String expected = fuzzFixRows(compiler, serial, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, expected, fuzzFixRows(compiler, serial, sql, QueryEngine.BATCH));
                        final String actual = fuzzFixRows(compiler, context, sql, QueryEngine.BATCH);
                        if (!actual.contains("error: inconvertible value: ")) {
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                        TestUtils.assertContains(explainBatch(compiler, context, sql), "operation 3 merges partial groups");
                    }
                }
            }
        });
    }

    @Test
    public void testExpressionRouteCastColumnAggregateArgumentsMatchLegacy() throws Exception {
        // a CAST of a column to its own type binds to a cast column, which the aggregate kernels read as they read the
        // column: every type a routed family takes, keyed and keyless, filtered, empty, over a join side and a
        // sub-query; a CAST to another type, of a timestamp to the other precision and of a symbol to text, is a call
        // Dyadic inputs make the ordinary DOUBLE sums exact across scalar and vector accumulation orders.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE route_cast AS (SELECT x id, (x % 7)::INT k, rnd_symbol('a', 'b', 'c', NULL) s,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE ((rnd_double() * 12800)::INT - 6400) / 128.0 END d,
                    CASE WHEN x % 10 = 0 THEN NULL ELSE rnd_int() END i,
                    CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_float() END f,
                    rnd_short() e, rnd_byte() b, rnd_boolean() t, rnd_char() c,
                    rnd_date(to_date('1960', 'yyyy'), to_date('2030', 'yyyy'), 5) dt,
                    CASE WHEN x % 8 = 0 THEN NULL ELSE rnd_ipv4() END ip, rnd_geohash(20) g,
                    CASE WHEN x % 6 = 0 THEN NULL ELSE (x * 1_000_000_007 - 5_000_000_000_000)::TIMESTAMP_NS END tn,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR""");
            // the smallest values of the types whose NULL is their minimum, and the signed zero and the smallest double
            execute("""
                    INSERT INTO route_cast VALUES
                    (10_001, 1, 'a', -9_223_372_036_854_775_807, -0.0, -2_147_483_647, -0.0, -32_768, -128, true, 'A',
                    '1969-12-31T23:59:59.999Z', '0.0.0.1', #sp05, '1969-12-31T23:59:59.999999999Z', '2024-01-01T00:00:00.000000Z'),
                    (10_002, 1, 'b', 9_223_372_036_854_775_807, 4.9E-324, 2_147_483_647, 0.5, 32_767, 127, false, 'Z',
                    '2262-01-01T00:00:00.000Z', '255.255.255.255', #zzzz, '2262-01-01T00:00:00.000000001Z', '2024-01-01T00:00:01.000000Z')""");
            final String casts = "count() c, sum(v::LONG) sv, avg(v::LONG) av, min(v::LONG) miv, max(v::LONG) mav, count(v::LONG) cv, "
                    + "bit_and(v::LONG) bav, bit_or(v::LONG) bov, bit_xor(v::LONG) bxv, "
                    + "sum(d::DOUBLE) sd, avg(d::DOUBLE) ad, min(d::DOUBLE) mid, max(d::DOUBLE) mad, count(d::DOUBLE) cd, "
                    + "ksum(d::DOUBLE) ksd, nsum(d::DOUBLE) nsd, geomean(d::DOUBLE) gd, "
                    + "sum(i::INT) si, avg(i::INT) ai, min(i::INT) mii, max(i::INT) mai, count(i::INT) ci, bit_xor(i::INT) bxi, "
                    + "sum(CAST(f AS FLOAT)) sf, min(CAST(f AS FLOAT)) mif, max(CAST(f AS FLOAT)) maf, count(CAST(f AS FLOAT)) cf, "
                    + "sum(e::SHORT) se, avg(e::SHORT) ae, min(e::SHORT) mie, max(e::SHORT) mae, bit_or(e::SHORT) boe, "
                    + "bit_and(b::BYTE) bab, bit_or(b::BYTE) bob, bit_xor(b::BYTE) bxb, avg(t::BOOLEAN) at, "
                    + "min(c::CHAR) mic, max(c::CHAR) mac, min(dt::DATE) midt, max(dt::DATE) madt, "
                    + "min(ts::TIMESTAMP) mits, max(ts::TIMESTAMP) mats, min(tn::TIMESTAMP_NS) mitn, max(tn::TIMESTAMP_NS) matn, "
                    + "min(ip::IPv4) miip, max(ip::IPv4) maip, count(ip::IPv4) cip, count(g::GEOHASH(4c)) cg";
            final String calls = "avg(i::DOUBLE) aid, sum(d::LONG) sdl, sum(e::LONG) sel, max(ts::TIMESTAMP_NS) matsn, "
                    + "min(tn::TIMESTAMP) mitnu, max(dt::TIMESTAMP) madtt, sum(length(s::STRING)) sls, max(length(s::VARCHAR)) mls";
            for (String select : new String[]{casts, calls}) {
                for (String sql : new String[]{
                        "SELECT " + select + " FROM route_cast",
                        "SELECT k, " + select + " FROM route_cast",
                        "SELECT s, " + select + " FROM route_cast",
                        "SELECT k::INT kk, " + select + " FROM route_cast",
                        "SELECT " + select + " FROM route_cast WHERE id % 3 = 0",
                        "SELECT k, " + select + " FROM route_cast WHERE id < 0",
                        "SELECT " + select + " FROM route_cast WHERE id < 0",
                        "SELECT k, " + select + " FROM (SELECT * FROM route_cast LIMIT 29)"
                }) {
                    assertAggregateKernelSumsMatchLegacy(sql);
                }
            }
            // a cast column of a join side, as a FULL JOIN of a limited sub-query produces it
            for (String sql : new String[]{
                    "SELECT avg(r.k::DOUBLE) a0, max(r.v::LONG) a1, ksum(r.d::DOUBLE) a2, count() a3, count(r.k::INT) a4, count(l.k) a5 "
                            + "FROM route_cast l FULL JOIN (SELECT * FROM route_cast LIMIT 29) r ON r.id = l.id",
                    "SELECT l.k, avg(r.d::DOUBLE) a0, max(r.v::LONG) a1, sum(r.i::INT) a2, min(r.ts::TIMESTAMP) a3, count(r.k::INT) a4 "
                            + "FROM route_cast l FULL JOIN (SELECT * FROM route_cast LIMIT 29) r ON r.id = l.id ORDER BY l.k",
                    "SELECT sum(x::DOUBLE) a0, max(y::LONG) a1, count(z::INT) a2 FROM (SELECT d x, v y, i z FROM route_cast WHERE id % 2 = 0)"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
        });
    }

    @Test
    public void testExtensionReadsKernelArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table encoded (s string)");
            execute("insert into encoded values ('abc'), ('x'), (null)");
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final AtomicInteger evaluations = new AtomicInteger();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            final String name = "opaque_time";
            final var descriptors = new ObjList<FunctionFactoryDescriptor>();
            descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public int getResultType(IntList argTypes) {
                    return argTypes.getQuick(0);
                }

                @Override
                public String getSignature() {
                    return name + "(N)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration,
                                            SqlExecutionContext context) {
                    final Function child = args.getQuick(0);
                    class OpaqueTime extends TimestampFunction implements UnaryFunction {
                        private OpaqueTime() {
                            super(child.getType());
                        }

                        @Override
                        public Function getArg() {
                            return child;
                        }

                        @Override
                        public long getTimestamp(Record record) {
                            // an engine that calls the function in place of the kernel reads each row once too
                            evaluations.incrementAndGet();
                            return child.getTimestamp(record);
                        }
                    }
                    return new OpaqueTime();
                }
            }));
            factories.put(name, descriptors);
            final AtomicInteger cursorCloses = new AtomicInteger();
            final AtomicInteger closes = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onClose() {
                    closes.incrementAndGet();
                }

                @Override
                public void onCursorClosed() {
                    cursorCloses.incrementAndGet();
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "select opaque_time(length(upper(case when s is null then null "
                        + "when test_latched_counter() then s else '!' end))::timestamp) from encoded";
                try (RecordCursorFactory factory = select(sql)) {
                    closes.set(0);
                    for (int run = 1; run <= 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3, cursor.getRecord().getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(-1, cursor.getRecord().getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(run * 3, evaluations.get());
                        Assert.assertEquals(run * 2, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertEquals(run, cursorCloses.get());
                    }
                }
                Assert.assertEquals(1, closes.get());
            } finally {
                factories.remove(name);
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFilterResumesAfterWalWaitWithFullBatches() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the scan reads the column of the filter alone, as the predicates that wait for the WAL read every window:
            // the batches of a window read late would hold the rows its filter keeps of each batch the scan read of it
            final String filter = "SELECT v FROM w WHERE v % 3 <> 0";
            final StringSink expected = new StringSink();
            printSql(filter, expected);
            final IntList expectedBatches = new IntList();
            final StringSink actual = new StringSink();
            Assert.assertEquals(0, pollFilterBatches(filter, expectedBatches, actual));
            TestUtils.assertEquals(expected, actual);
            // the batches of the scan's rows the predicate keeps, two of every three
            Assert.assertTrue(expectedBatches.toString(), expectedBatches.size() > 1);
            // suspends at the first row, inside the first batch, at its last row, at the first row the next batch keeps and at
            // the last row; the row that waits is kept once the wait completes
            final int[] rows = {1, 1_000, 2_048, 2_050, 5_000};
            final IntList batches = new IntList();
            for (int i = 0; i < rows.length; i++) {
                final String sql = filter + " AND (v <> " + rows[i] + " OR wait_wal_table('waiting'))";
                execute("INSERT INTO waiting VALUES (" + i + ")");
                batches.clear();
                actual.clear();
                Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                TestUtils.assertEquals(sql, expected, actual);
                TestUtils.assertEquals(sql, expectedBatches.toString(), batches.toString());
            }
        });
    }

    @Test
    public void testFilterWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 'a'),
                    ('2024-01-02T00:00:00.000000Z', 2, 'b'),
                    ('2024-01-03T00:00:00.000000Z', 3, 'c')
                    """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            bindVariableService.setStr(1, "c");
            assertBatch("SELECT a, v FROM t WHERE a >= $1 AND v <> $2", "a\tv\n2\tb\n", null);
        });
    }

    @Test
    public void testFilteredFloatSumReadsEachAcceptedValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE floats AS (SELECT x, CAST(CASE WHEN x = 6 THEN NULL ELSE x * 0.25 END AS FLOAT) f FROM long_sequence(9))");
            assertBatch("SELECT sum(f) FILTER (WHERE txid_current() > 0 AND (x % 3 = 0 OR x % 2 = 0)) s FROM floats", "s\n6.5\n", null);
        });
    }

    @Test
    public void testFilteredTailCountsErrorsAndCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x a FROM long_sequence(10_000))");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.changePageFrameSizes(100, 100);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT a FROM t WHERE (CASE WHEN a = 9_999 THEN 100_000 ELSE 1 END)::DECIMAL(4,0) > 0 LIMIT -20,-10";
                try (RecordCursorFactory tail = select(sql)) {
                    TestUtils.assertContains(assertCastFails(tail, sqlExecutionContext), "inconvertible value: 100000");
                }
                assertRowsEvaluated("SELECT * FROM (SELECT a FROM t WHERE test_latched_counter() LIMIT -20_000) LIMIT 0", "a\n", 0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (count == 250) {
                            breaker.cancel();
                        }
                        return true;
                    }
                });
                try (RecordCursorFactory tail = select("SELECT a FROM t WHERE test_latched_counter() LIMIT -5_000");
                     RecordCursor cursor = tail.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertTrue(TestLatchedCounterFunctionFactory.getCount() < 10_000);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testFoldedArrayAggregateArguments() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong("n", 3);
            try (RecordCursorFactory factory = select("""
                    select array_elem_avg(array[[1d,2d]]) a, array_elem_min(array[[1d,null::double]]) b,
                           array_elem_max(array[[[1d],[2d]]]) c, array_elem_sum(array[[1d,2d]]) d
                    from long_sequence(3) where x<=:n
                    """)) {
                final RecordMetadata metadata = factory.getMetadata();
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    Assert.assertEquals(ColumnType.encodeArrayType(ColumnType.DOUBLE, i == 2 ? 3 : 2), metadata.getColumnType(i));
                }
                assertFactory("a\tb\tc\td\n[[1.0,2.0]]\t[[1.0,null]]\t[[[1.0],[2.0]]]\t[[3.0,6.0]]\n", factory);
                bindVariableService.setLong("n", 0);
                assertFactory("a\tb\tc\td\nnull\tnull\tnull\tnull\n", factory);
                bindVariableService.setLong("n", 1);
                assertFactory("a\tb\tc\td\n[[1.0,2.0]]\t[[1.0,null]]\t[[[1.0],[2.0]]]\t[[1.0,2.0]]\n", factory);
            }
            try (RecordCursorFactory factory = select("""
                    select array_elem_min(transpose(array[[1d,2d],[3d,4d]])) v,
                           array_elem_sum(array_reverse(null::double[][])) n from long_sequence(1)
                    """)) {
                Assert.assertEquals(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2), factory.getMetadata().getColumnType(1));
                assertFactory("v\tn\n[[1.0,3.0],[2.0,4.0]]\tnull\n", factory);
            }
        });
    }

    @Test
    public void testFrameKeepDriversWaitForTheConsumerWithoutPages() throws Exception {
        // the consumer reads one row and pauses: the drivers fill the window of the gather and then wait to claim a morsel.
        // Each of them lets go of the decoded frames of its last lookup before it waits, so what waits holds no pages that
        // another driver or query of the budget could need, and decodes them again once the consumer goes on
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
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 100L << 20);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), rows);
                        Assert.assertTrue(cursor.hasNext());
                        awaitDriversParked(pool, engine);
                        Assert.assertEquals(sql, 0, context.getMemoryTracker().getBudget().getDecodePageBytes());
                        do {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
                        } while (cursor.hasNext());
                        Assert.assertTrue(sql, metrics.get(PlanAnalysis.Metric.FRAME_PAGE_BYTES) > 0);
                    }
                    TestUtils.assertEquals(sql, expected, rows);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFuzzFixAggregatesReadOnlyTheValuesTheyNeed() throws Exception {
        // first() reads its argument at the first row of its group, bool_and() and bool_or() until the value that decides
        // them. The first rows of every partition but the first hold a value that fails, so one driver returns the
        // result without reading them, whether the aggregate or a projection below it computes the value; the partial
        // state of each of several drivers reads the first row of that driver's rows, so the statement returns that
        // result or raises the error of such a row, and nothing else. last() and the *_not_null() variants read every row
        // and always fail, but for a last() without keys, for which the batch engine reads the last row alone
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, (x % 3)::INT g, CASE WHEN x <= 3 THEN 0 WHEN (x - 1) % 1000 < 3 THEN 10 ELSE 0 END::INT k, "
                    + "timestamp_sequence('2024-01-01', 3_600_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String decimal = "inconvertible value: 10 [INT -> DECIMAL(2,2)]";
            final String perGroup = "g\tf\n0\t0.00\n1\t0.00\n2\t0.00\n";
            // {query, its result, the one of the batch engine where it differs}
            final String[][] queries = {
                    // a value class each: wide, fixed width and text, computed by a projection, below a filter or not
                    {"SELECT first(d) f FROM (SELECT k::DECIMAL(2, 2) d FROM t)", "f\n0.00\n"},
                    {"SELECT g, first(d) f FROM (SELECT g, k::DECIMAL(2, 2) d FROM t) GROUP BY g ORDER BY g", perGroup},
                    {"SELECT g, first(d) f FROM (SELECT g, k::DECIMAL(2, 2) d FROM t WHERE x > 0) GROUP BY g ORDER BY g", perGroup},
                    {"SELECT g, first(d) f FROM (SELECT g, CASE WHEN k = 0 THEN '1' ELSE 'x' END::INT d FROM t) GROUP BY g ORDER BY g",
                            "g\tf\n0\t1\n1\t1\n2\t1\n"},
                    {"SELECT first(d) f FROM (SELECT k::VARCHAR::DECIMAL(2, 2) d FROM t)", "f\n0.00\n"},
                    {"SELECT first(s) f FROM (SELECT k::DECIMAL(2, 2)::VARCHAR s FROM t)", "f\n0.00\n"},
                    // the aggregate computes the value
                    {"SELECT g, first(k::DECIMAL(2, 2)) f FROM t GROUP BY g ORDER BY g", perGroup},
                    // SAMPLE BY, whose bucket of one day holds every row
                    {"SELECT ts, first(d) f FROM (SELECT ts, k::DECIMAL(2, 2) d FROM t) SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                            "ts\tf\n2024-01-01T00:00:00.000000Z\t0.00\n"},
                    {"SELECT ts, g, first(d) f FROM (SELECT ts, g, k::DECIMAL(2, 2) d FROM t) SAMPLE BY 1d ALIGN TO FIRST OBSERVATION ORDER BY g",
                            "ts\tg\tf\n2024-01-01T00:00:00.000000Z\t0\t0.00\n2024-01-01T00:00:00.000000Z\t1\t0.00\n2024-01-01T00:00:00.000000Z\t2\t0.00\n"},
                    // bool_and() decides at its first false, bool_or() at its first true
                    {"SELECT bool_and(b) a, bool_or(o) o FROM (SELECT CASE WHEN k = 0 THEN '0' ELSE 'x' END::INT > 0 b, "
                            + "CASE WHEN k = 0 THEN '1' ELSE 'x' END::INT > 0 o FROM t)", "a\to\nfalse\ttrue\n"},
                    {"SELECT g, bool_and(CASE WHEN k = 0 THEN '0' ELSE 'x' END::INT > 0) a FROM t GROUP BY g ORDER BY g",
                            "g\ta\n0\tfalse\n1\tfalse\n2\tfalse\n"},
                    {"SELECT bool_or(CASE WHEN k = 0 THEN '1' ELSE 'x' END::INT > 0) o FROM t", "o\ntrue\n"},
                    // aggregates that read every row
                    {"SELECT last(d) l FROM (SELECT k::DECIMAL(2, 2) d FROM t)", "l\nerror: " + decimal + "\n", "l\n0.00\n"},
                    {"SELECT g, last(d) l FROM (SELECT g, k::DECIMAL(2, 2) d FROM t) GROUP BY g ORDER BY g", "g\tl\nerror: " + decimal + "\n"},
                    {"SELECT g, first_not_null(d) f FROM (SELECT g, k::DECIMAL(2, 2) d FROM t) GROUP BY g ORDER BY g", "g\tf\nerror: " + decimal + "\n"},
                    {"SELECT last_not_null(k::DECIMAL(2, 2)) l FROM t", "l\nerror: " + decimal + "\n"},
            };
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)) {
                serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                // legacy's parallel GROUP BY reads the first row of every frame a worker takes
                serial.setParallelGroupByEnabled(false);
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    }
                    for (String[] query : queries) {
                        final String expected = query[query.length - 1];
                        TestUtils.assertEquals(query[0], query[1], fuzzFixRows(compiler, serial, query[0], QueryEngine.LEGACY));
                        TestUtils.assertEquals(query[0], expected, fuzzFixRows(compiler, serial, query[0], QueryEngine.BATCH));
                        final String actual = fuzzFixRows(compiler, context, query[0], QueryEngine.BATCH);
                        if (!actual.contains("error: inconvertible value: ")) {
                            TestUtils.assertEquals(query[0], expected, actual);
                        }
                    }
                }
            }
            for (String sql : new String[]{
                    "SELECT g, first(d) f FROM (SELECT g, k::DECIMAL(2, 2) d FROM t) GROUP BY g",
                    "SELECT g, bool_and(k::DECIMAL(2, 2) > 0) a FROM t GROUP BY g"
            }) {
                TestUtils.assertContains(explainBatch(compiler, context, sql), "merges partial groups");
            }
            // a column that the scan reads holds no failed value, through a filter and a projection that selects it
            final String scanned = explainBatch(compiler, context, "SELECT g, first(k) f, last(x) l FROM (SELECT g, k, x FROM t WHERE x > 1) GROUP BY g");
            TestUtils.assertContains(scanned, "merges partial groups");
            TestUtils.assertNotContains(scanned, "runs on one driver");
            // the rows of a table function, which the drivers share in batches of a known order
            final String table = "SELECT g, first(x) f FROM (SELECT x % 3 g, x FROM long_sequence(20_000)) GROUP BY g";
            TestUtils.assertContains(explainBatch(compiler, context, table), "Partial Group By");
            TestUtils.assertEquals("g\tf\n0\t3\n1\t1\n2\t2\n", sortedRows(printRows(compiler, context, table, QueryEngine.BATCH)));
        });
    }

    @Test
    public void testGenerateSeriesBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            assertBindingsMatchLegacy("SELECT * FROM generate_series($1::long, $2::long, $3::long)", new long[][]{
                    {1, 3, 1}, {1, 3, -2}, {5, -5, 3}, {1, 4_100, 1}, {-3, -3, 7}
            });
            assertBindingsMatchLegacy("SELECT * FROM generate_series($1::long, $2::long)", new long[][]{{1, 3}, {3, 1}, {1, 2_049}});
            assertBindingsMatchLegacy("SELECT * FROM generate_series($1::timestamp, $2::timestamp, $3::long)", new long[][]{
                    {0, 10, 3}, {10, 0, 3}, {0, 5_000, 2}, {0, 5, -2}
            });
            // untyped bind variables take the DOUBLE series
            assertBindingsMatchLegacy("SELECT * FROM generate_series($1, $2, $3)", new long[][]{{1, 3, 1}, {3, 1, 1}, {0, 3_000, 1}});
            assertBindingsMatchLegacy("SELECT * FROM generate_series($1, $2)", new long[][]{{1, 3}, {3, 1}});

            assertReusedFactoryFailures("SELECT * FROM generate_series($1::long, $2::long, $3::long)",
                    () -> {
                        bindVariableService.setLong(0, 1);
                        bindVariableService.setLong(1, 3);
                        bindVariableService.setLong(2, 0);
                    },
                    "step cannot be zero",
                    () -> bindVariableService.setLong(2, 2),
                    "generate_series\n1\n3\n"
            );
            assertReusedFactoryFailures("SELECT * FROM generate_series($1, $2, $3)",
                    () -> {
                        bindVariableService.setDouble(0, 0.0);
                        bindVariableService.setDouble(1, 1.0);
                        bindVariableService.setDouble(2, 0.0);
                    },
                    "step cannot be zero",
                    () -> bindVariableService.setDouble(2, 0.5),
                    "generate_series\n0.0\n0.5\n1.0\n"
            );
            for (String step : new String[]{"1x", "0d", "", null}) {
                assertReusedFactoryFailures("SELECT * FROM generate_series('2024-01-31'::timestamp, '2024-06-01'::timestamp, $1)",
                        () -> bindVariableService.setStr(0, step),
                        step == null ? "null step" : step.isEmpty() ? "empty step" : step.equals("0d") ? "step cannot be zero" : "invalid period [period=1x]",
                        () -> bindVariableService.setStr(0, "1M"),
                        """
                                generate_series
                                2024-01-31T00:00:00.000000Z
                                2024-02-29T00:00:00.000000Z
                                2024-03-29T00:00:00.000000Z
                                2024-04-29T00:00:00.000000Z
                                2024-05-29T00:00:00.000000Z
                                """
                );
            }

            // the step changes between a period of constant width and a calendar one
            final String periods = "SELECT * FROM generate_series('2024-01-31'::timestamp, '2024-06-01'::timestamp, $1)";
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(periods)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (String step : new String[]{"1d", "1M", "-1M", "-7d", "1y", "3h"}) {
                    bindVariableService.setStr(0, step);
                    final StringSink expected = new StringSink();
                    printSql(periods, expected);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testGroupByReadsTimestampValueOnlyForWinningUuidScores() throws Exception {
        // one driver reads the value of a winning score alone, so no row that loses fails the query; the partial state of
        // each of several drivers also reads the value of that driver's first row, so the statement returns the same rows
        // or raises the error of such a row, and nothing else
        runParallel(4, (db, compiler, context) -> {
            db.execute("CREATE TABLE timestamp_values AS (SELECT x id, (x % 4)::INT k,"
                    + " CASE WHEN x <= 4 THEN '1970-01-02T00:00:00.000000Z' ELSE 'invalid' END s,"
                    + " CASE WHEN x <= 4 THEN '1970-01-02T00:00:00.000000Z' ELSE 'invalid' END::VARCHAR vs,"
                    + " CASE WHEN x <= 4 THEN '1970-01-02T00:00:00.000000Z' ELSE 'invalid' END::SYMBOL sy,"
                    + " 'f00dcafe-0000-0000-0000-000000000001'::UUID u,"
                    + " CASE WHEN x=128 THEN 'f00dcafe-0000-0000-0000-000000000002' ELSE 'f00dcafe-0000-0000-0000-000000000001' END::UUID hi,"
                    + " CASE WHEN x=128 THEN 'f00dcafe-0000-0000-0000-000000000000' ELSE 'f00dcafe-0000-0000-0000-000000000001' END::UUID lo,"
                    + " (x*1_000_000)::TIMESTAMP ts FROM long_sequence(32_768)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String stamp = "stamp\n1970-01-02T00:00:00.000000000Z\n";
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(db, context)) {
                for (String call : new String[]{"arg_min", "arg_max"}) {
                    for (String value : new String[]{"s", "vs", "sy"}) {
                        for (boolean isKeyed : new boolean[]{false, true}) {
                            final String sql = "SELECT " + (isKeyed ? "k, " : "") + call + "(" + value + ",u) stamp FROM timestamp_values"
                                    + " WHERE id % 7 <> 0" + (isKeyed ? " GROUP BY k ORDER BY k" : "");
                            final String expected = fuzzFixRows(compiler, serial, sql, QueryEngine.LEGACY);
                            TestUtils.assertContains(expected, "1970-01-02T00:00:00.000000000Z");
                            TestUtils.assertEquals(sql, expected, fuzzFixRows(compiler, serial, sql, QueryEngine.BATCH));
                            final String actual = fuzzFixRows(compiler, context, sql, QueryEngine.BATCH);
                            if (!actual.contains("error: inconvertible value: `invalid` [")) {
                                TestUtils.assertEquals(sql, expected, actual);
                            }
                        }
                    }
                    final String sql = "SELECT " + call + "(s," + ("arg_max".equals(call) ? "hi" : "lo") + ") stamp FROM timestamp_values WHERE id <> :skip";
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        serial.setQueryEngine(mode);
                        serial.getBindVariableService().setLong("skip", -1);
                        try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory()) {
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> printFactoryRows(factory, serial));
                            TestUtils.assertContains(error.getFlyweightMessage(), "invalid");
                            serial.getBindVariableService().setLong("skip", 128);
                            TestUtils.assertEquals(sql, stamp, printFactoryRows(factory, serial));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testGroupingSetsCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String sql = "SELECT a_long, a_int, count() c, string_agg(a_varchar, ',') s FROM all_types GROUP BY CUBE(a_long, a_int)";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while aggregating");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                long rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.fail("expected cancellation while emitting");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertEquals(2_047, rowCount);
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String expected;
                try (RecordCursorFactory legacy = select(sql)) {
                    expected = printSorted(legacy, true);
                }
                TestUtils.assertEquals(expected, printSorted(factory, true));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testGroupingSetsColumnAddedAfterDataAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE t ADD COLUMN d DOUBLE");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-02T01:00:00.000000Z', 3, 'v3', 'x', 3.5),
                    ('2024-01-03T00:00:00.000000Z', 4, 'v4', 'x', 4.5),
                    ('2024-01-03T01:00:00.000000Z', 5, NULL, NULL, NULL)
                    """);
            final String sql = "SELECT s, v, count() c, sum(d) sd, sum(a) sa, grouping_id(s, v) g FROM t GROUP BY ROLLUP(s, v)";
            final String expected = """
                    s\tv\tc\tsd\tsa\tg
                    \t\t3\tnull\t8\t0
                    x\tv3\t1\t3.5\t3\t0
                    x\tv4\t1\t4.5\t4\t0
                    \t\t3\tnull\t8\t1
                    x\t\t2\t8.0\t7\t1
                    \t\t5\t8.0\t15\t3
                    """;
            assertBatchUnordered(sql, expected);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertParquetPartitions("t", 2);
            assertBatchUnordered(sql, expected);
            assertBatchMatchesLegacyBySet("SELECT v, d, first(s) f, last(a) l, grouping_id(v, d) g FROM t GROUP BY CUBE(v, d)", 4);
        });
    }

    @Test
    public void testGroupingSetsEmptyInputAndSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            final String rollup = "SELECT s, v, count() c, sum(a) sa, first(v) fv, grouping_id(s, v) g FROM t";
            final String total = "s\tv\tc\tsa\tfv\tg\n\t\t0\tnull\t\t3\n";
            assertBatch(rollup + " GROUP BY ROLLUP(s, v)", total, null);
            assertBatch(rollup + " GROUP BY CUBE(s, v)", total, null);
            assertBatch(rollup + " GROUP BY GROUPING SETS ((s), (), (v))", total, null);
            assertBatch("SELECT count() c, sum(a) sa FROM t GROUP BY GROUPING SETS ((), ())", "c\tsa\n0\tnull\n0\tnull\n", null);
            assertBatch("SELECT s, v, count() c FROM t GROUP BY s, ROLLUP(v)", "s\tv\tc\n", null);
            assertBatch("SELECT a % 2 k, s, count() c FROM t GROUP BY a % 2, ROLLUP(s)", "k\ts\tc\n", null);
            assertBatch("SELECT ts, s, count() c FROM t SAMPLE BY 1d ROLLUP(s)", "ts\ts\tc\n", "ts");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 7, 'x', 'p')");
            assertBatch(rollup + " WHERE a > 7 GROUP BY ROLLUP(s, v)", total, null);
            assertBatch(rollup + " GROUP BY ROLLUP(s, v)", """
                    s\tv\tc\tsa\tfv\tg
                    x\tp\t1\t7\tp\t0
                    x\t\t1\t7\tp\t1
                    \t\t1\t7\tp\t3
                    """, null);
            assertBatch("SELECT count() c, sum(a) sa FROM t GROUP BY GROUPING SETS ((), ())", "c\tsa\n1\t7\n1\t7\n", null);
            assertBatch("SELECT a % 2 k, s, count() c, grouping(s) g FROM t GROUP BY a % 2, ROLLUP(s)", "k\ts\tc\tg\n1\tx\t1\t0\n1\t\t1\t1\n", null);
        });
    }

    @Test
    public void testGroupingSetsFunctionsOfEveryFamilyMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String aggregates = """
                    count() c, count(a_int) c_int, count(a_varchar) c_varchar, count(a_symbol) c_symbol,
                    sum(a_int) s_int, sum(a_long) s_long, sum(a_double) s_double, sum(a_float) s_float,
                    sum(a_decimal64) s_decimal64, sum(a_decimal128) s_decimal128, sum(a_long256) s_long256,
                    avg(a_int) av_int, avg(a_double) av_double, avg(a_decimal32) av_decimal32,
                    min(a_int) mi_int, max(a_long) ma_long, min(a_double) mi_double, max(a_float) ma_float,
                    min(a_varchar) mi_varchar, max(a_string) ma_string, min(a_date) mi_date, max(ts) ma_ts,
                    min(a_char) mi_char, max(a_ipv4) ma_ipv4, max(a_decimal256) ma_decimal256,
                    first(a_int) f_int, last(a_int) l_int, first(a_varchar) f_varchar, last(a_string) l_string,
                    first(a_uuid) f_uuid, last(a_long256) l_long256, first(a_geobyte) f_geobyte, last(a_geolong) l_geolong,
                    first(a_array) f_array, first(a_symbol) f_symbol, last(a_symbol) l_symbol, first(a_decimal256) f_decimal256,
                    last(a_boolean) l_boolean, first(a_byte) f_byte, last(a_short) l_short, first(a_ipv4) f_ipv4,
                    first_not_null(a_int) fnn_int, last_not_null(a_varchar) lnn_varchar, first_not_null(a_symbol) fnn_symbol,
                    count_distinct(a_int) cd_int, count_distinct(a_long) cd_long, count_distinct(a_varchar) cd_varchar,
                    count_distinct(a_string) cd_string, count_distinct(a_uuid) cd_uuid, count_distinct(a_ipv4) cd_ipv4,
                    count_distinct(a_long256) cd_long256, count_distinct(a_symbol) cd_symbol,
                    string_agg(a_varchar, ',') sa_varchar, string_distinct_agg(a_string, ',') sda,
                    ksum(a_double) ks, nsum(a_double) ns, stddev(a_double) sd, variance(a_double) var,
                    bit_and(a_long) ba, bit_or(a_int) bo, bit_xor(a_byte) bx, bool_and(a_boolean) band, bool_or(a_boolean) bor,
                    mode(a_symbol) mo_symbol, mode(a_long) mo_long, approx_percentile(a_double, 0.5) ap,
                    approx_count_distinct(a_long) acd, corr(a_double, a_float) co, covar_samp(a_double, a_float) cov,
                    arg_max(a_varchar, a_double) am, weighted_avg(a_double, a_float) wa,
                    geomean(a_double) gm, percentile_cont(a_double, 0.5) pc, twap(a_double, ts) tw, vwap(a_double, a_float) vw,
                    array_elem_sum(a_array) aes, isOrdered(a_long) io
                    """;
            assertBatchSumsMatchLegacy("SELECT a_boolean, a_symbol, grouping_id(a_boolean, a_symbol) g, grouping(a_symbol) gs, "
                    + aggregates + " FROM all_types GROUP BY CUBE(a_boolean, a_symbol)", text -> sortedRuns(text, 2));
            assertBatchMatchesLegacyBySet("SELECT a_geobyte, grouping(a_geobyte) g, array_agg(a_double) aa, string_agg(a_string, ';') sa_string FROM all_types WHERE a_int > 900 GROUP BY ROLLUP(a_geobyte)", 1);
            assertBatchMatchesLegacyBySet("SELECT a_boolean, grouping(a_boolean) g, first(a_int::symbol) f, last(a_long::symbol) l, mode(a_short::symbol) m FROM all_types GROUP BY ROLLUP(a_boolean)", 1);
            // a row draws its values once for all sets, where legacy draws them for each set: the rows are legacy's over a
            // table of the values that it draws row by row
            final String drawing = "SELECT a_boolean, grouping(a_boolean) g, sum($s) s, first($f) f FROM $t GROUP BY ROLLUP(a_boolean)";
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                rnd.reset(42, 7);
                execute("CREATE TABLE drawn AS (SELECT a_boolean, rnd_int(0, 9, 0) s, rnd_int(0, 9, 0) f FROM all_types)");
                final String expected = printRows(compiler, sqlExecutionContext, drawing.replace("$s", "s").replace("$f", "f").replace("$t", "drawn"), QueryEngine.LEGACY);
                rnd.reset(42, 7);
                final String actual = printRows(compiler, sqlExecutionContext, drawing.replace("$s", "rnd_int(0, 9, 0)").replace("$f", "rnd_int(0, 9, 0)").replace("$t", "all_types"), QueryEngine.BATCH);
                TestUtils.assertEquals(sortedRuns(expected, 1), sortedRuns(actual, 1));
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testGroupingSetsKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String key : new String[]{
                    "a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date",
                    "a_double", "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                    "a_string", "a_varchar", "a_binary", "a_symbol", "a_array", "ts"
            }) {
                assertBatchMatchesLegacyBySet("SELECT " + key + ", grouping(" + key + ") g, count() c, sum(a_int) s, last(a_varchar) l FROM all_types GROUP BY ROLLUP(" + key + ")", 1);
            }
            final String narrow = "a_boolean, a_byte, a_short, a_char, a_ipv4, a_geobyte, a_decimal8, a_symbol";
            assertBatchMatchesLegacyBySet("SELECT " + narrow + ", grouping_id(" + narrow + ") g, count() c FROM all_types GROUP BY ROLLUP(" + narrow + ")", 8);
            assertBatchMatchesLegacyBySet("SELECT a_string, a_varchar, a_uuid, grouping_id(a_string, a_varchar, a_uuid) g, count() c FROM all_types GROUP BY CUBE(a_string, a_varchar, a_uuid)", 3);
            assertBatchMatchesLegacyBySet("SELECT a_long256, a_decimal256, a_array, a_binary, grouping_id(a_long256, a_decimal256, a_array, a_binary) g, count() c FROM all_types GROUP BY CUBE(a_long256, a_decimal256, a_array, a_binary)", 4);
            assertBatchMatchesLegacyBySet("SELECT a_int % 7 k, a_symbol, grouping(a_symbol) g, count() c FROM all_types GROUP BY a_int % 7, ROLLUP(a_symbol)", 2);
            assertBatchMatchesLegacyBySet("SELECT a_varchar || 'x' k, a_int, a_boolean, grouping_id(a_int, a_boolean) g, count() c FROM all_types GROUP BY a_varchar || 'x', CUBE(a_int, a_boolean)", 3);
            // a computed key reads the column that another key rolls up as it is
            assertBatchMatchesLegacyBySet("SELECT a_int % 7 k, a_int, grouping(a_int) g, count() c FROM all_types GROUP BY a_int % 7, ROLLUP(a_int)", 2);
        });
    }

    @Test
    public void testGroupingSetsNullKeysAndRolledUpNulls() throws Exception {
        assertMemoryLeak(() -> {
            // The data and the expected rows of the sqllogictest grouping_sets.test, which DuckDB and PostgreSQL agree on.
            execute("CREATE TABLE gs_sales (region VARCHAR, product SYMBOL, yr INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO gs_sales VALUES
                    ('EU', 'apple', 2023, 10, '2024-01-01T01:00:00.000000Z'),
                    ('EU', 'pear', 2023, 5, '2024-01-01T02:00:00.000000Z'),
                    ('EU', 'apple', 2024, 7, '2024-01-02T01:00:00.000000Z'),
                    ('US', 'apple', 2023, 3, '2024-01-02T02:00:00.000000Z'),
                    ('US', 'plum', NULL, 8, '2024-01-02T03:00:00.000000Z'),
                    ('US', 'plum', 2024, NULL, '2024-01-03T01:00:00.000000Z'),
                    (NULL, 'pear', 2024, 4, '2024-01-03T02:00:00.000000Z'),
                    (NULL, NULL, 2023, 6, '2024-01-03T03:00:00.000000Z'),
                    ('EU', 'pear', 2024, 2, '2024-01-03T04:00:00.000000Z')
                    """);
            assertBatchUnordered(
                    "SELECT region, product, grouping(region) gr, grouping(product) gp, grouping_id(region, product) g, sum(qty) s FROM gs_sales GROUP BY CUBE(region, product)",
                    """
                            region\tproduct\tgr\tgp\tg\ts
                            EU\t\t0\t1\t1\t24
                            EU\tapple\t0\t0\t0\t17
                            EU\tpear\t0\t0\t0\t7
                            \t\t0\t0\t0\t6
                            \t\t0\t1\t1\t10
                            \t\t1\t0\t2\t6
                            \t\t1\t1\t3\t45
                            \tapple\t1\t0\t2\t20
                            \tpear\t0\t0\t0\t4
                            \tpear\t1\t0\t2\t11
                            \tplum\t1\t0\t2\t8
                            US\t\t0\t1\t1\t11
                            US\tapple\t0\t0\t0\t3
                            US\tplum\t0\t0\t0\t8
                            """
            );
            assertBatchUnordered(
                    "SELECT yr, grouping(yr) g, count() c FROM gs_sales GROUP BY ROLLUP(yr)",
                    "yr\tg\tc\n2023\t0\t4\n2024\t0\t4\nnull\t0\t1\nnull\t1\t9\n"
            );
            assertBatchUnordered(
                    "SELECT region, count() c, count(qty) cq, sum(qty) s, min(qty) mi, max(qty) ma FROM gs_sales GROUP BY ROLLUP(region)",
                    "region\tc\tcq\ts\tmi\tma\nEU\t4\t4\t24\t2\t10\n\t2\t2\t10\t4\t6\n\t9\t8\t45\t2\t10\nUS\t3\t2\t11\t3\t8\n"
            );
            assertBatchUnordered(
                    "SELECT region, count() c FROM gs_sales GROUP BY GROUPING SETS ((region), (region))",
                    "region\tc\nEU\t4\nEU\t4\n\t2\n\t2\nUS\t3\nUS\t3\n"
            );
        });
    }

    @Test
    public void testGroupingSetsOverAndUnderOtherOperators() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            execute("CREATE TABLE u AS (SELECT rnd_symbol(5, 1, 4, 0) s, rnd_varchar('fruit', 'stone', NULL) kind FROM long_sequence(30))");
            for (String[] query : new String[][]{
                    {"SELECT a_symbol, a_boolean, count() c, grouping_id(a_symbol, a_boolean) g FROM all_types WHERE a_int > 0 GROUP BY ROLLUP(a_symbol, a_boolean)", "3"},
                    {"SELECT a_symbol, sum(a_long) s, grouping(a_symbol) g FROM all_types WHERE ts IN '2024-01-02' GROUP BY ROLLUP(a_symbol)", "2"},
                    {"SELECT k, a_boolean, sum(x) s, count() c, grouping_id(k, a_boolean) g FROM (SELECT a_int % 3 k, a_boolean, a_long * 2 x FROM all_types) GROUP BY CUBE(k, a_boolean)", "4"},
                    {"SELECT t.a_symbol, u.kind, count() c, grouping_id(t.a_symbol, u.kind) g FROM all_types t JOIN u ON t.a_symbol = u.s GROUP BY ROLLUP(t.a_symbol, u.kind)", "3"},
                    {"SELECT k, count() c, grouping(k) g FROM (SELECT a_symbol k FROM all_types WHERE a_int > 0 UNION ALL SELECT a_varchar k FROM all_types WHERE a_int < 0) GROUP BY ROLLUP(k)", "2"},
                    {"SELECT * FROM (SELECT a_symbol, a_boolean, count() c, grouping_id(a_symbol, a_boolean) g FROM all_types GROUP BY CUBE(a_symbol, a_boolean)) WHERE g = 2 OR a_symbol IS NULL", "3"},
                    {"SELECT a_symbol, g, c, rank() OVER (ORDER BY c DESC) r FROM (SELECT a_symbol, count() c, grouping(a_symbol) g FROM all_types GROUP BY ROLLUP(a_symbol))", "1"},
                    {"WITH r AS (SELECT a_symbol, sum(a_long) s, grouping(a_symbol) g FROM all_types GROUP BY ROLLUP(a_symbol)) SELECT * FROM r WHERE s > 0", "2"},
                    {"SELECT a_symbol, max(a_int) + 1 m, count() * 2 c2, grouping(a_symbol) g FROM all_types GROUP BY ROLLUP(a_symbol)", "3"}
            }) {
                assertBatchMatchesLegacyBySet(query[0], Integer.parseInt(query[1]));
            }
            final String ordered = "SELECT a_symbol, a_boolean, count() c FROM all_types GROUP BY CUBE(a_symbol, a_boolean) ORDER BY a_symbol, a_boolean, grouping_id(a_symbol, a_boolean)";
            assertBatchMatchesLegacy(ordered, null);
            assertBatchMatchesLegacy(ordered + " LIMIT 5", null);
            assertBatchMatchesLegacy(ordered + " LIMIT -5", null);
            assertBatchMatchesLegacy(ordered + " LIMIT 3, 7", null);
            for (String sql : new String[]{
                    "SELECT x.a_symbol, x.c, y.c c2 FROM (SELECT a_symbol, count() c FROM all_types GROUP BY ROLLUP(a_symbol)) x JOIN (SELECT a_symbol, count() c FROM all_types WHERE a_int > 0 GROUP BY ROLLUP(a_symbol)) y ON x.a_symbol = y.a_symbol",
                    "SELECT a_symbol k, count() c FROM all_types GROUP BY ROLLUP(a_symbol) UNION SELECT a_symbol, count() FROM all_types WHERE a_int > 0 GROUP BY ROLLUP(a_symbol)",
                    "SELECT a_symbol k, count() c FROM all_types GROUP BY ROLLUP(a_symbol) EXCEPT SELECT a_symbol, count() FROM all_types WHERE a_int > 0 GROUP BY ROLLUP(a_symbol)",
                    "SELECT a_boolean k FROM all_types GROUP BY ROLLUP(a_boolean) INTERSECT SELECT a_boolean FROM all_types WHERE a_int > 0 GROUP BY CUBE(a_boolean)",
                    "SELECT DISTINCT a_boolean FROM (SELECT a_boolean, a_symbol FROM all_types GROUP BY ROLLUP(a_boolean, a_symbol))",
                    "SELECT c, count() n FROM (SELECT a_symbol, a_boolean, count() c FROM all_types GROUP BY CUBE(a_symbol, a_boolean))"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
            }
        });
    }

    @Test
    public void testGroupingSetsParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(10_000, "DAY"), context);
            // threads put the groups of the sets out in any order
            for (String query : new String[]{
                    "SELECT a_symbol, a_boolean, grouping_id(a_symbol, a_boolean) g, count() c, sum(a_long) s, first(a_varchar) f, last(a_int) l FROM all_types WHERE a_int > 0 GROUP BY CUBE(a_symbol, a_boolean)",
                    "SELECT a_long, grouping(a_long) g, count() c, string_agg(a_varchar, ',') sa FROM all_types GROUP BY ROLLUP(a_long)",
                    "SELECT a_int % 5 k, a_short, grouping(a_short) g, count() c FROM all_types GROUP BY a_int % 5, ROLLUP(a_short)"
            }) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.LEGACY);
                final String expected;
                try (RecordCursorFactory legacy = compiler.compile(query, context).getRecordCursorFactory()) {
                    expected = print(legacy, context);
                }
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = compiler.compile(query, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(query, sortedRows(expected), sortedRows(print(batch, context)));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            assertParallelMatchesLegacy(compiler, context, "SELECT a_symbol, a_boolean, count() c FROM all_types GROUP BY CUBE(a_symbol, a_boolean) ORDER BY a_symbol, a_boolean, grouping_id(a_symbol, a_boolean)");
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT ts, a_symbol, count() c, grouping(a_symbol) g FROM all_types SAMPLE BY 1h ROLLUP(a_symbol)) ORDER BY ts, a_symbol, g");
        });
    }

    @Test
    public void testGroupingSetsPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a % 2 k, s, count(), grouping_id(s) g FROM t GROUP BY k, ROLLUP(s)", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [a % 2 AS k, s]
                          grouping sets: [(k, s), (k)]
                          values: [count(), grouping_id(s) AS g]
                    """);
            assertExplain("SELECT a, s, count() c FROM t WHERE a > 0 GROUP BY CUBE(a, s)", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [a, s]
                          grouping sets: [(a, s), (a), (s), ()]
                          values: [count() AS c]
                      1 - filter: a > 0
                          read after filter: s
                    """);
            assertExplain("SELECT count() FROM t GROUP BY GROUPING SETS ((), ())", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - grouping sets: [(), ()]
                          values: [count()]
                    """);
            assertExplain("SELECT ts, s, sum(a) sa, grouping(s) g FROM t SAMPLE BY 1h ROLLUP(s) FILL(NULL)", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |  1 | └─Fill           |       |       1 |
                    |  2 |   └─Group By     |       |       1 |
                    |  3 |     └─Table Scan | t     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [ts, s, sa, g]
                      1 - stride: 1h
                          fill: [NULL]
                      2 - keys: [s, timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                          grouping sets: [(s, ts), (ts)]
                          values: [sum(a) AS sa, grouping(s) AS g, grouping_id(s) AS grouping_set_fill_key]
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testGroupingSetsReusesFactoryWithBindVariablesAndNewData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 'x'),
                    ('2024-01-01T01:00:00.000000Z', 2, 'y'),
                    ('2024-01-02T00:00:00.000000Z', 3, 'x'),
                    ('2024-01-02T01:00:00.000000Z', 4, 'y'),
                    ('2024-01-03T00:00:00.000000Z', 5, 'x')
                    """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            bindVariableService.setInt(1, 2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s, sum(a * $1) sa, count() c, grouping(s) g FROM t WHERE a >= $2 GROUP BY ROLLUP(s)")) {
                TestUtils.assertEquals(sortedRows("s\tsa\tc\tg\nx\t80\t2\t0\ny\t60\t2\t0\n\t140\t4\t1\n"), printSorted(factory, false));
                bindVariableService.setInt(0, -1);
                bindVariableService.setInt(1, 4);
                TestUtils.assertEquals(sortedRows("s\tsa\tc\tg\nx\t-5\t1\t0\ny\t-4\t1\t0\n\t-9\t2\t1\n"), printSorted(factory, false));
                execute("INSERT INTO t VALUES ('2024-01-04T00:00:00.000000Z', 6, 'z')");
                TestUtils.assertEquals(sortedRows("s\tsa\tc\tg\nx\t-5\t1\t0\ny\t-4\t1\t0\nz\t-6\t1\t0\n\t-15\t3\t1\n"), printSorted(factory, false));
                execute("TRUNCATE TABLE t");
                TestUtils.assertEquals("s\tsa\tc\tg\n\tnull\t0\t1\n", printSorted(factory, false));
                execute("ALTER TABLE t ADD COLUMN b INT");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "expectedMetadataVersion=0, actualMetadataVersion=1");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIndexScanBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            for (String sql : new String[]{
                    "SELECT * FROM bt WHERE sym = $1",
                    "SELECT * FROM pt WHERE sym IN ($1, $2) AND ts IN '2024-01-04' ORDER BY sym DESC, ts",
                    "SELECT * FROM bc WHERE sym != $1 AND v % 2 = 0",
                    "SELECT * FROM pc WHERE sym NOT IN ($1, $2)"
            }) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "AA");
                bindVariableService.setStr(1, "C");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    for (String[] values : new String[][]{{"AA", "C"}, {"Z", "Q"}, {null, "AB"}, {"C", null}, {"Q", "Q"}}) {
                        bindVariableService.setStr(0, values[0]);
                        bindVariableService.setStr(1, values[1]);
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        assertFactory(expected, factory);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testIndexScanReusesCountedMatchesInOpenFrame() throws Exception {
        // IndexScan.countRows counts matches per frame/partition before openFrame runs; openFrame must reuse
        // those counts instead of probing the posting or bitmap index a second time.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tp (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX TYPE POSTING INCLUDE (price, ts),
                        price DOUBLE,
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO tp
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 43_200_000)::TIMESTAMP,
                        CASE
                            WHEN x < 2_000 THEN 'empty_day'
                            WHEN x % 100 = 7 THEN 'p1'
                            WHEN x % 100 = 11 THEN 'p2'
                            WHEN x % 100 = 13 THEN 'p3'
                            ELSE 's' || x % 97
                        END,
                        x * 1.5,
                        x::INT
                    FROM long_sequence(10_000)""");
            execute("""
                    CREATE TABLE tb (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 4096 INDEX,
                        id INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO tb
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 43_200_000)::TIMESTAMP,
                        CASE
                            WHEN x < 2_000 THEN 'empty_day'
                            WHEN x % 100 = 7 THEN 'p1'
                            WHEN x % 100 = 11 THEN 'p2'
                            WHEN x % 100 = 13 THEN 'p3'
                            ELSE 's' || x % 97
                        END,
                        x::INT
                    FROM long_sequence(10_000)""");

            // 1. Posting index: brief LIMIT 5 with 3 keys (not covered: selects id) counts 3 keys once, not twice.
            final String in3Limit5 = "SELECT id FROM tp WHERE sym IN ('p1', 'p2', 'p3') LIMIT 5";
            assertBatchMatchesLegacy(in3Limit5);
            // 2. Posting index: single key LIMIT 5 forward and backward.
            final String singleLimit5 = "SELECT id FROM tp WHERE sym = 'p1' LIMIT 5";
            final String descLimit5 = "SELECT ts, id FROM tp WHERE sym = 'p1' ORDER BY ts DESC LIMIT 5";
            assertBatchMatchesLegacy(singleLimit5);
            assertBatchMatchesLegacy(descLimit5);
            // 3. Posting index: full scan across 5 partitions where partition 0 has 0 matches (skipped cleanly).
            final String postingAll = "SELECT id FROM tp WHERE sym IN ('p1', 'p2', 'p3')";
            assertBatchMatchesLegacy(postingAll);
            // 4. Posting index: key order with multiple keys.
            final String postingKeyOrder = "SELECT sym, id FROM tp WHERE sym IN ('p1', 'p2', 'p3') ORDER BY sym";
            assertBatchMatchesLegacy(postingKeyOrder);
            // 5. Bitmap index: brief LIMIT 5 and full scan across 5 partitions (incl. empty partition 0).
            final String bitmapIn3Limit5 = "SELECT id FROM tb WHERE sym IN ('p1', 'p2', 'p3') LIMIT 5";
            final String bitmapAll = "SELECT id FROM tb WHERE sym IN ('p1', 'p2', 'p3')";
            assertBatchMatchesLegacy(bitmapIn3Limit5);
            assertBatchMatchesLegacy(bitmapAll);

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Brief LIMIT 5 where frame 0 has 0 matches (day 5 has 1 non-matching row): countRows counts 3 keys on
                // frame 0, openFrame reuses the 0-match cache without recounting, then counts frame 1 once -> 6 (not 9).
                final String descIn3Limit5 = "SELECT ts, id FROM tp WHERE sym IN ('p1', 'p2', 'p3') ORDER BY ts DESC LIMIT 5";
                try (RecordCursorFactory factory = select(descIn3Limit5)) {
                    for (int run = 0; run < 2; run++) {
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                cursor.getRecord().getInt(1);
                                rows++;
                            }
                            Assert.assertEquals(5, rows);
                            evidence = metrics.metrics();
                        }
                        Assert.assertEquals("run " + run, 6, evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                    }
                }
                // Brief LIMIT 5 where frame 0 has matches: countRows counts 3 keys, openFrame recounts 0 -> 3 (not 6).
                final String in3MatchedLimit5 = "SELECT id FROM tp WHERE ts >= '2024-01-02' AND sym IN ('p1', 'p2', 'p3') LIMIT 5";
                try (RecordCursorFactory factory = select(in3MatchedLimit5)) {
                    for (int run = 0; run < 2; run++) {
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                cursor.getRecord().getInt(0);
                                rows++;
                            }
                            Assert.assertEquals(5, rows);
                            evidence = metrics.metrics();
                        }
                        Assert.assertEquals("run " + run, 3, evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                    }
                }
                // Full scan over 6 single-frame partitions x 3 keys: countRows counts 18, openFrame recounts 0 -> 18 (not 36).
                try (RecordCursorFactory factory = select(postingAll)) {
                    final PlanAnalysis evidence;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                        evidence = metrics.metrics();
                    }
                    Assert.assertEquals(18, evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                }
                // Bitmap full scan over 6 partitions x 3 keys: countRows counts 18, openFrame recounts 0 -> 18 (not 36).
                try (RecordCursorFactory factory = select(bitmapAll)) {
                    final PlanAnalysis evidence;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                        evidence = metrics.metrics();
                    }
                    Assert.assertEquals(18, evidence.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                }
                // Reused factory after table grows must not use stale cached counts.
                try (RecordCursorFactory factory = select("SELECT id FROM tp WHERE sym = 'p1' AND ts IN '2024-01-01'")) {
                    final PlanAnalysis first;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                        first = metrics.metrics();
                    }
                    Assert.assertEquals(1, first.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                    execute("INSERT INTO tp VALUES ('2024-01-01T23:59:00.000000Z', 'p1', 9.0, 999_999)");
                    final PlanAnalysis second;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(999_999, cursor.getRecord().getInt(0));
                        Assert.assertFalse(cursor.hasNext());
                        second = metrics.metrics();
                    }
                    Assert.assertEquals(1, second.getMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIntegerCountsOfFewKeysAfterManyInAReopenedCursor() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_reopen AS (
                        SELECT 0 phase, (x * 2654435761L % 4294967296L - 2147483648L)::INT k,
                               timestamp_sequence(0, 1) ts
                        FROM long_sequence(65536)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("count_reopen"), "append narrow key set")) {
                for (int i = 0; i < 65536; i++) {
                    final TableWriter.Row row = writer.newRow(65536L + i);
                    row.putInt(0, 1);
                    row.putInt(1, i % 64 * 512);
                    row.append();
                }
                writer.commit();
            }
            final String sql = "SELECT k, count(*) FROM count_reopen WHERE phase = :phase";
            context.getBindVariableService().setInt("phase", 0);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                    try (RecordCursor input = counts.getCursor(context)) {
                        int rows = 0;
                        while (input.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(65536, rows);
                    }
                    context.getBindVariableService().setInt("phase", 1);
                    serial.getBindVariableService().setInt("phase", 1);
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testIntervalArgumentOfPreparedCallKeepsNanosecondDayEnd() throws Exception {
        assertMemoryLeak(() -> {
            // 2024-01-01T12:00:00Z
            setCurrentMicros(1_704_110_400_000_000L);
            try {
                // today() of a TIMESTAMP_NS operand ends at the day's last nanosecond, not at its last microsecond
                for (String ts : new String[]{"'2024-01-01T23:59:59.999999500Z'::timestamp_ns", "'2024-01-01T23:59:59.999999999Z'::timestamp_ns",
                        "'2024-01-01T00:00:00.000000000Z'::timestamp_ns"}) {
                    final String sql = "SELECT x FROM long_sequence(CASE WHEN " + ts + " IN today() THEN 2 ELSE 1 END)";
                    assertBatch(sql, "x\n1\n2\n", null);
                    assertBatchMatchesLegacy(sql);
                }
                final String outside = "SELECT x FROM long_sequence(CASE WHEN '2024-01-02T00:00:00.000000000Z'::timestamp_ns IN today() THEN 2 ELSE 1 END)";
                assertBatch(outside, "x\n1\n", null);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testIntervalArgumentOfPreparedCallUsesItsTimestampUnit() throws Exception {
        assertMemoryLeak(() -> {
            for (String now : new String[]{"now()", "now_ns()"}) {
                final String sql = "SELECT x FROM long_sequence(CASE WHEN " + now + " IN today() THEN 2 ELSE 1 END)";
                assertBatch(sql, "x\n1\n2\n", null);
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testLargeScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            assertBatchMatchesLegacy("SELECT * FROM all_types", "ts");
            assertBatchMatchesLegacy("SELECT a_int, a_varchar, a_symbol, ts FROM all_types WHERE a_int > 500 OR a_varchar IS NULL", "ts");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatchMatchesLegacy("SELECT * FROM all_types WHERE a_boolean", "ts");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLoweringBindsVariablesWithoutConstructingOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            createLoweringTables();
            // legacy constructs each of the two calls once, at generation; batch lowers both
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                TestConstructionCounterFunctionFactory.reset();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    bindVariableService.clear();
                    bindVariableService.setLong(0, 2);
                    try (RecordCursorFactory factory = select("SELECT x, test_constructions(x) + $1 v FROM t WHERE test_constructions(x) > $1")) {
                        TestUtils.assertEquals("x\tv\n3\t5\n4\t6\n5\t7\n", print(factory));
                        bindVariableService.setLong(0, 4);
                        TestUtils.assertEquals("x\tv\n5\t9\n", print(factory));
                        bindVariableService.setLong(0, Numbers.LONG_NULL);
                        TestUtils.assertEquals("x\tv\n", print(factory));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(queryEngine == QueryEngine.LEGACY ? 2 : 0, TestConstructionCounterFunctionFactory.constructions());
            }
        });
    }

    @Test
    public void testLoweringConstructsTableFunctionArgumentOnce() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestConstructionCounterFunctionFactory.reset();
                try (RecordCursorFactory factory = select("SELECT * FROM generate_series(1, test_constructions($1))")) {
                    TestUtils.assertEquals("generate_series\n1\n2\n3\n", print(factory));
                }
                Assert.assertEquals(1, TestConstructionCounterFunctionFactory.constructions());
                TestConstructionCounterFunctionFactory.reset();
                try (RecordCursorFactory factory = select("SELECT * FROM generate_series(1, test_constructions($1) + 1)")) {
                    TestUtils.assertEquals("generate_series\n1\n2\n3\n4\n", print(factory));
                }
                Assert.assertEquals(1, TestConstructionCounterFunctionFactory.constructions());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializeDeferredFilterResumesAtPendingPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int id from long_sequence(4))");
            final String sql = "select id, payload from (select id, rnd_bin(2,2,0) payload, test_latched_counter() keep from t)"
                    + " where keep and case when id=2 then test_latched_counter() else true end";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (count == 3) {
                        throw QueryPendingException.INSTANCE;
                    }
                    return true;
                }
            });
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertTrue(result.advanceRow());
                Assert.assertEquals(1, cursor.getRecord().getInt(0));
                Assert.assertThrows(QueryPendingException.class, result::ensureRows);
                for (int id = 2; id <= 4; id++) {
                    Assert.assertTrue(result.advanceRow());
                    Assert.assertEquals(id, cursor.getRecord().getInt(0));
                    Assert.assertEquals(2, cursor.getRecord().getBinLen(1));
                }
                Assert.assertFalse(result.ensureRows());
                Assert.assertEquals(6, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializeDeferredRangeResumesAtPendingColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x::int id, lpad(x::varchar,24,'0')::varchar v from long_sequence(7))");
            final String sql = "select id, v, test_latched_counter() a, case when id=4 then test_latched_counter() else true end b,"
                    + " rnd_bin(2,2,0) raw from t";
            final TableToken table = engine.verifyTableName("t");
            final AtomicBoolean fail = new AtomicBoolean();
            final AtomicInteger calls = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record record, int count) {
                    if (calls.incrementAndGet() == 4) {
                        if (fail.get()) {
                            throw CairoException.nonCritical().put("injected row failure");
                        }
                        throw QueryPendingException.INSTANCE;
                    }
                    return true;
                }
            });
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context, table).getRecordCursorFactory();
                     BatchView owned = new BatchView(factory.getMetadata().getColumnCount());
                     BatchRecord values = new BatchRecord()) {
                    final BatchCopier copier = new BatchCopier(factory.getMetadata());
                    for (int pass = 0; pass < 4; pass++) {
                        fail.set(pass == 3);
                        calls.set(0);
                        copier.clear(owned);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertTrue(result.ensureRows());
                            Assert.assertEquals(7, result.remaining());
                            Assert.assertEquals(0, calls.get());
                            if (fail.get()) {
                                // the value that fails is an error of its cell in the copy, which raises it when it is read
                                result.copyTo(copier, 1, 5, owned);
                                Assert.assertEquals(4, owned.getRowCount());
                                Assert.assertEquals(5, calls.get());
                                values.of(owned);
                                for (int i = 0; i < 4; i++) {
                                    values.setRow(i);
                                    Assert.assertEquals(2 + i, values.getInt(0));
                                    Assert.assertTrue(values.getBool(2));
                                    if (i != 2) {
                                        Assert.assertTrue(values.getBool(3));
                                    }
                                }
                                values.setRow(2);
                                final CairoException error = Assert.assertThrows(CairoException.class, () -> values.getBool(3));
                                TestUtils.assertContains(error.getFlyweightMessage(), "injected row failure");
                                continue;
                            }
                            Assert.assertThrows(QueryPendingException.class, () -> result.copyTo(copier, 1, 5, owned));
                            Assert.assertEquals(2, owned.getRowCount());
                            Assert.assertEquals(4, calls.get());
                            values.of(owned);
                            for (int i = 0; i < 2; i++) {
                                values.setRow(i);
                                Assert.assertEquals(1 + i, values.getUpdateRowId());
                                Assert.assertEquals(2 + i, values.getInt(0));
                                Assert.assertEquals(2 + i, Integer.parseInt(values.getVarcharA(1).toString()));
                            }
                            if (pass == 1 || pass == 2) {
                                result.copyTo(copier, pass == 1 ? 1 : 3, 5, owned);
                                Assert.assertEquals(4, owned.getRowCount());
                                Assert.assertEquals(6, calls.get());
                                Assert.assertEquals(7, result.remaining());
                                for (int i = 0; i < 4; i++) {
                                    values.setRow(i);
                                    Assert.assertEquals(1 + i, values.getUpdateRowId());
                                    Assert.assertEquals(2 + i, values.getInt(0));
                                    Assert.assertEquals(2 + i, Integer.parseInt(values.getVarcharA(1).toString()));
                                    Assert.assertTrue(values.getBool(2));
                                    Assert.assertTrue(values.getBool(3));
                                    Assert.assertEquals(2, values.getBinLen(4));
                                }
                            }
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testMaterializeVariableColumns() throws Exception {
        assertMemoryLeak(() -> {
            final int arrayType = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true);
            final int[] types = {ColumnType.STRING, ColumnType.ARRAY_STRING, ColumnType.VARCHAR, arrayType};
            final String[] values = {"", null, "多字节abcdefghij", "x"};
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int c = 0; c < types.length; c++) {
                metadata.add(new TableColumnMetadata("c" + c, types[c]));
            }
            final BatchCopier copier = new BatchCopier(metadata);
            try (BatchView target = new BatchView(types.length);
                 BatchRecord record = new BatchRecord()) {
                try (BatchView source = new BatchView(types.length);
                     ArrayConstant vector = new ArrayConstant(new double[]{7});
                     ArrayConstant matrix = new ArrayConstant(new double[][]{{8}})) {
                    copier.clear(source);
                    for (String value : values) {
                        source.getBuffer(0, types[0]).append(new StrConstant(value), null);
                        source.getBuffer(1, types[1]).append(new StrConstant(value), null);
                        source.getBuffer(2, types[2]).append(new VarcharConstant(value), null);
                    }
                    final ColumnBuffer arrays = source.getBuffer(3, arrayType);
                    arrays.append(vector, null);
                    arrays.append(matrix, null);
                    arrays.append(vector, null);
                    arrays.append(matrix, null);
                    for (int c = 0; c < types.length; c++) {
                        source.getBuffer(c, types[c]).publish(source.getColumn(c), null);
                    }
                    source.setRowCount(values.length);
                    copier.append(source, 0, 0, target);
                    Assert.assertEquals(0, target.getRowCount());
                    copier.append(source, 1, 4, target);
                    for (int c = 0; c < types.length; c++) {
                        source.getColumn(c).mapIdentity(3, -1);
                    }
                    copier.append(source, 0, 3, target);
                    final DirectIntList mapping = source.getIntList(0);
                    for (int row : new int[]{0, 0, 3, 2}) {
                        mapping.add(row);
                    }
                    for (int c = 0; c < types.length; c++) {
                        source.getColumn(c).mapIndexed(mapping, 4, values.length);
                    }
                    copier.append(source, 0, 4, target);
                    for (int c = 0; c < types.length; c++) {
                        source.getColumn(c).ofAbsent();
                    }
                    copier.append(source, 1, 3, target);
                }
                final int[] expected = {1, 2, 3, 3, 2, 1, 0, 0, 3, 2, -1, -1};
                Assert.assertEquals(expected.length, target.getRowCount());
                record.of(target);
                for (int i = 0; i < expected.length; i++) {
                    record.setRow(i);
                    final int row = expected[i];
                    final String text = row < 0 ? null : values[row];
                    TestUtils.assertEquals(text, record.getStrA(0));
                    TestUtils.assertEquals(text, record.getStrA(1));
                    Assert.assertEquals(text, Objects.toString(record.getVarcharA(2), null));
                    final ArrayView array = record.getArray(3, arrayType);
                    if (row < 0) {
                        Assert.assertTrue(array.isNull());
                    } else {
                        Assert.assertEquals(1 + (row & 1), array.getDimCount());
                        Assert.assertEquals(7 + (row & 1), array.getDouble(0), 0d);
                    }
                }
            }
        });
    }

    @Test
    public void testMaterializeVariableColumnsFromMixedFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, k int, s string, v varchar, b binary, a double[]) timestamp(ts) partition by day bypass wal");
            execute("insert into t values"
                    + " ('1970-01-01T00:00:01',1,'','',from_base64('AQI='),array[1d,2d]),"
                    + " ('1970-01-01T00:00:02',3,null,null,null,null),"
                    + " ('1970-01-01T00:00:03',2,'长值abcdefghijk','长值abcdefghijk',from_base64('AAEC/w=='),array[3d])");
            execute("alter table t add column late binary");
            execute("insert into t values ('1970-01-02T00:00:00',4,'x','x',from_base64('Aw=='),array[4d],from_base64('/w=='))");
            execute("alter table t convert partition to parquet list '1970-01-01'");
            for (String suffix : new String[]{" order by k desc", " where k != 3 order by ts desc"}) {
                assertBatchMatchesLegacy("select k,s,v,b,a,late from t" + suffix);
            }
        });
    }

    @Test
    public void testMetadataCountAndTimestampEndpoints() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table six as (select x id, x::timestamp ts from long_sequence(6)) timestamp(ts) partition by day");
            for (String sql : new String[]{
                    "select count(*) from six",
                    "select count(*) from six where id % 2 = 1",
                    "select count(*) from six a join six b on a.id = b.id",
                    "select min(ts) from six",
                    "select max(ts) from six"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testNativeIntegerCountBatchesPreserveRepeatedAndSelectedKeysOnReopen() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4096);
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_batches AS (
                        SELECT x id, CASE
                            WHEN x % 253 = 0 THEN NULL
                            WHEN x % 193 = 0 THEN 0
                            WHEN x % 127 = 0 THEN 2147483647
                            ELSE (x * 1889 % 32000 - 16000)::INT END k,
                            (x * 1000000L)::TIMESTAMP ts
                        FROM long_sequence(262177)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String sql = "SELECT k, count(*) FROM count_batches WHERE id <= :hi AND id % 7 <> :drop";
            context.getBindVariableService().setLong("hi", 262177);
            context.getBindVariableService().setLong("drop", -1);
            assertPlanLine(compiler, context, sql, "Group By", 1);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long hi : new long[]{262177, 33, 65019, 0, 262177}) {
                        for (long drop : new long[]{-1, 4}) {
                            context.getBindVariableService().setLong("hi", hi);
                            context.getBindVariableService().setLong("drop", drop);
                            serial.getBindVariableService().setLong("hi", hi);
                            serial.getBindVariableService().setLong("drop", drop);
                            final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                            TestUtils.assertEquals(sql, inGroupOrder(sql, expected), inGroupOrder(sql, printFactoryRows(counts, context)));
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testNestedUnnestResumesAtLimitBoundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE r AS (
                        SELECT array_agg(x::DOUBLE) a, array_agg(-x::DOUBLE) b
                        FROM (SELECT x FROM long_sequence(2049) ORDER BY x)
                    )
                    """);
            assertRowsEvaluated("""
                    SELECT u.x, v.y FROM r, UNNEST(r.a) u(x),
                    UNNEST(CASE WHEN test_latched_counter() THEN r.b ELSE r.a END) v(y)
                    LIMIT 4095, 4100
                    """, """
                    x\ty
                    2.0\t-2047.0
                    2.0\t-2048.0
                    2.0\t-2049.0
                    3.0\t-1.0
                    3.0\t-2.0
                    """, 3);
        });
    }

    @Test
    public void testNullCaseTimestampGetterRunsOnlyForWinningAggregateScores() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE null_times AS (SELECT x id, x%2 k, to_uuid(0L,x) u, (x*1000L)::TIMESTAMP ts"
                    + " FROM long_sequence(6)) TIMESTAMP(ts)");
            final String input = " FROM null_times t";
            final String[] selects = {"SELECT ", "SELECT t.k,", "SELECT t.ts,", "SELECT p.ts,"};
            final String[] inputs = {input, input, input + " SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION",
                    " FROM null_times p WINDOW JOIN null_times t RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"};
            final int[] everyRow = {1, 2, 3, 6};
            final int[] completedBeforeWinner = {0, 0, 2, 4};
            final boolean groupBy = sqlExecutionContext.isParallelGroupByEnabled();
            final boolean filters = sqlExecutionContext.isParallelFilterEnabled();
            final boolean joins = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                sqlExecutionContext.setParallelFilterEnabled(false);
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                bindVariableService.setLong(0, 0);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int i = 0; i < inputs.length; i++) {
                        for (boolean filtered : new boolean[]{false, true}) {
                            // All-NULL CASE folds to NULL constant and never throws even for winning scores.
                            final String nullSql = selects[i] + "arg_max(CASE WHEN t.id>0 THEN NULL END, CASE WHEN t.id=$1 THEN t.u END)"
                                    + (filtered ? " FILTER (WHERE t.id%2=1)" : "") + inputs[i];
                            try (RecordCursorFactory factory = select(nullSql)) {
                                final int value = factory.getMetadata().getColumnCount() - 1;
                                for (int winner : new int[]{0, 5, 0}) {
                                    bindVariableService.setLong(0, winner);
                                    int count = 0;
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        while (cursor.hasNext()) {
                                            Assert.assertEquals(nullSql, Numbers.LONG_NULL, cursor.getRecord().getTimestamp(value));
                                            count++;
                                        }
                                    }
                                    Assert.assertEquals(nullSql, everyRow[i], count);
                                }
                            }
                            // A fallible CASE timestamp getter runs only for winning scores.
                            final String sql = selects[i] + "arg_max(CASE WHEN t.id>0 THEN ('bad_'||t.id)::STRING END, CASE WHEN t.id=$1 THEN t.u END)"
                                    + (filtered ? " FILTER (WHERE t.id%2=1)" : "") + inputs[i];
                            try (RecordCursorFactory factory = select(sql)) {
                                final int value = factory.getMetadata().getColumnCount() - 1;
                                for (int winner : new int[]{0, 5, 0}) {
                                    bindVariableService.setLong(0, winner);
                                    int count = 0;
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        while (cursor.hasNext()) {
                                            Assert.assertEquals(sql, Numbers.LONG_NULL, cursor.getRecord().getTimestamp(value));
                                            count++;
                                        }
                                        Assert.assertEquals(sql, 0, winner);
                                    } catch (ImplicitCastException e) {
                                        Assert.assertEquals(sql, 5, winner);
                                        TestUtils.assertContains(e.getFlyweightMessage(), "bad_5");
                                    }
                                    Assert.assertEquals(sql, winner == 0 ? everyRow[i] : completedBeforeWinner[i], count);
                                }
                            }
                        }
                    }
                    bindVariableService.setStr("stamp", "bad_null_guard");
                    final String guarded = "SELECT arg_max(CASE WHEN t.id>0 AND :stamp=t.ts THEN '1970-01-01'::STRING END,"
                            + " CASE WHEN t.id<0 THEN t.u END)" + input;
                    try (RecordCursorFactory factory = select(guarded)) {
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class,
                                () -> printFactoryRows(factory, sqlExecutionContext));
                        TestUtils.assertContains(error.getFlyweightMessage(), "bad_null_guard");
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelGroupByEnabled(groupBy);
                sqlExecutionContext.setParallelFilterEnabled(filters);
                sqlExecutionContext.setParallelWindowJoinEnabled(joins);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOperandFixedPreparedArgumentsReadEachExecutionsValues() throws Exception {
        // a value a kernel prepares from row-independent arguments, an IN list, a subnet, a time zone, a timestamp text,
        // a floor offset, prepares at each open of the same factory from that execution's bind values
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_fixed AS (
                        SELECT x, ('10.0.' || (x % 4) || '.' || x)::IPv4 ip, (CASE x % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END)::CHAR c,
                            timestamp_sequence('2024-01-01', 1_800_000_000) ts
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            assertOperandFixedRebinds("SELECT x FROM operand_fixed WHERE x IN ($1, $2, 7)",
                    bindings -> {
                        bindings.setLong(0, 2);
                        bindings.setLong(1, 5);
                    },
                    bindings -> {
                        bindings.setLong(0, 3);
                        bindings.setLong(1, Numbers.LONG_NULL);
                    });
            assertOperandFixedRebinds("SELECT x FROM operand_fixed WHERE x::DOUBLE IN ($1, 2.5, 9)",
                    bindings -> bindings.setDouble(0, 4),
                    bindings -> bindings.setDouble(0, 11));
            assertOperandFixedRebinds("SELECT x, ip FROM operand_fixed WHERE ip <<= $1",
                    bindings -> bindings.setStr(0, "10.0.1.0/24"),
                    bindings -> bindings.setStr(0, "10.0.0.0/16"));
            assertOperandFixedRebinds("SELECT x, to_timezone(ts, $1) t, to_utc(ts, $1) u FROM operand_fixed",
                    bindings -> bindings.setStr(0, "Europe/Berlin"),
                    bindings -> bindings.setStr(0, "+03:00"));
            for (String sql : new String[]{
                    "SELECT x FROM operand_fixed WHERE ts BETWEEN $1 AND $2",
                    "SELECT x FROM operand_fixed WHERE ts = $1 OR ts = $2",
                    "SELECT x FROM operand_fixed WHERE ts < $1 OR $2 < ts"
            }) {
                assertOperandFixedRebinds(sql,
                        bindings -> {
                            bindings.setStr(0, "2024-01-01T02");
                            bindings.setStr(1, "2024-01-01T05");
                        },
                        bindings -> {
                            bindings.setStr(0, "2024-01-01T03:30");
                            bindings.setStr(1, "2024-01-01T09");
                        });
            }
            assertOperandFixedRebinds("SELECT x FROM operand_fixed WHERE ts IN $1",
                    bindings -> bindings.setStr(0, "2024-01-01T02;2h"),
                    bindings -> bindings.setStr(0, "2024-01-01T07"));
            assertOperandFixedRebinds("SELECT x FROM operand_fixed WHERE ts IN ($1, $2)",
                    bindings -> {
                        bindings.setTimestamp(0, 1_704_067_200_000_000L);
                        bindings.setTimestamp(1, 1_704_074_400_000_000L);
                    },
                    bindings -> {
                        bindings.setTimestamp(0, 1_704_069_000_000_000L);
                        bindings.setTimestamp(1, Numbers.LONG_NULL);
                    });
            assertOperandFixedRebinds("SELECT x, c FROM operand_fixed WHERE c IN ($1, 'z')",
                    bindings -> bindings.setChar(0, 'a'),
                    bindings -> bindings.setChar(0, 'c'));
            assertOperandFixedRebinds("SELECT x, timestamp_floor_utc('1h', ts, '2024-01-01', $1, $2) f FROM operand_fixed",
                    bindings -> {
                        bindings.setStr(0, "00:15");
                        bindings.setStr(1, "UTC");
                    },
                    bindings -> {
                        bindings.setStr(0, "00:40");
                        bindings.setStr(1, "Europe/Berlin");
                    });
        });
    }

    @Test
    public void testOperandFixedScopedExpressionReadsBindVariableOfEachExecution() throws Exception {
        // the argument of a function the batch engine does not evaluate itself is an expression over the function's
        // record, which reads a bind variable as the value of its execution
        assertMemoryLeak(() -> {
            execute("CREATE TABLE operand_scoped AS (SELECT x, x::DOUBLE d, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts)");
            for (String sql : new String[]{
                    "SELECT x, sum(x * $1) OVER (ORDER BY ts ROWS 1 PRECEDING) s FROM operand_scoped",
                    "SELECT x, first_value(d + $1) OVER (PARTITION BY x % 3 ORDER BY ts) f FROM operand_scoped"
            }) {
                assertOperandFixedRebinds(sql,
                        bindings -> bindings.setLong(0, 2),
                        bindings -> bindings.setLong(0, -7));
            }
        });
    }

    @Test
    public void testOperandTextCallReturningItsCharArgumentReadsAsChar() throws Exception {
        // replace() returns its first argument as the call for an empty term and for a constant NULL value, so the call
        // of a CHAR argument is a CHAR, which every position reads as a CHAR, and a SYMBOL argument's call a SYMBOL
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_char AS (
                        SELECT x, (CASE x % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'z' WHEN 2 THEN NULL ELSE 'é' END)::CHAR c,
                            ('v' || x)::VARCHAR vc, ('s' || x) s, (CASE x % 2 WHEN 0 THEN 'k' ELSE NULL END)::SYMBOL sym
                        FROM long_sequence(8)
                    )""");
            for (String sql : new String[]{
                    "SELECT replace(c, '', vc) FROM operand_text_char",
                    "SELECT x, replace(c, '', s) r, length(replace(c, '', s)) l, replace(c, '', vc) = 'a' e, concat(replace(c, '', s), '|') j FROM operand_text_char",
                    "SELECT x FROM operand_text_char WHERE replace(c, '', vc) = 'z'",
                    "SELECT x, replace(NULL::CHAR, s, vc) n, replace(sym, '', s) y, replace(s, '', vc) t, replace(vc, '', vc) u FROM operand_text_char"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testOperandWideBindVariablesReadEachExecution() throws Exception {
        // a wide bind variable reads when the expression opens, so each execution of one factory reads its own value
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_wide_bind AS (
                        SELECT x, to_uuid(x, -x) u, to_long256(x, 2 * x, 3 * x, -x) w, (x * 1.5)::DECIMAL(38, 6) d,
                            make_geohash(x * 7.0, x * 3.0, 30) g
                        FROM long_sequence(8)
                    )""");
            assertOperandFixedRebinds("SELECT x FROM operand_wide_bind WHERE u = $1 OR u IN ($2, to_uuid(7, -7))",
                    bindings -> {
                        bindings.setUuid(0, 2, -2);
                        bindings.setUuid(1, 5, -5);
                    },
                    bindings -> {
                        bindings.setUuid(0, 3, -3);
                        bindings.setUuid(1, 8, -8);
                    });
            assertOperandFixedRebinds("SELECT x, w = $1 e, w < $1 l, w + $1 s, COALESCE(CASE WHEN x > 4 THEN w END, $1) c FROM operand_wide_bind",
                    bindings -> bindings.setLong256(0, 3, 6, 9, -3),
                    bindings -> bindings.setLong256(0));
            assertOperandFixedRebinds("SELECT x, d + $1 s, d > $1 g, NULLIF(d, $1) n FROM operand_wide_bind",
                    bindings -> bindings.setDecimal(0, 0, 0, 0, 4_500_000, ColumnType.getDecimalType(38, 6)),
                    bindings -> bindings.setDecimal(0, 0, 0, 0, 1_500_000, ColumnType.getDecimalType(38, 6)));
            assertOperandFixedRebinds("SELECT x, g = $1 e, COALESCE(CASE WHEN x > 2 THEN g END, $1) c FROM operand_wide_bind",
                    bindings -> bindings.setGeoHash(0, 0b10101, ColumnType.getGeoHashTypeWithBits(30)),
                    bindings -> bindings.setGeoHash(0, ColumnType.getGeoHashTypeWithBits(30)));
        });
    }

    @Test
    public void testOrdinaryFilterVariableSizeNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table jf (ts timestamp, s string, v varchar, b binary) timestamp(ts) partition by day bypass wal");
            execute("insert into jf values (1, 'abc', null, null), (2, null, '', null), (3, '', '', null), (4, null, null, null)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String order : new String[]{"asc", "desc"}) {
                    try (RecordCursorFactory factory = select("select ts::long n from jf where s is null and v is not null and b is null order by ts " + order)) {
                        assertFactory("n\n2\n", factory);
                    }
                }
                try (RecordCursorFactory factory = select("select ts::long n from jf where length(s) > 0")) {
                    assertFactory("n\n1\n", factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPartialArgMinMaxOfParsedText() throws Exception {
        class NumericMin extends io.questdb.griffin.engine.functions.groupby.ArgMinDoubleLongGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.ARG_MIN;
            }

            @Override
            public String getSignature() {
                return "candidate_min(DL)";
            }
        }
        class NumericMax extends ArgMaxDoubleLongGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.ARG_MAX;
            }

            @Override
            public String getSignature() {
                return "candidate_max(DL)";
            }
        }
        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new NumericMin(), new NumericMax());
                    SqlCompiler compiler = db.getSqlCompiler();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 4)
            ) {
                final TestWorkerPool pool = new TestWorkerPool("group-candidates", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                WorkerPoolUtils.setupQueryJobs(pool, db, true);
                pool.start(LOG);
                try {
                    db.execute("CREATE TABLE choices AS (SELECT x id, CASE x % 5 WHEN 0 THEN 0 WHEN 1 THEN 64 WHEN 2 THEN 128 WHEN 3 THEN -1 ELSE NULL END::INT k,"
                            + " CASE x % 5 WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' WHEN 3 THEN 'd' ELSE NULL END::SYMBOL sym,"
                            + " CASE WHEN x % 5 = 4 OR x < 27 OR x % 11 = 0 THEN NULL ELSE x % 31 END::LONG score,"
                            + " CASE WHEN x IN (1004, 8889) THEN 'unchosen' ELSE x::STRING END s,"
                            + " CASE WHEN x = 128 THEN 'early' WHEN x = 3975 THEN 'late' ELSE x::STRING END::VARCHAR err,"
                            + " (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(16_384)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String key : new String[]{"k", "sym"}) {
                        for (String call : new String[]{"candidate_min", "candidate_max"}) {
                            for (String order : new String[]{"", " ORDER BY " + key}) {
                                final String sql = "SELECT " + key + ", " + call + "(s,score) f FROM choices WHERE id % 7 <> 0 GROUP BY " + key + order;
                                assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                                context.setParallelGroupByEnabled(false);
                                final String expected;
                                try {
                                    expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                                } finally {
                                    context.setParallelGroupByEnabled(true);
                                }
                                final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                                TestUtils.assertEquals(sql, order.isEmpty() ? sortedRows(expected) : expected, order.isEmpty() ? sortedRows(actual) : actual);
                            }
                        }
                    }
                    final String mixed = "SELECT k, candidate_max(s,score) winner, sum(id) total FROM choices GROUP BY k ORDER BY k";
                    // The first row attaining a group's highest score wins. A parallel legacy map may merge a later tied row first.
                    final String reference = "WITH best AS (SELECT k, max(score) hi, sum(id) total FROM choices GROUP BY k),"
                            + " first_rows AS (SELECT k, score, min(id) first_id FROM choices WHERE score IS NOT NULL GROUP BY k, score)"
                            + " SELECT b.k k, f.first_id::DOUBLE winner, b.total total FROM best b"
                            + " LEFT JOIN first_rows f ON b.k=f.k AND b.hi=f.score ORDER BY b.k";
                    final String expectedMixed;
                    context.setParallelGroupByEnabled(false);
                    try {
                        expectedMixed = printRows(compiler, context, reference, QueryEngine.LEGACY);
                        TestUtils.assertContains(expectedMixed, "-1\t123.0\t26848461\n");
                        TestUtils.assertEquals(mixed, expectedMixed, printRows(compiler, context, mixed, QueryEngine.LEGACY));
                    } finally {
                        context.setParallelGroupByEnabled(true);
                    }
                    TestUtils.assertEquals(mixed, expectedMixed, printRows(compiler, context, mixed, QueryEngine.BATCH));
                    for (String group : new String[]{"", " GROUP BY k"}) {
                        final String sql = "SELECT candidate_max(err,id) f FROM choices" + group;
                        assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                        context.setParallelGroupByEnabled(false);
                        try {
                            final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class,
                                    () -> printRows(compiler, context, sql, QueryEngine.LEGACY));
                            TestUtils.assertContains(expected.getFlyweightMessage(), "early");
                        } finally {
                            context.setParallelGroupByEnabled(true);
                        }
                        final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class,
                                () -> printRows(compiler, context, sql, QueryEngine.BATCH));
                        // the two rows that fail are in different morsels: the first driver to fail ends the query
                        final String message = actual.getFlyweightMessage().toString();
                        Assert.assertTrue(message, message.contains("`early`") || message.contains("`late`"));
                    }
                } finally {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    @Test
    public void testPartialGroupBySkipsImplicitGetterOfDiscardedValues() throws Exception {
        assertPartialKernelsSkipImplicitGetter("", "", "Partial Group By", "f\n1.0\n");
        assertPartialKernelsSkipImplicitGetter("k, ", " GROUP BY k ORDER BY k", "Partial Group By", "k\tf\n0\t4.0\n1\t1.0\n2\t2.0\n3\t3.0\n");
    }

    @Test
    public void testPartialIntegerDistinctKeepsItsGroupsAfterGrowth() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE shard_distinct AS (
                        SELECT x id,
                          CASE WHEN x > 25000 AND x % 11 = 2 THEN (x % 801)::INT
                               WHEN x > 15000 AND x % 17 = 0 THEN 514
                               WHEN x % 5 = 0 THEN NULL::INT WHEN x % 5 = 1 THEN 257
                               WHEN x % 5 = 2 THEN -1 WHEN x % 5 = 3 THEN -258 ELSE 0 END k,
                          CASE WHEN x % 19 = 0 THEN NULL ELSE (x * 7919 % 8192 - 4096)::INT END v,
                          (x % 4)::INT stable, x::INT unique_value,
                          timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(35293)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String aggregates = "SELECT k, count_distinct(v), count_distinct(stable), count_distinct(unique_value), count(*) FROM shard_distinct";
            final String direct = aggregates + " GROUP BY k ORDER BY k";
            TestUtils.assertContains(explainBatch(compiler, context, direct), "Partial Group By");
            assertParallelMatchesLegacy(compiler, context, direct);
            engine.execute("CREATE TABLE other_shard_keys AS (SELECT k::LONG kl, k::STRING::SYMBOL sym, v, ts"
                    + " FROM shard_distinct) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String key : new String[]{"kl", "sym"}) {
                final String other = "SELECT " + key + ", count_distinct(v), count(*) FROM other_shard_keys GROUP BY "
                        + key + " ORDER BY " + key;
                assertParallelMatchesLegacy(compiler, context, other);
            }
            final String sql = aggregates + " WHERE id >= :lo AND id % 7 != 1 GROUP BY k ORDER BY k";
            context.getBindVariableService().setLong("lo", 1);
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory expected = compiler.compile(sql, context).getRecordCursorFactory()) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long lo : new long[]{1, 16211, 35276, 4097, 1}) {
                        context.getBindVariableService().setLong("lo", lo);
                        try (RecordCursor legacy = expected.getCursor(context); RecordCursor actual = batch.getCursor(context)) {
                            TestUtils.assertEquals(legacy, expected.getMetadata(), actual, batch.getMetadata(), false);
                        }
                    }
                }
            } finally {
                context.getBindVariableService().clear();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPartitionedAggregateTasksReadTheirOwnSymbolTables() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pa AS (SELECT x id, (x % 64)::int k FROM long_sequence(4_096))", context);
            engine.execute("CREATE TABLE pb (id LONG, s SYMBOL NOCACHE)", context);
            engine.execute("INSERT INTO pb SELECT x, 's' || x FROM long_sequence(4_096)", context);
            // the join puts out the columns the aggregates read: pa.k, pb.id, pb.s
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final Set<Thread> seen = ConcurrentHashMap.newKeySet();
            final AtomicInteger meetings = new AtomicInteger();
            final AtomicReference<String> failure = new AtomicReference<>();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final CharSequence value = rec.getSymA(2);
                    final long id = rec.getLong(1);
                    if (seen.add(Thread.currentThread()) && meetings.getAndIncrement() < 2) {
                        // the first two tasks each hold the value it read until the other has read one too
                        try {
                            barrier.await(30, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            failure.compareAndSet(null, "tasks did not meet: " + e);
                        }
                    }
                    if (!Chars.equals("s" + id, value)) {
                        failure.compareAndSet(null, "id " + id + " read " + value);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            engine.getBatchTestHooks().setMorselRows(BatchRuntime.BATCH_ROW_COUNT);
            final String sql = "SELECT pa.k, max(pb.id) i, max((CASE WHEN test_latched_counter() THEN pb.s END)::varchar) c FROM pa JOIN pb ON (id) GROUP BY pa.k";
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                Assert.assertEquals(64, count(factory, context));
            } finally {
                engine.getBatchTestHooks().setMorselRows(TableScan.MORSEL_ROW_LIMIT);
                context.setQueryEngine(previousEngine);
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertNull(failure.get());
            Assert.assertTrue(meetings.get() >= 2);
            assertParallelMatchesLegacy(compiler, context,
                    "SELECT pa.k, max(pb.s::varchar) m, count_distinct(upper(pb.s)) d, count() c FROM pa JOIN pb ON (id) GROUP BY pa.k ORDER BY pa.k");
        });
    }

    @Test
    public void testPartitionedGroupByUsesKernelsForPartialAndFinalStates() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pk AS (SELECT x id, (x % 7)::INT k FROM long_sequence(8_192))", context);
            engine.execute("CREATE TABLE pv AS (SELECT x id, (x % 3)::SYMBOL s, (x % 251)::VARCHAR v FROM long_sequence(8_192))", context);
            // the groups come in any order, as the partitions that hash their keys return them
            final String sql = "SELECT pk.k, pv.s, sum(pk.id * pv.id), count_distinct(pk.id % 251), max(pv.v), sum((pk.id % 10)::DECIMAL(4, 0)) FROM pk JOIN pv ON (id) GROUP BY pk.k, pv.s";
            final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
            final StringSink actual = new StringSink();
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicInteger legacy = countLegacyAggregateCalls(engine.getBatchTestHooks());
            try (SqlExecutionContext other = TestUtils.createSqlExecutionCtx(engine, 4);
                 RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                other.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursor first = factory.getCursor(context); RecordCursor second = factory.getCursor(other)) {
                    CursorPrinter.println(first, factory.getMetadata(), actual);
                    TestUtils.assertEquals(expected, sortedRows(actual));
                    CursorPrinter.println(second, factory.getMetadata(), actual);
                    TestUtils.assertEquals(expected, sortedRows(actual));
                    first.toTop();
                    CursorPrinter.println(first, factory.getMetadata(), actual);
                    TestUtils.assertEquals(expected, sortedRows(actual));
                }
                TestUtils.assertEquals(expected, sortedRows(printFactoryRows(factory, context)));
                Assert.assertEquals(sql, 0, legacy.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPostingDistinctRebindsWhileKeepingNullsAndTheOrderOfTheQuery() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table markets(ts timestamp, k symbol index type posting) timestamp(ts) partition by day bypass wal", context);
            engine.execute("insert into markets select timestamp_sequence(0, 3_600_000_000), "
                    + "case when x%7=0 then null when x%3=0 then 'D'||(x/24)::string else 'common' end from long_sequence(400)", context);
            engine.execute("alter table markets convert partition to parquet where ts<'1970-01-08'", context);
            context.getBindVariableService().setTimestamp(0, 0);
            // the drivers hand on the keys they found in any order, unless the query names one
            for (String order : new String[]{"", " order by k", " order by k desc"}) {
                final String sql = "select distinct k from markets where ts >= $1" + order;
                try (RecordCursorFactory legacy = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int firstHour : new int[]{0, 7, 198, 399, 401, 0}) {
                            context.getBindVariableService().setTimestamp(0, firstHour * 3_600_000_000L);
                            final StringSink expected = new StringSink();
                            final StringSink actual = new StringSink();
                            try (RecordCursor legacyCursor = legacy.getCursor(context); RecordCursor batchCursor = batch.getCursor(context)) {
                                CursorPrinter.println(legacyCursor, legacy.getMetadata(), expected);
                                CursorPrinter.println(batchCursor, batch.getMetadata(), actual);
                            }
                            final boolean hasOrder = !order.isEmpty();
                            TestUtils.assertEquals(sql, hasOrder ? expected : sortedRows(expected.toString()), hasOrder ? actual : sortedRows(actual.toString()));
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testProgressWaitOpenSuspendsAFiberConsumerInPlace() throws Exception {
        // a consumer on a fiber, without a task-wait sink, keeps its stack while the open of its cursor waits for WAL
        // progress in place, and frees its carrier meanwhile: the runtime's only worker runs another task
        final TestWorkerPool pool = new TestWorkerPool("open-wait-fiber", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("waiting"));
            final String sql = "SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN 3 ELSE 4 END";
            execute("INSERT INTO waiting VALUES (1)");
            drainWalQueue();
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            execute("INSERT INTO waiting VALUES (1)");
            final long registered = tracker.getWaiterRegistrationCount();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            pool.start(LOG);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StringSink actual = new StringSink();
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final CountDownLatch read = new CountDownLatch(1);
                Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        try {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        } catch (Throwable th) {
                            failure.set(th);
                        } finally {
                            read.countDown();
                        }
                        return true;
                    }
                }));
                TestUtils.assertEventually(() -> Assert.assertTrue(tracker.getWaiterRegistrationCount() > registered), 10);
                final CountDownLatch other = new CountDownLatch(1);
                Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        other.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue("the waiting consumer holds its carrier", other.await(10, TimeUnit.SECONDS));
                Assert.assertEquals(1, read.getCount());
                drainWalQueue();
                Assert.assertTrue(read.await(10, TimeUnit.SECONDS));
                Assert.assertNull(failure.get());
                TestUtils.assertEquals(sql, expected, actual);
            } finally {
                pool.halt();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomIPv4ProjectionReadsOncePerAggregateInput() throws Exception {
        assertMemoryLeak(() -> {
            final String sample = "select ts, approx_count_distinct(s) n from %s sample by 2s align to first observation";
            final String input = "(select * from (select rnd_ipv4('1.1.1.1/28',0) s,timestamp_sequence(50000,25000) ts"
                    + " from long_sequence(150,42,17)) timestamp(ts))";
            execute("create table ipv4_sample as " + input + " timestamp(ts)");
            final StringSink expected = new StringSink();
            printSql(sample.formatted("ipv4_sample"), expected);
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try (RecordCursorFactory factory = select(sample.formatted(input))) {
                    assertFactory(expected.toString(), factory);
                    assertFactory(expected.toString(), factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testReadParquetAggregatesMergePartialStatesInScanOrder() throws Exception {
        // the drivers of a read_parquet() scan keep partial states of the aggregate above it, as those of a table scan
        // do: the provider's frames, its row groups, are the same for every number of drivers, and the rows' ids order
        // the states of the drivers. Two drivers fail in different row groups, and the query raises the first failure to
        // arrive, the last row's, while the earlier one still holds its driver
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            writeParquet(engine, "d", "d.parquet", 64);
            final String source = " FROM read_parquet('d.parquet')";
            for (String sql : new String[]{
                    "SELECT count(v), min(v), max(v), sum(v), count()" + source + " WHERE keep",
                    "SELECT k, count(v), sum(v), min(id), max(id)" + source + " WHERE id % 3 <> 0 ORDER BY k",
                    "SELECT first(v), last(v), first(id), last(id)" + source + " WHERE id > 100",
                    "SELECT k, first(v), last(id)" + source + " ORDER BY k",
                    "SELECT count(v), sum(v)" + source + " WHERE id < 0"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Group By", 4));
                assertGathersSortedResultOnly(sql, plan);
            }
            final String sql = "SELECT count(), sum(v)" + source + " WHERE test_latched_counter() AND id > 0";
            Assert.assertEquals(sql, 1, countPlanLines(explainBatch(compiler, context, sql), "Partial Group By", 4));
            // the file holds the first partition of d, an hour of 3_600 rows
            final CompetingFailures failures = new CompetingFailures(3_600, false);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), "fails at 3600");
                Assert.assertFalse(sql, failures.isGuardFired());
                Assert.assertTrue(sql + ": no driver read an early row", failures.heldId() > 0);
                failures.stopFailing();
            } finally {
                failures.stopFailing();
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(3_000, 1_000);
            assertBindingsMatchLegacy("SELECT a_int, a_varchar, ts FROM read_parquet('all.parquet') WHERE a_long > $1 AND a_int < $2",
                    new long[][]{{0, 500}, {900, 1_000}, {-2_000, 2_000}, {2_000, 0}});
            assertBindingsMatchLegacy("SELECT count(), sum(a_long) FROM read_parquet('all.parquet') WHERE a_int > $1",
                    new long[][]{{0}, {-1_000}, {999}});
            // the binding decides a gate
            bindVariableService.clear();
            final String gated = "SELECT a_int FROM read_parquet('all.parquet') WHERE $1 AND a_int > 990";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(gated)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (boolean isOpen : new boolean[]{true, false, true}) {
                    bindVariableService.setBoolean(0, isOpen);
                    final StringSink expected = new StringSink();
                    printSql(gated, expected);
                    Assert.assertEquals(isOpen, expected.length() > "a_int\n".length());
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a binding that fails the drivers' filter when it opens, after the scan opened the file
            final String failing = "SELECT a_int FROM read_parquet('all.parquet') WHERE a_varchar ~ $1 AND a_int > 990";
            bindVariableService.clear();
            bindVariableService.setStr(0, "(");
            final String failure;
            try (RecordCursorFactory legacy = select(failing)) {
                failure = failureOf(legacy);
            }
            TestUtils.assertContains(failure, "Unclosed group");
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(failing)) {
                TestUtils.assertEquals(failure, failureOf(factory));
                TestUtils.assertEquals(failure, failureOf(factory));
                bindVariableService.setStr(0, ".");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                printSql(failing, expected);
                assertFactory(expected, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testReadParquetSkipsRowGroupsLikeLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x::INT i, x::DOUBLE d, lpad(x::VARCHAR, 4, '0') s, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5_000))");
            writeParquet(engine, "x", "x.parquet", 100);
            // the statistics of the row groups of 100 rows rule out 49 of the 50 for each predicate; the value that
            // alloc_ts() returns holds native memory, which the scan frees with its conditions
            for (String predicate : new String[]{"i > 4_900", "NOT (d < 4901.0)", "s >= '4901'", "i BETWEEN 4_901 AND 9_000",
                    "ts >= alloc_ts('1970-01-01T01:21:41.000000Z'::timestamp)"}) {
                final String sql = "SELECT count() FROM read_parquet('x.parquet') WHERE " + predicate;
                assertBatch(sql, "count\n100\n", null);
                Assert.assertEquals(sql, 49, rowGroupsSkipped(sql, QueryEngine.LEGACY));
                Assert.assertEquals(sql, 49, rowGroupsSkipped(sql, QueryEngine.BATCH));
            }
            final String sql = "SELECT count() FROM read_parquet('x.parquet') WHERE i > 4_900 OR d < 0";
            Assert.assertEquals(0, rowGroupsSkipped(sql, QueryEngine.BATCH));
            // the values of a reused factory's conditions come from each execution's bindings
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setInt(0, 0);
            try (
                    RecordCursorFactory direct = select("SELECT count() FROM read_parquet('x.parquet') WHERE i > $1");
                    RecordCursorFactory computed = select("SELECT count() FROM read_parquet('x.parquet') WHERE i > abs($1)")
            ) {
                for (RecordCursorFactory factory : new RecordCursorFactory[]{direct, computed}) {
                    for (int bound : new int[]{4_900, 100, 0}) {
                        bindVariableService.setInt(0, factory == direct ? bound : -bound);
                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        assertFactory("count\n" + (5_000 - bound) + "\n", factory);
                        Assert.assertEquals(bound / 100, ParquetRowGroupFilter.getRowGroupsSkipped());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a query without the setting reads every row group
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParquetRowGroupPruningEnabled(false);
                Assert.assertEquals(0, rowGroupsSkipped("SELECT count() FROM read_parquet('x.parquet') WHERE i > 4_900", QueryEngine.BATCH));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).setParquetRowGroupPruningEnabled(true);
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // a function that fails to create after the scan fails the generation, which frees the scan and the file's
            // factory
            final String faulty = "SELECT count() FROM read_parquet('x.parquet') WHERE i > CASE WHEN test_fault() THEN 4_900 ELSE 0 END";
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                int failures = 0;
                for (int compiles = 0; ; compiles++) {
                    TestFaultFunctionFactory.armToFailAfterCompiles(compiles);
                    try (RecordCursorFactory factory = select(faulty)) {
                        TestFaultFunctionFactory.disarm();
                        assertFactory("count\n100\n", factory);
                        break;
                    } catch (SqlException e) {
                        Assert.assertSame(TestFaultFunctionFactory.lastCompileFailure(), e);
                        failures++;
                    }
                }
                Assert.assertTrue(failures > 0);
            } finally {
                TestFaultFunctionFactory.disarm();
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testRowsFrameBoundsBeyondTheLargestFrameFailAtTheirLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fo (ts TIMESTAMP, p SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fo VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 3)");
            final String[] calls = {
                    "sum(v)", "avg(v)", "count(v)", "min(v)", "max(v)", "first_value(v)", "last_value(v)",
                    "first_value(v) IGNORE NULLS", "last_value(v) IGNORE NULLS", "nth_value(v, 1)", "ksum(v)", "stddev_samp(v)", "corr(v, v)"
            };
            // the frame, the literal that does not fit and the error
            final String[][] frames = {
                    {"ROWS BETWEEN 3_000_000_000 PRECEDING AND CURRENT ROW", "3_000", "frame start exceeds maximum supported size of 2147483647"},
                    {"ROWS 2_147_483_648 PRECEDING", "2_147", "frame start exceeds maximum supported size of 2147483647"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 3_000_000_000 PRECEDING", "3_000", "frame end exceeds maximum supported size of 2147483647"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 9_223_372_036_854_775_807 PRECEDING", "9_223", "frame end exceeds maximum supported size of 2147483647"}
            };
            // a frame that ends FOLLOWING holds at most 2_147_483_646 rows and the current one, whatever the function
            final String[][] followingFrames = {
                    {"ROWS BETWEEN 1 PRECEDING AND 2_147_483_647 FOLLOWING", "2_147", "frame end exceeds maximum supported size of 2147483646"},
                    {"ROWS BETWEEN 2_147_483_647 PRECEDING AND 1 FOLLOWING", "2_147", "frame start exceeds maximum supported size of 2147483646"}
            };
            // count(*) keeps no row, so a frame that ends by the current row takes any bounds: a frame and whether it holds
            // the rows up to the current one or none
            final String[][] countFrames = {
                    {"ROWS 2_147_483_647 PRECEDING", "true"}, {"ROWS BETWEEN 3_000_000_000 PRECEDING AND CURRENT ROW", "true"},
                    {"ROWS BETWEEN 9_223_372_036_854_775_806 PRECEDING AND CURRENT ROW", "true"},
                    {"ROWS BETWEEN 9_223_372_036_854_775_807 PRECEDING AND CURRENT ROW", "true"},
                    {"ROWS BETWEEN 9_223_372_036_854_775_806 PRECEDING AND 3_000_000_000 PRECEDING", "false"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 3_000_000_000 PRECEDING", "false"},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 9_223_372_036_854_775_807 PRECEDING", "false"}
            };
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (String partition : new String[]{"", "PARTITION BY p "}) {
                        for (String call : calls) {
                            for (String[] frame : frames) {
                                final String sql = "SELECT " + call + " OVER (" + partition + "ORDER BY ts " + frame[0] + ") FROM fo";
                                assertExceptionNoLeakCheck(sql, sql.indexOf(frame[1]), frame[2]);
                            }
                        }
                        for (String call : new String[]{"sum(v)", "count(v)", "count(*)", "first_value(v)"}) {
                            for (String[] frame : followingFrames) {
                                final String sql = "SELECT " + call + " OVER (" + partition + "ORDER BY ts " + frame[0] + ") FROM fo";
                                assertExceptionNoLeakCheck(sql, sql.indexOf(frame[1]), frame[2]);
                            }
                        }
                        for (String[] frame : countFrames) {
                            final String sql = "SELECT count(*) OVER (" + partition + "ORDER BY ts " + frame[0] + ") n, "
                                    + "sum(v) OVER (" + partition + "ORDER BY ts ROWS 1 PRECEDING) s FROM fo";
                            final StringSink actual = new StringSink();
                            printSql(sql, actual);
                            final long[] counts = frame[1].equals("true") ? new long[]{1, 2, partition.isEmpty() ? 3 : 1} : new long[3];
                            TestUtils.assertEquals(sql, "n\ts\n" + counts[0] + "\t1.0\n" + counts[1] + "\t3.0\n" + counts[2]
                                    + (partition.isEmpty() ? "\t5.0\n" : "\t3.0\n"), actual);
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // frames of more rows than a partition can hold start at the partition's first row, and a frame that ends
            // before it starts holds no row
            assertFollowingRows("SELECT ts, sum(v) OVER (ORDER BY ts ROWS BETWEEN 2_147_483_646 PRECEDING AND 2_147_483_646 FOLLOWING) s, "
                    + "sum(v) OVER (PARTITION BY p ORDER BY ts ROWS 9_223_372_036_854_775_807 PRECEDING) u, "
                    + "sum(v) OVER (ORDER BY ts ROWS BETWEEN 10 PRECEDING AND 3_000_000_000 PRECEDING) e FROM fo", """
                    ts\ts\tu\te
                    1970-01-01T00:00:00.000001Z\t6.0\t1.0\tnull
                    1970-01-01T00:00:00.000002Z\t6.0\t3.0\tnull
                    1970-01-01T00:00:00.000003Z\t6.0\t3.0\tnull
                    """);
        });
    }

    @Test
    public void testRowsKeepTheOrderOfOneInputThatTheirConsumerReads() throws Exception {
        // the rows of a join, or of a UNION, of a table and a GROUP BY, whose groups have no order, keep the order of the
        // table, which a result that depends on the order of the rows reads: the first and last values of a group, the
        // number of a row, the first rows of a LIMIT, the buckets of a SAMPLE BY, a sort, which places the rows of equal
        // keys in it, and the result itself. The table drives each join: the rows that a build holds have no order
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ro AS (SELECT x id, ((x * 104_729) % 600)::INT k, (x * 31) % 1_000 v, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE rg AS (SELECT ((x * 7_919) % 500)::INT k, x % 11 g FROM long_sequence(20_000))", context);
            writeParquet(engine, "ro", "ro.parquet", 128);
            writeParquet(engine, "rg", "rg.parquet", 256);
            context.changePageFrameSizes(64, 128);
            for (boolean isParquet : new boolean[]{false, true}) {
                final String rows = isParquet ? "read_parquet('ro.parquet') d" : "ro d";
                final String groups = "(SELECT k, count() c FROM " + (isParquet ? "read_parquet('rg.parquet')" : "rg") + " WHERE g < 7 GROUP BY k) x";
                final String few = "(SELECT g, count() c FROM " + (isParquet ? "read_parquet('rg.parquet')" : "rg") + " GROUP BY g) x";
                final String range = rows + " JOIN " + groups + " ON d.k > x.k AND d.k < x.k + 3";
                final String[] queries = {
                        "SELECT x.k, first(d.v), last(d.v) FROM " + range + " GROUP BY x.k ORDER BY 1",
                        "SELECT first(d.v), last(d.v) FROM " + rows + " LEFT JOIN " + groups + " ON d.k > x.k AND d.k < x.k + 3",
                        "SELECT x.k, first(d.v), last(d.v) FROM " + rows + " JOIN " + groups + " ON d.k = x.k GROUP BY x.k ORDER BY 1",
                        // the group key is a column of the table, and each of the few groups matches many of its rows
                        "SELECT x.g, first(d.v), last(d.v) FROM " + rows + " JOIN " + few + " ON (d.k % 11)::LONG = x.g GROUP BY x.g ORDER BY 1",
                        "SELECT x.g, first(d.v), last(d.v) FROM " + rows + " JOIN " + few + " ON d.k > x.g AND d.k < x.g + 3 GROUP BY x.g ORDER BY 1",
                        "SELECT x.g, first(d.v), last(d.v) FROM " + rows + " LEFT JOIN " + few + " ON d.k::LONG = x.g GROUP BY x.g ORDER BY 1",
                        "SELECT x.k, first(d.v), last(d.v) FROM " + rows + " CROSS JOIN " + groups + " WHERE x.k < 3 AND d.k > x.k GROUP BY x.k ORDER BY 1",
                        // the rows of the GROUP BY come between those of the table
                        "SELECT first(v), last(k) FROM (SELECT d.v, d.k FROM " + rows + " WHERE d.v > 5 UNION ALL SELECT -1, max(k) FROM " + rows
                                + " GROUP BY d.v UNION ALL SELECT d.v, d.k FROM " + rows + " WHERE d.v > 7)",
                        "SELECT d.id, d.ts, count() OVER (ROWS UNBOUNDED PRECEDING) n FROM " + rows + " JOIN " + groups + " ON d.k = x.k + 1 AND x.c > 0",
                        "SELECT d.id FROM " + rows + " CROSS JOIN " + groups + " WHERE x.k = 7 AND d.v > 5",
                        "SELECT d.id FROM " + rows + " CROSS JOIN " + groups + " WHERE x.k = 7 AND d.v > 5 LIMIT 700, 710",
                        "SELECT count(), sum(s.f) FROM (SELECT * FROM " + rows + " WHERE d.v < 700) m JOIN LATERAL (SELECT first(d.v) f FROM " + rows
                                + " WHERE d.k > m.k AND d.k < m.k + 3) s",
                        // the rows of equal keys of a sort and of a top K
                        "SELECT d.id, d.v FROM " + range + " ORDER BY d.v",
                        "SELECT d.id, d.v FROM " + rows + " CROSS JOIN " + groups + " WHERE x.k = 7 ORDER BY d.v LIMIT 50",
                };
                for (String sql : queries) {
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    for (int execution = 0; execution < 10; execution++) {
                        Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                    }
                }
                // the rows of a DISTINCT have no order of their own, in either engine, so the query gives them one
                final String distinct = "SELECT g, first(v), last(v) FROM (SELECT DISTINCT d.v, d.v % 11 g FROM " + rows + " WHERE d.k > 5 ORDER BY d.v DESC) ORDER BY g";
                final String distinctRows = printRows(compiler, context, "SELECT d.v % 11 g, max(d.v) first, min(d.v) last FROM "
                        + rows + " WHERE d.k > 5 GROUP BY g ORDER BY g", QueryEngine.LEGACY);
                for (int execution = 0; execution < 10; execution++) {
                    Assert.assertEquals(distinct, distinctRows, printRows(compiler, context, distinct, QueryEngine.BATCH));
                }
                // the drivers group and sort the rows they join, whose places in the table's order decide between rows
                final String first = "SELECT x.k, first(d.v), last(d.v) FROM " + range + " GROUP BY x.k ORDER BY 1";
                final String firstPlan = explainBatch(compiler, context, first);
                Assert.assertEquals(first, 2, countPlanLines(firstPlan, "Partial Group By", 4));
                assertGathersSortedResultOnly(first, firstPlan);
                final String sorted = "SELECT d.id, d.v FROM " + range + " ORDER BY d.v";
                final String sortedPlan = explainBatch(compiler, context, sorted);
                Assert.assertEquals(sorted, 1, countPlanLines(sortedPlan, "Partial Sort", 4));
                assertGathersSortedResultOnly(sorted, sortedPlan);
            }
            // the result of a table's rows reports their timestamp order, which its rows keep
            final String ordered = "SELECT d.ts, d.v, x.c FROM ro d JOIN (SELECT k, count() c FROM rg WHERE g < 7 GROUP BY k) x ON d.k > x.k AND d.k < x.k + 3";
            final String plan = explainBatch(compiler, context, ordered);
            TestUtils.assertContains(ordered, plan, "output ordered by ts");
            TestUtils.assertContains(ordered, plan, "restores scan order for the result");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(ordered, context).getRecordCursorFactory()) {
                for (int execution = 0; execution < 10; execution++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        long previous = Long.MIN_VALUE;
                        while (cursor.hasNext()) {
                            final long timestamp = cursor.getRecord().getTimestamp(0);
                            Assert.assertTrue(ordered, timestamp >= previous);
                            previous = timestamp;
                        }
                        Assert.assertNotEquals(Long.MIN_VALUE, previous);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testScanRowsKeepTheRowsOfOneConsumer() throws Exception {
        // a scan records its frames for the one consumer that keeps its rows by frame row id: a second consumer that
        // asks fails as its execution is built, rather than replacing the frames the first one's row ids point into
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            try (TableScan scan = new TableScan(metadata, new TableScan.PageFrames() {
                @Override
                public void close() {
                }

                @Override
                public PageFrameCursor open(SqlExecutionContext executionContext) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void release() {
                }
            })) {
                Assert.assertNotNull(scan.retainRows(null, null, TableScan.Publishing.ANY_ORDER));
                final IntList columns = new IntList();
                columns.add(0);
                final IllegalStateException e = Assert.assertThrows(IllegalStateException.class, () -> scan.retainRows(columns, null, TableScan.Publishing.SCAN_ORDER));
                Assert.assertEquals("table scan rows are retained already", e.getMessage());
            }
        });
    }

    @Test
    public void testSmallScanRemainderGroupsAndTail() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE mod_groups (k LONG, id INT)", context);
            // Distinguish equal keys by id. The second group has an OR of 15 although every value is below 10.
            engine.execute("INSERT INTO mod_groups VALUES (1, 1), (2, 2), (3, 3), (4, 4),"
                    + " (8, 5), (7, 6), (8, 7), (7, 8), (9, 9), (0, 10), (1, 11)", context);
            final String sql = "SELECT k, id FROM mod_groups WHERE k % $1 = $2";
            context.getBindVariableService().setLong(0, 16);
            context.getBindVariableService().setLong(1, 0);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 3; pass++) {
                    if (pass == 1) {
                        engine.execute("INSERT INTO mod_groups VALUES (-17, 12), (NULL, 13), (16, 14),"
                                + " (9223372036854775807, 15), (-9223372036854775807, 16), (33, 17)", context);
                    } else if (pass == 2) {
                        // Reopen the same plan over multiple frames to exercise the worker path too.
                        context.changePageFrameSizes(4, 4);
                    }
                    for (long divisor : new long[]{16, -16, 10, 0, Numbers.LONG_NULL, Long.MAX_VALUE}) {
                        context.getBindVariableService().setLong(0, divisor);
                        for (long target : new long[]{0, 1, 2, 3, 4, 7, 8, -1, Numbers.LONG_NULL}) {
                            context.getBindVariableService().setLong(1, target);
                            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                            context.setQueryEngine(QueryEngine.BATCH);
                            TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                        }
                    }
                }
            } finally {
                context.getBindVariableService().clear();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testStringAggregationChargesValuesBeforeEmission() throws Exception {
        assertMemoryLeak(() -> {
            final String text = "abc".repeat(40);
            execute("create table strings as (select x, '" + text + "'::string s, '" + text + "'::varchar v from long_sequence(20000))");
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 16 * 1024 * 1024);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String column : new String[]{"s", "v"}) {
                    bindVariableService.setLong(0, 20_000);
                    final String sql = "select length(string_agg(case when test_latched_counter() then " + column + " end, ',')) n from strings where x <= $1";
                    try (RecordCursorFactory factory = select(sql)) {
                        TestLatchedCounterFunctionFactory.reset(null);
                        // explicit reads charge the two windows they hold, a batch of rows each, about 1 MiB of x and s,
                        // which mapped pages do not: the limit leaves the aggregation about the same 512 KiB
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isExplicitRead() ? 1_536 * 1024 : 512 * 1024);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isOutOfMemory());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        final long reads = TestLatchedCounterFunctionFactory.getCount();
                        Assert.assertTrue(column + " reads=" + reads, reads > 0 && reads < 10_000);
                        bindVariableService.setLong(0, 3);
                        assertFactory("n\n362\n", factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSupportArrayVarcharValuesSurviveCopies() throws Exception {
        // a copy moves the bytes of each value with its aux entry, the element ends included, and keeps the type that
        // each row of a column with open dimensions records
        assertMemoryLeak(() -> {
            final int type = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false);
            final String[] values = {"{x,NULL,\"\",❤️,多字节,𝄞z}", null, "{}", "{\"\"}", "{NULL}", "{" + "长".repeat(1_000) + ",b}"};
            final String[] rendered = {"{x,NULL,,❤️,多字节,𝄞z}", "NULL", "{}", "{}", "{NULL}", "{" + "长".repeat(1_000) + ",b}"};
            final int[] lengths = {6, -1, 0, 1, 1, 2};
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("a", type));
            final BatchCopier copier = new BatchCopier(metadata);
            final VarcharArrayParser parser = new VarcharArrayParser();
            try (BatchView source = new BatchView(1);
                 BatchView target = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                copier.clear(source);
                final ColumnBuffer buffer = source.getBuffer(0, type);
                for (String value : values) {
                    bindVariableService.clear();
                    if (value == null) {
                        bindVariableService.define(0, type, 0);
                    } else {
                        parser.of(value);
                        bindVariableService.setArray(0, parser);
                    }
                    buffer.append(bindVariableService.getFunction(0), null);
                }
                buffer.publish(source.getColumn(0), null);
                source.setRowCount(values.length);
                copier.append(source, 1, values.length, target);
                source.getColumn(0).mapIdentity(values.length - 1, -1);
                copier.append(source, 0, values.length, target);
                final DirectIntList mapping = source.getIntList(0);
                for (int row : new int[]{5, 0, 0, 3}) {
                    mapping.add(row);
                }
                source.getColumn(0).mapIndexed(mapping, 4, values.length);
                copier.append(source, 0, 4, target);
                source.getColumn(0).ofAbsent();
                copier.append(source, 0, 1, target);
                final int[] expected = {1, 2, 3, 4, 5, 5, 4, 3, 2, 1, 0, 5, 0, 0, 3, 1};
                Assert.assertEquals(expected.length, target.getRowCount());
                record.of(target);
                final StringSink sink = new StringSink();
                for (int i = 0; i < expected.length; i++) {
                    record.setRow(i);
                    final ArrayView array = record.getArray(0, type);
                    sink.clear();
                    io.questdb.cairo.arr.ArrayTypeDriver.arrayToPgWire(array, sink);
                    TestUtils.assertEquals(rendered[expected[i]], sink);
                    Assert.assertEquals(values[expected[i]] == null ? ColumnType.NULL : ColumnType.encodeArrayType(ColumnType.VARCHAR, 1, false), array.getType());
                    Assert.assertEquals(lengths[expected[i]], array.isNull() ? -1 : array.getDimLen(0));
                }
            } finally {
                parser.close();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testSupportErrorConcatAcceptsComputedArgumentsLikeLegacy() throws Exception {
        // every argument type concat() formats, computed and read from a column, NULL in the first row
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cv (
                        id INT, bo BOOLEAN, b BYTE, sh SHORT, ch CHAR, i INT, l LONG, f FLOAT, d DOUBLE, dt DATE, ts TIMESTAMP,
                        tn TIMESTAMP_NS, ip IPv4, s STRING, v VARCHAR, sy SYMBOL, u UUID, l256 LONG256, bin BINARY,
                        d8 DECIMAL(2, 1), d16 DECIMAL(4, 1), d32 DECIMAL(9, 2), d64 DECIMAL(18, 3), d128 DECIMAL(38, 4), d256 DECIMAL(76, 5)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO cv (id, ts) VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("""
                    INSERT INTO cv SELECT x::INT + 1, x % 2 = 0, (-128 + x)::BYTE, (-32_768 + x)::SHORT, 'ж', -2_147_483_647 + x::INT,
                        -9_223_372_036_854_775_807L + x, -1.5f * x, -0.0 - x, (x * 86_400_000)::DATE, '2024-01-01T01:00:00.000001Z'::TIMESTAMP + x,
                        '1969-12-31T23:59:59.999999999Z'::TIMESTAMP_NS + x, '255.255.255.254'::IPv4, 'é€😀' || x, ('é€😀' || x)::VARCHAR,
                        ('s' || x)::SYMBOL, '11111111-1111-1111-1111-11111111111' || x, rnd_long256(), rnd_bin(1, 1, 0),
                        (-9.9 + x)::DECIMAL(2, 1), (-999.9 + x)::DECIMAL(4, 1), (x - 10_000_000)::DECIMAL(9, 2),
                        (x - 1_000_000_000_000_000)::DECIMAL(18, 3), (1.5m * x)::DECIMAL(38, 4), (-2.5m * x)::DECIMAL(76, 5)
                    FROM long_sequence(2)
                    """);
            final String[] columns = {"bo", "b", "sh", "ch", "i", "l", "f", "d", "dt", "ts", "tn", "ip", "s", "v", "sy", "u", "l256", "bin",
                    "d8", "d16", "d32", "d64", "d128", "d256"};
            final StringSink computed = new StringSink();
            final StringSink read = new StringSink();
            for (int i = 0; i < columns.length; i++) {
                final String separator = i > 0 ? ", '|', " : "";
                computed.put(separator).put("CASE WHEN id > 1 THEN ").put(columns[i]).put(" END");
                read.put(separator).put(columns[i]);
            }
            assertBatchMatchesLegacy("SELECT id, concat(" + computed + ") c FROM cv");
            assertBatchMatchesLegacy("SELECT id, concat(" + read + ") c FROM cv");
            assertBatchMatchesLegacy("SELECT id, concat(NULL, CASE WHEN id > 1 THEN u END, NULL) c FROM cv");
            assertBatchMatchesLegacy("SELECT id, s || CASE WHEN id > 2 THEN d256 END c FROM cv");
        });
    }

    @Test
    public void testSupportErrorConcatRejectsArgumentTypesLikeLegacy() throws Exception {
        // legacy rejects an argument concat() cannot format as it initializes the call, so the error waits for the open
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ct AS (
                        SELECT x::INT id, rnd_geohash(5) g1, rnd_geohash(15) g3, rnd_geohash(30) g6, rnd_geohash(60) g12,
                        rnd_double_array(1, 0, 0, 2) arr, rnd_double_array(2, 0, 0, 2, 2) arr2, x l,
                        timestamp_sequence('2024-01-01', 3_600_000_000) ts
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[][] cases = {
                    // computed arguments of every type concat() has no format for
                    {"SELECT concat(CASE WHEN id > 0 THEN g1 END) FROM ct", "CASE", "GEOHASH(1c)"},
                    {"SELECT concat(CASE WHEN id > 0 THEN g3 END) FROM ct", "CASE", "GEOHASH(3c)"},
                    {"SELECT concat(CASE WHEN id > 0 THEN g6 END) FROM ct", "CASE", "GEOHASH(6c)"},
                    {"SELECT concat(CASE WHEN id > 0 THEN g12 END) FROM ct", "CASE", "GEOHASH(12c)"},
                    {"SELECT concat('x', rnd_geohash(10)) FROM ct", "rnd_geohash", "GEOHASH(2c)"},
                    {"SELECT concat(interval(ts, ts)) FROM ct", "interval", "INTERVAL"},
                    {"SELECT concat('x', CASE WHEN id > 0 THEN interval(ts, ts) END) FROM ct", "CASE", "INTERVAL"},
                    {"SELECT concat(CASE WHEN id > 0 THEN arr END) FROM ct", "CASE", "DOUBLE[]"},
                    {"SELECT concat(arr * 2) FROM ct", "*", "DOUBLE[]"},
                    {"SELECT concat(id, ARRAY[1.0, 2.0]) FROM ct", "[", "DOUBLE[]"},
                    {"SELECT concat(CASE WHEN id > 0 THEN arr2 END) FROM ct", "CASE", "DOUBLE[][]"},
                    {"SELECT concat(id, to_long128(l, l)) FROM ct", "to_long128", "LONG128"},
                    {"SELECT concat(id, current_schemas(id > 2)) FROM ct", "current_schemas", "text[]"},
                    {"SELECT id || CASE WHEN id > 0 THEN g6 END FROM ct", "CASE", "GEOHASH(6c)"},
                    // the first argument concat() rejects, in argument order
                    {"SELECT concat(g6, CASE WHEN id > 0 THEN arr END) FROM ct", "g6", "GEOHASH(6c)"},
                    {"SELECT concat(id, CASE WHEN id > 0 THEN arr END, g6) FROM ct", "CASE", "DOUBLE[]"},
                    // columns and constants
                    {"SELECT concat('x', g6) FROM ct", "g6", "GEOHASH(6c)"},
                    {"SELECT concat(arr2) FROM ct", "arr2", "DOUBLE[][]"},
                    {"SELECT concat(id, #sp052w) FROM ct", "#sp052w", "GEOHASH(6c)"},
                    // a filter, a key, an aggregate argument, a window key, a sub-query, a sort and no rows
                    {"SELECT count() FROM ct WHERE concat(CASE WHEN id > 0 THEN g6 END) = 'x'", "CASE", "GEOHASH(6c)"},
                    {"SELECT concat(CASE WHEN id > 0 THEN g6 END) k, count() FROM ct GROUP BY k", "CASE", "GEOHASH(6c)"},
                    {"SELECT count_distinct(concat(CASE WHEN id > 0 THEN g6 END)) FROM ct", "CASE", "GEOHASH(6c)"},
                    {"SELECT id, row_number() OVER (PARTITION BY concat(CASE WHEN id > 0 THEN arr END)) FROM ct", "CASE", "DOUBLE[]"},
                    {"SELECT * FROM (SELECT id, concat(CASE WHEN id > 0 THEN arr END) c FROM ct) WHERE id > 1", "CASE", "DOUBLE[]"},
                    {"SELECT id, concat(CASE WHEN id > 0 THEN arr END) c FROM ct ORDER BY id DESC LIMIT 2", "CASE", "DOUBLE[]"},
                    {"SELECT concat(CASE WHEN id > 0 THEN g1 END) FROM ct WHERE id > 5", "CASE", "GEOHASH(1c)"},
            };
            for (String[] c : cases) {
                assertSupportErrorOnBothEngines(c[0], c[0].indexOf(c[1]), "unsupported type: " + c[2]);
            }
            bindVariableService.clear();
            bindVariableService.setGeoHash(0, 0b10101, ColumnType.getGeoHashTypeWithBits(5));
            final String bound = "SELECT concat(id, $1) FROM ct";
            assertSupportErrorOnBothEngines(bound, bound.indexOf('$'), "unsupported type: GEOHASH(1c)");
            bindVariableService.clear();
            bindVariableService.define(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), 0);
            assertSupportErrorOnBothEngines(bound, bound.indexOf('$'), "unsupported type: DOUBLE[]");
            bindVariableService.clear();
        });
    }

    @Test
    public void testSupportSourceEchoVolatileArgumentsMatchLegacy() throws Exception {
        // an extension's function over random arguments draws each row's values once, in legacy's order
        assertMemoryLeak(() -> {
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                assertSameRandomResult("SELECT x, support_echo(rnd_int()) r, support_echo(rnd_str(3, 3, 1)) s, support_echo(rnd_symbol('a', 'b', 'c')) k,"
                        + " support_echo(rnd_uuid4()) u FROM long_sequence(3_000) WHERE support_echo(rnd_int(0, 9, 0)) > 3");
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsChargeNestedSymbolDictionary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nested_symbols AS (SELECT x, ('symbol-value-' || x)::SYMBOL many, 'one'::SYMBOL one FROM long_sequence(20_000))");
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            hooks.useSubqueryPlan = true;
            registerSupportSourceFunctions(engine, hooks);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String few = "SELECT r FROM support_rows('SELECT x, one FROM nested_symbols')";
                final String many = "SELECT r FROM support_rows('SELECT x, many FROM nested_symbols')";
                try (RecordCursorFactory limited = select(many); RecordCursorFactory baseline = select(few)) {
                    Assert.assertNull("tracker after compile", sqlExecutionContext.getMemoryTracker());
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024);
                    Assert.assertEquals(20_000, count(baseline, sqlExecutionContext));
                    Assert.assertNull("tracker after low-cardinality read", sqlExecutionContext.getMemoryTracker());
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> count(limited, sqlExecutionContext));
                    Assert.assertTrue(failure.isOutOfMemory());
                    TestUtils.assertContains(failure.getFlyweightMessage(), "query memory limit exceeded");
                    Assert.assertNull("tracker after failed read", sqlExecutionContext.getMemoryTracker());
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    Assert.assertEquals(20_000, count(limited, sqlExecutionContext));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testSupportSourceRowsResumeAfterWaits() throws Exception {
        // a cursor whose open and reads wait resumes them: the open opens one cursor, and a read keeps the rows it copied
        assertMemoryLeak(() -> {
            execute(allTypesTable(5_000, "HOUR"));
            final SupportSourceHooks hooks = new SupportSourceHooks();
            registerSupportSourceFunctions(engine, hooks);
            try {
                hooks.isOpenPaused = true;
                hooks.pausePeriod = 700;
                for (String sql : new String[]{
                        "SELECT * FROM support_rows('SELECT * FROM all_types')",
                        "SELECT a_symbol, count() c, sum(a_long) s FROM support_rows('SELECT * FROM all_types') GROUP BY a_symbol ORDER BY a_symbol",
                        "SELECT t.ts, r.a_symbol FROM all_types t JOIN support_rows('SELECT * FROM all_types') r ON r.ts = t.ts WHERE t.a_int > 0"
                }) {
                    final int opens = hooks.opens.get();
                    final int waits = hooks.waits.get();
                    assertSupportSourcePendingMatchesLegacy(sql, hooks.wakes);
                    // legacy's read and the batch read open a cursor each; the batch read waits at its open and at each 700th row
                    Assert.assertEquals(sql, opens + 2, hooks.opens.get());
                    Assert.assertEquals(sql, waits + 1 + 5_000 / 700, hooks.waits.get());
                }
                hooks.isOpenPaused = false;
                hooks.pausePeriod = 0;
                assertInjectedPendingMatches("SELECT a_symbol, a_long FROM support_rows('SELECT * FROM all_types') WHERE a_int > 0");
                Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testSupportSourceRowsResumeAndCloseWithinRecordFields() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nested_values (n LONG, s SYMBOL)");
            execute("INSERT INTO nested_values VALUES (1, 'first'), (2, 'second'), (3, NULL)");
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            final AtomicBoolean pause = new AtomicBoolean();
            final AtomicInteger recordReads = new AtomicInteger();
            final AtomicInteger longReads = new AtomicInteger();
            hooks.recordWrapper = root -> new Record() {
                private Record current;
                private final Record fields = new Record() {
                    @Override
                    public long getLong(int col) {
                        longReads.incrementAndGet();
                        return current.getLong(col);
                    }

                    @Override
                    public CharSequence getSymA(int col) {
                        if (current.getLong(0) == 2 && pause.getAndSet(false)) {
                            throw deferredWait(hooks.wakes);
                        }
                        return current.getSymA(col);
                    }
                };

                @Override
                public Record getRecord(int col) {
                    recordReads.incrementAndGet();
                    current = root.getRecord(col);
                    return current.getLong(0) == 3 ? null : fields;
                }
            };
            registerSupportSourceFunctions(engine, hooks);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select("SELECT r FROM support_rows('SELECT n, s FROM nested_values')")) {
                for (int execution = 0; execution < 2; execution++) {
                    pause.set(true);
                    recordReads.set(0);
                    longReads.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertEquals(2, recordReads.get());
                        Assert.assertEquals(2, longReads.get());
                        if (execution == 1) {
                            Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                            for (int i = 1; i <= 2; i++) {
                                final Record row = result.nextRow().getRecord(0);
                                Assert.assertEquals(i, row.getLong(0));
                                TestUtils.assertEquals(i == 1 ? "first" : "second", row.getSymA(1));
                            }
                            Assert.assertNull(result.nextRow().getRecord(0));
                            Assert.assertEquals(ResultBatch.Status.END, result.poll());
                            Assert.assertEquals(3, recordReads.get());
                            Assert.assertEquals(2, longReads.get());
                        }
                    }
                }
            } finally {
                TaskWait.enter(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testSupportSourceSymbolAggregateHasNoKernel() throws Exception {
        // legacy computes the SYMBOL aggregate of an extension whose dictionary does not prefer its keys; the batch engine,
        // which has no kernel for it, refuses the call at its position wherever a query has it, on one and four workers
        final FunctionFactory first = new FirstSymbolGroupByFunctionFactory() {
            @Override
            public String getSignature() {
                return "support_first_symbol(K)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                return new FirstSymbolGroupByFunction((SymbolFunction) args.getQuick(0)) {
                    @Override
                    public boolean supportsKeyValueAccess() {
                        return false;
                    }
                };
            }
        };
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("support-symbol-aggregate", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> {
                try (
                        CairoEngine db = new CairoEngine(configuration) {
                            @Override
                            public Iterable<FunctionFactory> getFunctionFactories() {
                                final ArrayList<FunctionFactory> functions = new ArrayList<>();
                                for (FunctionFactory factory : super.getFunctionFactories()) {
                                    functions.add(factory);
                                }
                                functions.add(first);
                                return functions;
                            }
                        };
                        SqlCompiler compiler = db.getSqlCompiler();
                        SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), workers)
                ) {
                    final FunctionFactoryDescriptor custom = db.getFunctionFactoryCache().getOverloadList("support_first_symbol").getQuick(0);
                    Assert.assertSame(first, custom.getImplementation());
                    Assert.assertNull(custom.getAggregateLowering());
                    TestUtils.setupWorkerPool(pool, db);
                    pool.start(LOG);
                    try {
                        db.execute(SUPPORT_SOURCE_SYMBOLS_TABLE, context);
                        registerSupportSourceFunctions(db, new SupportSourceHooks());
                        for (String sql : new String[]{
                                "SELECT x % 3 k, support_first_symbol(support_dynamic_symbol(s)) f FROM ds GROUP BY k ORDER BY k",
                                "SELECT x % 3 k, support_first_symbol(sy) f FROM ds GROUP BY k ORDER BY k",
                                "SELECT f, count() c FROM (SELECT x % 5 k, support_first_symbol(support_dynamic_symbol(s)) f FROM ds GROUP BY k) GROUP BY f ORDER BY f",
                                "SELECT support_first_symbol(support_dynamic_symbol(s)) f FROM ds",
                                "SELECT ts, support_first_symbol(sy) f FROM ds SAMPLE BY 1h",
                                "SELECT x, support_first_symbol(sy) f FROM ds WHERE x < 3_000 SAMPLE BY 1m FILL(PREV)",
                                "SELECT f, count() c, sum(x) s FROM (SELECT x, support_first_symbol(sy) f FROM ds GROUP BY x) GROUP BY f ORDER BY f",
                                "SELECT m.ts, support_first_symbol(s.sy) f FROM ds m WINDOW JOIN ds s RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW"
                        }) {
                            Assert.assertTrue(sql, printRows(compiler, context, sql, QueryEngine.LEGACY).lines().count() > 1);
                            context.setQueryEngine(QueryEngine.BATCH);
                            final SqlException refusal = Assert.assertThrows(sql, SqlException.class, () -> compiler.compile(sql, context));
                            Assert.assertEquals(sql, sql.indexOf("support_first_symbol"), refusal.getPosition());
                            TestUtils.assertEquals(sql, "the batch engine has no kernel for the aggregate function support_first_symbol(K)", refusal.getFlyweightMessage());
                        }
                    } finally {
                        pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                        db.execute("DROP TABLE ds", context);
                    }
                }
            });
        }
    }

    @Test
    public void testTableAliasSnapshotRowCounts() throws Exception {
        assertTableSnapshot("SELECT count() n FROM t a UNION ALL SELECT count() n FROM t b", "n\n1\n1\n", "n\n2\n2\n");
    }

    @Test
    public void testTableFunctionExpressionArgumentsRebind() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.setLong("n", -1);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory sequence = select("select x from long_sequence(abs(:n * 2L))");
                 RecordCursorFactory series = select("select generate_series x from generate_series(1L, abs(:n * 2L))")) {
                for (RecordCursorFactory factory : new RecordCursorFactory[]{sequence, series}) {
                    bindVariableService.setLong("n", -1);
                    assertFactory("x\n1\n2\n", factory);
                    bindVariableService.setLong("n", 2);
                    assertFactory("x\n1\n2\n3\n4\n", factory);
                }
            }
            assertBatchMatchesLegacy("select x from long_sequence(case when :n > 0 then 2L else ('bad'||:n)::long end)");
            assertBatchMatchesLegacy("select x from long_sequence(array_sum(array[abs(:n*1L)::double, 2d])::long)");
        });
    }

    @Test
    public void testTableParquetSkipsOnlyImpossibleRowGroups() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT, qty LONG, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT timestamp_sequence(0, 1000000L),"
                    + " CASE WHEN x BETWEEN 101 AND 200 THEN null ELSE x::INT END, x,"
                    + " CASE WHEN x <= 100 THEN 'A' ELSE 'Z' END FROM long_sequence(400)");
            execute("INSERT INTO t VALUES ('1970-01-02', 42, 1000, 'B')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01' WITH (bloom_filter_columns = 'k')");
            final String query = "SELECT v FROM t WHERE ";
            assertBatch(query + "v = 42", "v\n42\n42\n", null);
            Assert.assertEquals(3, rowGroupsSkipped(query + "qty = 42", QueryEngine.BATCH));
            assertBatchMatchesLegacy(query + "v BETWEEN 100 AND 202 ORDER BY ts DESC");
            assertBatchMatchesLegacy(query + "v IS NULL");
            Assert.assertEquals(3, rowGroupsSkipped(query + "v IS NULL", QueryEngine.BATCH));
            assertBatchMatchesLegacy(query + "v = 42 AND qty = 41");
            Assert.assertEquals(3, rowGroupsSkipped(query + "v = 42 AND qty = 41", QueryEngine.BATCH));
            assertBatchMatchesLegacy(query + "v = 42 OR qty = 350");
            Assert.assertEquals(0, rowGroupsSkipped(query + "v = 42 OR qty = 350", QueryEngine.BATCH));
            assertBatchMatchesLegacy(query + "k IN ('A', 'B')");
            Assert.assertEquals(3, rowGroupsSkipped(query + "k IN ('A', 'B')", QueryEngine.BATCH));
            bindVariableService.setInt(0, 42);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(query + "v = $1")) {
                final int[] bounds = {42, 350, 150, 999, Numbers.INT_NULL, 42};
                final long[] counts = {2, 1, 0, 0, 100, 2};
                for (int i = 0; i < bounds.length; i++) {
                    bindVariableService.setInt(0, bounds[i]);
                    final long skipped = rowGroupsSkipped(query + "v = $1", QueryEngine.LEGACY);
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    Assert.assertEquals(counts[i], count(factory, sqlExecutionContext));
                    Assert.assertEquals(skipped, ParquetRowGroupFilter.getRowGroupsSkipped());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTableSourceReleasesBoundArguments() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final long limit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            try {
                final String width = "length(($1::long)::symbol)";
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    bindVariableService.setLong(0, 123L);
                    for (String source : new String[]{
                            "sleep(" + width + " * 0.0)",
                            "long_sequence(" + width + ")",
                            "long_sequence(" + width + ", " + width + ", " + width + ")",
                            "generate_series(" + width + ", 5L)",
                            "generate_series(" + width + ", 5L, 1L)",
                            "generate_series(" + width + "::double, 5d)",
                            "generate_series(" + width + "::double, 5d, 1d)",
                            "generate_series(" + width + "::timestamp, 5::timestamp, 1L)",
                            "generate_series(" + width + "::timestamp, 5::timestamp, '1U')"
                    }) {
                        try (RecordCursorFactory factory = select("select * from " + source)) {
                            final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS);
                            for (int i = 0; i < 2; i++) {
                                Assert.assertEquals(source, source.startsWith("sleep") ? 1L : 3L, count(factory, sqlExecutionContext));
                                Assert.assertEquals(source, idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                            }
                        }
                    }
                    try (RecordCursorFactory factory = select("select * from sleep(" + width + " - 4d)")) {
                        final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS);
                        assertFactoryFails(factory, "sleep duration must be a finite non-negative number of seconds");
                        Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                        bindVariableService.setLong(0, 1234);
                        Assert.assertEquals(1, count(factory, sqlExecutionContext));
                        Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            }
        });
    }

    @Test
    public void testTableSourcesCloseEveryBoundArgument() throws Exception {
        assertMemoryLeak(() -> {
            final IntList positions = IntList.createWithValues(0, 1, 2);
            for (boolean sequence : new boolean[]{false, true}) {
                final IntList closed = new IntList();
                final RuntimeException first = new IllegalStateException("first bound close");
                final RuntimeException second = new IllegalStateException("second bound close");
                final ObjList<Function> args = new ObjList<>();
                for (int i = 0; i < 3; i++) {
                    final int index = i;
                    args.add(new LongFunction() {
                        @Override
                        public void close() {
                            closed.add(index);
                            if (index == 0) {
                                throw first;
                            }
                            if (index == 1) {
                                throw second;
                            }
                        }

                        @Override
                        public long getLong(Record record) {
                            return 1;
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    });
                }
                final RecordCursorFactory factory = sequence
                        ? new LongSequenceFunctionFactory().newInstance(0, args, positions, configuration, sqlExecutionContext).getRecordCursorFactory()
                        : new GenerateSeriesLongRecordCursorFactory(args.getQuick(0), args.getQuick(1), args.getQuick(2), positions);
                Assert.assertSame(first, Assert.assertThrows(RuntimeException.class, factory::close));
                Assert.assertArrayEquals(new Throwable[]{second}, first.getSuppressed());
                Assert.assertEquals(positions, closed);
                factory.close();
                Assert.assertEquals(positions, closed);
            }
        });
    }

    @Test
    public void testTaskGroupOwnerRunsTheTasksTheRuntimeHolds() throws Exception {
        // a runtime with workers but no thread holds every task it launches for a fiber that never mounts, as a runtime
        // holds a task that waits for a fiber slot: the consumer runs the drivers of the scan, and with them the tasks
        // that merge the latest rows they found, each claiming the run of a task the runtime owns, see
        // QueryTaskGroup.Task. The runtime then runs the tasks it held, which find nothing to run and park
        assertMemoryLeak(() -> {
            execute("CREATE TABLE task_group AS (SELECT x, CASE WHEN x % 13 = 0 THEN NULL ELSE x % 5_170 END k, "
                    + "('shared bytes ' || (x % 3))::VARCHAR v, (x / 127)::TIMESTAMP ts FROM long_sequence(16_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT x, k, v, ts FROM (SELECT * FROM task_group WHERE x > 0) LATEST ON ts PARTITION BY k, v";
            final StringSink expected = new StringSink();
            TestUtils.printSql(engine, sqlExecutionContext, sql, expected);
            final FiberRuntime runtime = new FiberRuntime(4, 4, 4, null);
            final QueryParallelFiberDispatcher dispatcher = new QueryParallelFiberDispatcher(engine, engine.getMessageBus(), runtime);
            final var previous = engine.getMessageBus().getQueryParallelFiberDispatcher();
            engine.getMessageBus().setQueryParallelFiberDispatcher(dispatcher);
            final Thread owner = Thread.currentThread();
            final AtomicInteger merges = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, _, _) -> {
                Assert.assertSame(owner, Thread.currentThread());
                merges.incrementAndGet();
            });
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "hash partitions choose latest rows");
                final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                for (int run = 0; run < 2; run++) {
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(engine, context, sql, actual);
                    TestUtils.assertEquals(expected, actual);
                }
                Assert.assertTrue(runtime.getLaunchCount(LaunchResult.LAUNCHED) > launches);
                Assert.assertTrue(merges.get() > 0);
                Assert.assertTrue(runtime.getOutstandingTaskCount() > 0);
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
                engine.getMessageBus().setQueryParallelFiberDispatcher(previous);
                runtime.beginQuiesce();
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
                    runtime.drain(8);
                }
                Misc.free(dispatcher);
                Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
            }
        });
    }

    @Test
    public void testUnorderedSetAggregatePartitions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT (x % 473)::int k, rnd_symbol('A', 'B', NULL) s, "
                    + "(x % 37)::decimal(30,0) d, (x % 5)::varchar v FROM long_sequence(7000))", context);
            engine.execute("CREATE TABLE b AS (SELECT (x % 257)::int k, rnd_symbol('B', 'A', NULL) s, "
                    + "(x % 19)::decimal(30,0) d, (x % 3)::varchar v FROM long_sequence(6000))", context);
            for (String op : new String[]{"UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"}) {
                final String keys = "SELECT k, s, d, v FROM a " + op + " SELECT k, s, d, v FROM b";
                final String count = "SELECT count() FROM (" + keys + ")";
                assertParallelMatchesLegacy(compiler, context, count);
                final String input = " FROM (SELECT k FROM a " + op + " SELECT k FROM b)";
                assertParallelMatchesLegacy(compiler, context, "SELECT k,count()" + input + " GROUP BY k ORDER BY k");
                assertParallelMatchesLegacy(compiler, context, "SELECT sum(k), min(d), max(d) FROM ("
                        + "SELECT k, d FROM a " + op + " SELECT k, d FROM b)");
                assertParallelMatchesLegacy(compiler, context, "SELECT sum(k) FROM (SELECT k FROM a " + op + " SELECT k FROM b)");
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + count, plan);
                // one driver merges the counts of the drivers, and restores the one dictionary of s for a UNION
                assertRunsInDrivers(plan.toString(), 4, "0 | S0  | Group By", "─Projection", "─Gather");
                for (String query : new String[]{"SELECT count()" + input, "SELECT sum(k)" + input, "SELECT k,count()" + input + " GROUP BY k"}) {
                    plan.clear();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + query, plan);
                    assertRunsInDrivers(plan.toString(), 4, "0 | S0  | Group By");
                    Assert.assertFalse(plan.toString(), plan.toString().contains("Ordered Gather"));
                }
            }
            assertParallelMatchesLegacy(compiler, context, "SELECT count() FROM (SELECT DISTINCT k, row_number() OVER (PARTITION BY k) % 2 p FROM a)");
        });
    }

    @Test
    public void testUpdateBatchCarriesTargetRowIdsAndEvaluatesAssignments() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x id, 0L v from long_sequence(4100))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    UpdateOperation update = compiler.compile("update t set v = id * 3 where id % 2 = 0", sqlExecutionContext).getUpdateOperation();
                    RecordCursor cursor = update.getFactory().getCursor(sqlExecutionContext)
            ) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                long id = 0;
                while (batch.ensureRows()) {
                    Assert.assertEquals(0, batch.contiguousAddress(0, 3));
                    while (batch.remaining() > 0) {
                        id += 2;
                        final Record record = batch.nextRow();
                        Assert.assertEquals(id - 1, record.getUpdateRowId());
                        Assert.assertEquals(id * 3, record.getLong(0));
                    }
                }
                Assert.assertEquals(4100, id);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWeightedAggregatesOfPartitionedGroups() throws Exception {
        // The partitioned GROUP BY over a join registers each group in scan order, then takes the value of the
        // partition that aggregated it: a weighted aggregate's NULL state (a negative weight) must not absorb it.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT (x % 4)::INT k, x % 16 lk, timestamp_sequence('2024-01-01', 1_800_000_000L) ts"
                    + " FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE r AS (SELECT x % 16 lk, (x * 37 % 101 - 50)::SHORT v, timestamp_sequence('2024-01-01', 1_800_000_000L) ts"
                    + " FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = "SELECT l.k, weighted_avg(r.v, abs(r.v)) a, weighted_stddev(r.v, abs(r.v)) s,"
                    + " weighted_stddev_rel(r.v, abs(r.v)) sr, weighted_stddev_freq(r.v, abs(r.v)) sf, sum((l.lk %% 10)::DECIMAL(4, 0)) n FROM l %s JOIN r ON r.lk = l.lk ORDER BY l.k";
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, context, "EXPLAIN " + String.format(sql, ""), plan);
            context.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.assertContains(plan, "Partial Group By");
            assertParallelMatchesLegacy(compiler, context, String.format(sql, ""));
            assertParallelMatchesLegacy(compiler, context, String.format(sql, "LEFT"));
            assertParallelMatchesLegacy(compiler, context, String.format(sql, "RIGHT"));
            // a negative weight still leaves its group NULL
            assertParallelMatchesLegacy(compiler, context, "SELECT l.k, weighted_avg(r.v, r.v) a, weighted_stddev_freq(r.v, r.v) sf"
                    + " FROM l JOIN r ON r.lk = l.lk ORDER BY l.k");
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT l.k, weighted_stddev_freq(r.v, abs(r.v)) sf FROM l JOIN r ON r.lk = l.lk"
                    + " WHERE l.k = 1", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertFalse(Double.isNaN(cursor.getRecord().getDouble(1)));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWriteTargetConversions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (id long, u uuid, addr ipv4, n varchar, s string, v varchar, d decimal(30,4), k symbol)");
            execute("insert into t (id,u,addr,n) values (1,'00000000-0000-0000-0000-000000000001','10.0.0.1','1.25'),(2,null,null,null)");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            Assert.assertEquals(2, update("update t set s=u, v=addr, d=n, k=substring(n,1,1)::char"));
            final String invalid = "update t set d=case when id=1 then '81.75'::varchar else 'broken'::varchar end";
            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> update(invalid));
            TestUtils.assertContains(error.getFlyweightMessage(), "broken");
            Assert.assertEquals(invalid.indexOf("case"), error.getPosition());
            try (RecordCursorFactory factory = select("select id,s,v,d,k from t where id=1")) {
                assertFactory("id\ts\tv\td\tk\n1\t00000000-0000-0000-0000-000000000001\t10.0.0.1\t1.2500\t1\n", factory);
            }
            try (RecordCursorFactory factory = select("select count() n from t where id=2 and s is null and v is null and d is null and k is null")) {
                assertFactory("n\n1\n", factory);
            }
            bindVariableService.setStr("addr", "10.0.0.2");
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 InsertOperation insert = compiler.compile("insert into t (id,s,v) values (3,:addr::ipv4,:addr::ipv4)", sqlExecutionContext).popInsertOperation();
                 var method = insert.createMethod(sqlExecutionContext)) {
                method.execute(sqlExecutionContext);
                bindVariableService.setStr("addr", "10.0.0.3");
                method.execute(sqlExecutionContext);
                method.commit();
            }
            try (RecordCursorFactory factory = select("select s,v from t where id=3 order by s")) {
                assertFactory("s\tv\n10.0.0.2\t10.0.0.2\n10.0.0.3\t10.0.0.3\n", factory);
            }
        });
    }
}
