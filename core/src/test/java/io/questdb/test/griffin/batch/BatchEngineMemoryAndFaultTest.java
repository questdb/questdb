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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.bind.VarcharBindVariable;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.groupby.IsLongOrderedGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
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
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;


public class BatchEngineMemoryAndFaultTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateHdrAllocateNothingPerRowBatchOrGroup() throws Exception {
        // the histogram kernels allocate on the Java heap neither per row, nor per batch, nor per group, whose ranges
        // shift and grow without exceptions: an execution over eight times the rows and the groups allocates what one
        // over the rows does. The aggregation runs on one driver, whose kernels update every row, and the larger tables
        // run first, as the compiler queues the methods of the kernels while the rows they read warm them up
        assertMemoryLeak(() -> {
            // one partition each, which the scan reads with the same objects
            execute(aggregateHdrTable("hdr_small", 10_000, "DAY"));
            execute(aggregateHdrTable("hdr_large", 80_000, "DAY"));
            final String[] shapes = {
                    "SELECT approx_median(d), approx_percentile(d, 0.9, 4), approx_percentile(l, 0.5, 5), approx_percentile(d, ARRAY[0.1, 0.9], 2), "
                            + "approx_median(p, 3) FROM %s",
                    "SELECT id %% %d g, approx_median(d, 3), approx_percentile(d, 0.99, 0), approx_percentile(l, 0.99, 1), approx_median(p, 5), "
                            + "approx_percentile(l, ARRAY[0.5], 4), approx_percentile(d, ARRAY[0.25, 0.75], 5) FROM %s"
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 1; t >= 0; t--) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        final String sql = shape.startsWith("SELECT id")
                                ? String.format(shape, t == 0 ? 1_000 : 8_000, t == 0 ? "hdr_small" : "hdr_large")
                                : String.format(shape, t == 0 ? "hdr_small" : "hdr_large");
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getDouble(1);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateHdrMemoryLimitFailsAndFrees() throws Exception {
        // histograms past the query memory limit, which an aggregation of the same rows without them stays under, fail
        // the query with the tracker's error, leak nothing, and the query runs again without the limit
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hdr AS (SELECT x l, x * 1.5 d FROM long_sequence(200_000))");
            final String sql = "SELECT approx_median(l, 5) a, approx_percentile(d, 0.5, 5) b FROM hdr";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try {
                assertQuery("SELECT count(), sum(l) FROM hdr").noRandomAccess().expectSize().returns("count\tsum\n200000\t20000100000\n");
                TestUtils.assertContains(aggregateSeqFailure(sql), "query memory limit exceeded");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(100_000.0, cursor.getRecord().getDouble(0), 2.0);
                        Assert.assertEquals(150_000.0, cursor.getRecord().getDouble(1), 3.0);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateKernelAllocatesNothingPerBatch() throws Exception {
        // the kernels, their arguments and the store of their groups allocate nothing per row or per batch: an execution
        // over eight times the rows allocates what one over the rows does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small AS (SELECT x id, (x % 7)::INT k, rnd_long() v, rnd_double() d, rnd_byte() b FROM long_sequence(10_000))");
            execute("CREATE TABLE large AS (SELECT x id, (x % 7)::INT k, rnd_long() v, rnd_double() d, rnd_byte() b FROM long_sequence(80_000))");
            final String[] shapes = {
                    "SELECT count(), sum(v), avg(d), min(d), max(v), ksum(d) FROM %s",
                    "SELECT k, count(), sum(v), avg(d), min(d), bit_xor(v) FROM %s",
                    "SELECT k, sum(v * 2), avg(d) FROM %s WHERE id %% 3 = 0",
                    "SELECT k, sum(b), count(b) FROM %s"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "small" : "large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT a_varchar, a_long, count() c, string_agg(a_string, ',') s FROM all_types";
            try {
                final String expected = computeAggregateMemoryLimitExpected();
                try (RecordCursorFactory factory = select(sql)) {
                    for (long limit : new long[]{1_024, 1_024 * 1_024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getVarcharA(0);
                            }
                            Assert.fail("expected the memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                    TestUtils.assertEquals(expected, printSorted(factory, true));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateOrderedAllocatesNothingPerBatch() throws Exception {
        // the kernels that keep a value by its row's token, their tokens and their input tables, the demand pass of a
        // value that can fail, which computes it for the rows the kernel reads alone, and the update of one row at a
        // time allocate nothing per row or per batch: a value that fails at a row no kernel reads is not computed
        assertMemoryLeak(() -> {
            // a table of one partition, whose scan allocates nothing per partition
            execute(AGGREGATE_ORDERED_TABLE.formatted("small", 10_000, ""));
            execute(AGGREGATE_ORDERED_TABLE.formatted("large", 80_000, ""));
            final String[] shapes = {
                    "SELECT first(v), last(d), first_not_null(i), last_not_null(d), arg_max(d, w), arg_min(v, d), bool_and(t) FROM ",
                    "SELECT k, first(v), last(d), first_not_null(i), arg_max(d, w), arg_min(ts, d), bool_or(t) FROM ",
                    "SELECT h, last(v * 2), arg_max(a, w) FROM ",
                    "SELECT k, first(" + AGGREGATE_ORDERED_FAILS_OFTEN + ") FROM ",
                    // arguments that draw random values
                    "SELECT k, first(rnd_int()), last(rnd_long()), arg_max(rnd_double(), id), bool_or(rnd_boolean()) FROM ",
                    "SELECT k, last(r), arg_min(r, id) FROM (SELECT k, id, rnd_int() r FROM %s)"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        final String table = t == 0 ? "small" : "large";
                        try (RecordCursorFactory factory = select(shape.contains("%s") ? shape.formatted(table) : shape + table)) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParBufferedBatchesFitTheQueryBudget() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE budget_keys AS (SELECT rnd_int(0, 15, 11) k, x::DOUBLE d, (x % 10)::DECIMAL(4, 0) n,"
                    + " timestamp_sequence(0, 1000) ts FROM long_sequence(256000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final int[] keys = readIntColumn(compiler, context, "budget_keys", "k");
            final HashMap<Integer, double[]> sumD = new HashMap<>();
            final HashMap<Integer, long[]> cntAndSumN = new HashMap<>();
            for (int i = 0; i < keys.length; i++) {
                final int k = keys[i];
                final long x = i + 1L;
                sumD.computeIfAbsent(k, ignored -> new double[1])[0] += (double) x;
                final long[] acc = cntAndSumN.computeIfAbsent(k, ignored -> new long[2]);
                acc[0]++;
                acc[1] += x % 10;
            }
            final StringSink sink = new StringSink();
            sink.put("k\tsum\tcount\tsum1\n");
            for (Map.Entry<Integer, long[]> e : cntAndSumN.entrySet()) {
                final int k = e.getKey();
                final long[] acc = e.getValue();
                sink.put(k).put('\t');
                appendDouble(sink, sumD.get(k)[0]);
                sink.put('\t').put(acc[0]).put('\t').put(acc[1]).put('\n');
            }
            assertBatchAggregateParRowsWithinBudgets(compiler, context, "SELECT k, sum(d), count(), sum(n) FROM budget_keys",
                    sortedRows(sink), 64L << 20, 2L << 20, 64L << 20);
        });
    }

    @Test
    public void testAggregateParComputedTextFitsWorkerBudget() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("group-partitions", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final int rows = 6_000;
            engine.execute("CREATE TABLE agwide AS (SELECT x id, (x % 4)::INT k, 0::INT single_key, x::DOUBLE d FROM long_sequence(" + rows + "))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String key : new String[]{"k", "single_key"}) {
                    final boolean single = key.equals("single_key");
                    final long limit = (single ? 32L : 2L) << 20;
                    final String sql = "SELECT " + key + ", avg(d), first(d), count(rpad(id::VARCHAR, 2048, 'p')) FROM " + aggregateParUnion("agwide", rows / 2);
                    final StringSink expected = new StringSink();
                    expected.put(key).put("\tavg\tfirst\tcount\n");
                    if (single) {
                        expected.put(0).put('\t').put(3000.5).put('\t').put(1.0).put('\t').put(6_000).put('\n');
                    } else {
                        expected.put(0).put('\t').put(3002.0).put('\t').put(4.0).put('\t').put(1_500).put('\n');
                        expected.put(1).put('\t').put(2999.0).put('\t').put(1.0).put('\t').put(1_500).put('\n');
                        expected.put(2).put('\t').put(3000.0).put('\t').put(2.0).put('\t').put(1_500).put('\n');
                        expected.put(3).put('\t').put(3001.0).put('\t').put(3.0).put('\t').put(1_500).put('\n');
                    }
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink actual = new StringSink();
                        final long before = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, actual));
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual.toString()));
                        // the drivers that find the groups and those that read them, each started once (in io mode async
                        // file opens and reads resume their fibers across the two union branches)
                        final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) - before;
                        Assert.assertTrue("launches=" + launches, launches <= (isExplicitRead() ? 40 : 8));
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParGrowingGroupsStayWithinTheQueryBudget() throws Exception {
        final CairoConfiguration frameConfiguration = new CairoConfigurationWrapper(configuration) {
            @Override
            public int getSqlPageFrameMaxRows() {
                return 16384;
            }

            @Override
            public int getSqlPageFrameMinRows() {
                return 2048;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("growing-groups", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, frameConfiguration, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE growing_keys AS (SELECT (CASE WHEN x % 40009 = 0 THEN NULL WHEN x <= 4096 THEN x "
                    + "WHEN x BETWEEN 70000 AND 86000 OR x > 86000 AND x % 53 = 0 THEN x + 8192 WHEN x = 240101 THEN -17 ELSE x * 7919 % 4096 END)::INT k, "
                    + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 1.0E9 WHEN 2 THEN -1.0E9 ELSE x * 0.125 END d, (x % 10)::DECIMAL(4, 0) n, "
                    + "timestamp_sequence(0, 25000) ts FROM long_sequence(262144)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final HashMap<Integer, double[]> sumD = new HashMap<>();
            final HashMap<Integer, long[]> accMap = new HashMap<>();
            for (int x = 1; x <= 262_144; x++) {
                final int k;
                if (x % 40_009 == 0) {
                    k = Numbers.INT_NULL;
                } else if (x <= 4_096) {
                    k = x;
                } else if ((x >= 70_000 && x <= 86_000) || (x > 86_000 && x % 53 == 0)) {
                    k = x + 8_192;
                } else if (x == 240_101) {
                    k = -17;
                } else {
                    k = (int) ((x * 7_919L) % 4_096);
                }
                final long[] acc = accMap.computeIfAbsent(k, ignored -> new long[3]);
                acc[0]++;
                acc[1] += x % 10;
                final int m5 = x % 5;
                if (m5 != 0) {
                    final double d = m5 == 1 ? 1.0e9 : m5 == 2 ? -1.0e9 : x * 0.125;
                    sumD.computeIfAbsent(k, ignored -> new double[1])[0] += d;
                    acc[2] = 1;
                }
            }
            final StringSink sink = new StringSink();
            sink.put("k\tsum\tcount\tsum1\n");
            for (Map.Entry<Integer, long[]> e : accMap.entrySet()) {
                final int k = e.getKey();
                final long[] acc = e.getValue();
                sink.put(k).put('\t');
                appendDouble(sink, acc[2] == 0 ? Double.NaN : sumD.get(k)[0]);
                sink.put('\t').put(acc[0]).put('\t').put(acc[1]).put('\n');
            }
            final String sql = "SELECT k, sum(d), count(), sum(n) FROM growing_keys";
            assertBatchAggregateParRowsWithinBudgets(compiler, context, sql, sortedRows(sink), 0, 16L << 20, -16L << 10, 8L << 20, 0);
        });
    }

    @Test
    public void testAggregateParKeylessOrderedMorselsReopenWithinTheQueryBudget() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 256);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE prefix_states AS (SELECT x id, rnd_double() d, (x * 10L)::TIMESTAMP ts "
                    + "FROM long_sequence(262144)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String aggregate = "SELECT sum(d), avg(d), ksum(d), nsum(d), stddev(d), var_pop(d), skewness(d), kurtosis_samp(d) "
                    + "FROM prefix_states";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (SqlExecutionContextImpl one = aggregateParContext(engine, context, 0)) {
                one.setQueryEngine(QueryEngine.BATCH);
                for (boolean filtered : new boolean[]{false, true}) {
                    final String sql = filtered ? aggregate + " WHERE id > 256" : aggregate;
                    // the buffers of a driver for one batch, and the states of two of the 1,024 morsels
                    final int limitKiB = filtered ? 80 : 24;
                    final long[] expected;
                    try (RecordCursorFactory parallel = compiler.compile(sql, context).getRecordCursorFactory()) {
                        expected = aggregateParKeylessBits(parallel, context);
                    }
                    try (RecordCursorFactory factory = compiler.compile(sql, one).getRecordCursorFactory()) {
                        // the first execution pays for all of it, those after one that ended well not for what they find
                        for (int kib : new int[]{8, limitKiB, limitKiB, 0}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, kib * 1024L);
                            if (kib == 8) {
                                try {
                                    aggregateParKeylessBits(factory, one);
                                    Assert.fail("expected query memory limit");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                }
                            } else {
                                Assert.assertArrayEquals(expected, aggregateParKeylessBits(factory, one));
                            }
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
    public void testAggregateParManyGroupsReopenWithinTheQueryBudget() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE agslots AS (SELECT *, "
                    + "CASE WHEN id % 19 = 0 THEN NULL ELSE concat('variable width key with a trailing integer ', id % 2500)::VARCHAR END name "
                    + "FROM (" + aggregateParTableQuery(20_000) + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String source = aggregateParUnion("agslots", 10_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context);
                 SqlExecutionContextImpl other = aggregateParContext(engine, context, 2)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                other.setQueryEngine(QueryEngine.BATCH);
                final String[] names = new String[20_000];
                final String[] decs = new String[20_000];
                final String[] syms = new String[20_000];
                final double[] ds = new double[20_000];
                final long[] vs = new long[20_000];
                final StringSink decSink = new StringSink();
                try (RecordCursorFactory scan = compiler.compile("SELECT name, dec, s, d, v FROM agslots", serial).getRecordCursorFactory();
                     RecordCursor cursor = scan.getCursor(serial)) {
                    final Record record = cursor.getRecord();
                    final RecordMetadata meta = scan.getMetadata();
                    int idx = 0;
                    while (cursor.hasNext()) {
                        final Utf8Sequence nm = record.getVarcharA(0);
                        names[idx] = nm == null ? "" : nm.toString();
                        decSink.clear();
                        CursorPrinter.printColumn(record, meta, 1, decSink, false);
                        decs[idx] = decSink.toString();
                        final CharSequence sym = record.getSymA(2);
                        syms[idx] = sym == null ? "" : sym.toString();
                        ds[idx] = record.getDouble(3);
                        vs[idx] = record.getLong(4);
                        idx++;
                    }
                    Assert.assertEquals(20_000, idx);
                }
                for (String key : new String[]{"name", "name, dec, s"}) {
                    final String sql = "SELECT " + key + ", sum(d), avg(d), first(v), last(v), count() FROM " + source;
                    final boolean composite = key.contains(",");
                    final HashMap<String, double[]> dAcc = new HashMap<>();
                    final HashMap<String, long[]> lAcc = new HashMap<>();
                    for (int i = 0; i < 20_000; i++) {
                        final String gk = composite ? names[i] + "\t" + decs[i] + "\t" + syms[i] : names[i];
                        long[] la = lAcc.get(gk);
                        if (la == null) {
                            la = new long[]{0L, vs[i], vs[i], 0L};
                            lAcc.put(gk, la);
                            dAcc.put(gk, new double[]{0.0});
                        }
                        la[0]++;
                        la[2] = vs[i];
                        if (Numbers.isFinite(ds[i])) {
                            dAcc.get(gk)[0] += ds[i];
                            la[3]++;
                        }
                    }
                    final StringSink expSink = new StringSink();
                    expSink.put(composite ? "name\tdec\ts" : "name").put("\tsum\tavg\tfirst\tlast\tcount\n");
                    for (Map.Entry<String, long[]> e : lAcc.entrySet()) {
                        final String gk = e.getKey();
                        final long[] la = e.getValue();
                        final double sVal = la[3] == 0 ? Double.NaN : dAcc.get(gk)[0];
                        final double aVal = la[3] == 0 ? Double.NaN : sVal / la[3];
                        expSink.put(gk).put('\t');
                        appendDouble(expSink, sVal);
                        expSink.put('\t');
                        appendDouble(expSink, aVal);
                        expSink.put('\t').put(la[1]).put('\t').put(la[2]).put('\t').put(la[0]).put('\n');
                    }
                    final String expected = sortedRows(expSink);
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink actual = new StringSink();
                        Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                        Assert.assertNull(context.getMemoryTracker());
                        if (composite) {
                            // The composite key's directory and state grow beyond the initial allocations.
                            Assert.assertNull(sql, memoryFloorRows(factory, context, 1L << 20, actual));
                        }
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, 32L << 20, actual));
                        assertWithinNumericRule(expected, sortedRows(actual));
                        try (RecordCursor held = factory.getCursor(context); RecordCursor concurrent = factory.getCursor(other)) {
                            for (RecordCursor cursor : new RecordCursor[]{concurrent, held}) {
                                actual.clear();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                assertWithinNumericRule(expected, sortedRows(actual));
                            }
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParRepeatedKeysKeepWholeBatchesWithBudgetedTextArguments() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Each hour supplies 1,800 rows of the same key. The variable argument forces multiple worker slices.
            engine.execute("CREATE TABLE sliced_text AS (SELECT (x % 1)::INT k, x::DOUBLE d, x % 3 <> 0 keep, (x % 10)::DECIMAL(4, 0) n,"
                    + " timestamp_sequence(0,2000000) ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            double sumAllD = 0;
            double sumKeepD = 0;
            long sumAllN = 0;
            long sumKeepN = 0;
            long keepCount = 0;
            for (int x = 1; x <= 9_000; x++) {
                sumAllD += x;
                sumAllN += x % 10;
                if (x % 3 != 0) {
                    sumKeepD += x;
                    sumKeepN += x % 10;
                    keepCount++;
                }
            }
            final String literal = "'" + "w".repeat(100_000) + "'::VARCHAR";
            final String[][] cases = {
                    {"SELECT k,sum(d),count(" + literal + "),sum(n) FROM sliced_text",
                            formatSlicedTextRow(sumAllD, 9_000, sumAllN)},
                    {"SELECT k,sum(d),count(d),sum(n) FROM sliced_text WHERE keep",
                            formatSlicedTextRow(sumKeepD, keepCount, sumKeepN)},
                    {"SELECT k,sum(d) FILTER (WHERE keep),count(d),sum(n) FROM sliced_text",
                            formatSlicedTextRow(sumKeepD, 9_000, sumAllN)},
                    {"SELECT k,sum(d),count(" + literal + ") FILTER (WHERE keep),sum(n) FROM sliced_text",
                            formatSlicedTextRow(sumAllD, keepCount, sumAllN)}
            };
            for (String[] item : cases) {
                final String sql = item[0];
                final String expected = item[1];
                Assert.assertEquals(0, aggregateParLegacyCalls(engine, compiler, context, sql));
                TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (long limit : new long[]{0, 2L << 20, 4L << 20, 2L << 20, 0}) {
                        Assert.assertNotNull(memoryFloorRows(factory, context, limit, actual));
                        TestUtils.assertEquals("budget " + limit, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testAggregateParRotatedKeyBatchesKeepChangedRowsWithinTheQueryBudget() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // The HOUR boundary interrupts a key cycle. One changed interior row and then new groups invalidate it.
            engine.execute("CREATE TABLE rotating_keys AS (SELECT id, k::INT ki, k::LONG kl, d, n, ts FROM ("
                    + "SELECT x id, CASE WHEN x = 145301 THEN -7 WHEN x BETWEEN 195001 AND 196500 THEN x + 100000 "
                    + "WHEN x % 257 = 0 THEN NULL ELSE x % 257 END k, "
                    + "CASE x % 3 WHEN 0 THEN -1.0E9 WHEN 1 THEN 1.0E9 ELSE x::DOUBLE END d, (x % 10)::DECIMAL(4, 0) n, "
                    + "timestamp_sequence(0, 20000) ts FROM long_sequence(242321))) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final HashMap<Long, double[]> sumD = new HashMap<>();
            final HashMap<Long, long[]> accMap = new HashMap<>();
            for (int x = 1; x <= 242_321; x++) {
                final long k = x == 145_301 ? -7L
                        : (x >= 195_001 && x <= 196_500) ? x + 100_000L
                          : (x % 257 == 0 ? Numbers.LONG_NULL : x % 257L);
                final double d = x % 3 == 0 ? -1.0e9 : x % 3 == 1 ? 1.0e9 : (double) x;
                sumD.computeIfAbsent(k, ignored -> new double[1])[0] += d;
                long[] acc = accMap.get(k);
                if (acc == null) {
                    acc = new long[]{0L, x, x, 0L};
                    accMap.put(k, acc);
                }
                acc[0]++;
                if (x < acc[1]) {
                    acc[1] = x;
                }
                if (x > acc[2]) {
                    acc[2] = x;
                }
                acc[3] += x % 10;
            }
            for (String key : new String[]{"ki", "kl"}) {
                final StringSink sink = new StringSink();
                sink.put(key).put("\tsum\tcount\tmin\tmax\tsum1\n");
                for (Map.Entry<Long, long[]> e : accMap.entrySet()) {
                    final long k = e.getKey();
                    final long[] acc = e.getValue();
                    sink.put(k).put('\t');
                    appendDouble(sink, sumD.get(k)[0]);
                    sink.put('\t').put(acc[0]).put('\t').put(acc[1]).put('\t').put(acc[2]).put('\t').put(acc[3]).put('\n');
                }
                final String sql = "SELECT " + key + ", sum(d), count(), min(id), max(id), sum(n) FROM rotating_keys";
                assertBatchAggregateParRowsWithinBudgets(compiler, context, sql, sortedRows(sink), 0, 64L << 20, 2L << 20, 0);
            }
        });
    }

    @Test
    public void testAggregateSeqAllocateNothingPerBatch() throws Exception {
        // the kernels of the sequence families allocate on the Java heap neither per row nor per batch: over the same
        // values, an execution over eight times the rows allocates what one over the rows does. The aggregation runs on
        // one driver, whose kernels update every row, as the number of drivers that take part in a parallel one varies by
        // execution, and the histograms take values within their initial range, past which a histogram grows
        // through an exception of each partial state's own.
        assertMemoryLeak(() -> {
            // one partition each, which the scan reads with the same objects
            execute(aggregateSeqTable("seq_small", 10_000, "DAY"));
            execute(aggregateSeqTable("seq_large", 80_000, "DAY"));
            final String[] shapes = {
                    "SELECT string_agg(st, ','), isOrdered(l), percentile_cont(d, 0.5), percentile_disc(d, ARRAY[0.1, 0.9]), approx_percentile(p %% 1_000, 0.5), "
                            + "array_agg(d), sparkline(d), twap(d, ts) FROM %s",
                    "SELECT k, string_agg(vc, ','), isOrdered(x4), percentile_disc(l, 0.5), approx_percentile(p %% 1_000, ARRAY[0.5]), array_agg(arr), "
                            + "array_elem_sum(arr), array_elem_avg(arr2), array_elem_max(arr2), sparkline(d, 0, 10, 3), twap(d, ts) FROM %s"
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "seq_small" : "seq_large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        // the percentile of each group
                                        cursor.getRecord().getDouble(shape.startsWith("SELECT k") ? 3 : 2);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateSetsAllocateNothingPerBatch() throws Exception {
        // the kernels of the set families allocate on the Java heap neither per row nor per batch: over the same
        // values, an execution over eight times the rows allocates what one over the rows does
        assertMemoryLeak(() -> {
            // one partition each, which the scan reads with the same objects
            execute(aggregateSetsTable("sets_small", 10_000, "DAY"));
            execute(aggregateSetsTable("sets_large", 80_000, "DAY"));
            final String[] shapes = {
                    "SELECT count_distinct(i), count_distinct(vc), approx_count_distinct(l), mode(st), min(vc), max(st) FROM %s",
                    "SELECT k, count_distinct(i), count_distinct(st), approx_count_distinct(s), mode(l), mode(vc), string_distinct_agg(s, ',') FROM %s",
                    "SELECT k, count_distinct(u), count_distinct(w), count_distinct(x4), mode(d), mode(t), mode(s), string_distinct_agg(st, ',') FROM %s WHERE id %% 3 = 0"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    // Alternate the two sizes so both see the same warm-up of the shared cursor and kernels.
                    final long[] leastAllocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                    try (RecordCursorFactory small = select(String.format(shape, "sets_small"));
                         RecordCursorFactory large = select(String.format(shape, "sets_large"))) {
                        for (int execution = 0; execution < 8; execution++) {
                            for (int t = 0; t < 2; t++) {
                                final RecordCursorFactory factory = t == 0 ? small : large;
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateStatsAllocateNothingPerBatch() throws Exception {
        // the statistical kernels, the input tables of the calls of several arguments and GROUPING() allocate nothing per
        // row or per batch: an execution over eight times the rows allocates what one over the rows does
        assertMemoryLeak(() -> {
            // tables of one partition: a scan allocates per partition it opens
            execute("CREATE TABLE small AS (" + aggregateStatsTableQuery(10_000) + ")");
            execute("CREATE TABLE large AS (" + aggregateStatsTableQuery(80_000) + ")");
            final String[] shapes = {
                    "SELECT stddev(y), skewness_samp(y), kurtosis(y), corr(y, z), weighted_stddev(y, w), vwap(y, w), haversine_dist_deg(lat, lon, pt) FROM %s",
                    "SELECT k, var_pop(y), covar_samp(y, z), regr_slope(y, z), weighted_avg(y, w), haversine_dist_deg(lat, lon, pt) FROM %s",
                    "SELECT k, regr_r2(y * 2, z), stddev(i) FROM %s WHERE id %% 3 = 0",
                    "SELECT k, s, grouping_id(k, s), corr(y, z) FROM %s GROUP BY ROLLUP(k, s)"
            };
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "small" : "large"))) {
                            // every shape's last column is a DOUBLE aggregate
                            final int last = factory.getMetadata().getColumnCount() - 1;
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getDouble(last);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
            }
        });
    }

    @Test
    public void testAggregateStoreUpdatesAllocateNothingPerRow() throws Exception {
        // once warm, an aggregation adds its rows to their groups without a heap allocation, whatever holds the groups:
        // a map by key, the single group, a map per grouping set, the groups of each SAMPLE BY bucket. A filter keeps a
        // quarter of the rows, then half of them, of the same batches, so the executions differ in the rows the
        // aggregate reads alone: the second reads 50,000 rows more and allocates less than a byte for each of them, while
        // an allocation per row takes at least 16. The least of the executions counts, as the VM allocates once in a while
        // for itself, when it compiles the handles of native calls
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE aggregate_rows AS (
                        SELECT x, (x % 100)::INT m, (x % 7)::INT k, (x % 3)::INT j, x::DOUBLE d, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // the groups: 7 keys, the single group, 21 + 7 + 1 rolled-up groups, 56 hours of 7 keys
            final String[][] queries = {
                    {"SELECT k, sum(d), count(*), min(x) FROM aggregate_rows WHERE m < $1", "7"},
                    {"SELECT sum(d), count(*), max(x) FROM aggregate_rows WHERE m < $1", "1"},
                    {"SELECT k, j, sum(d), count(*) FROM aggregate_rows WHERE m < $1 GROUP BY ROLLUP(k, j)", "29"},
                    {"SELECT ts, k, sum(d), count(*) FROM aggregate_rows WHERE m < $1 SAMPLE BY 1h", "392"}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String[] query : queries) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 25);
                    try (RecordCursorFactory factory = select(query[0])) {
                        final long[] allocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                        for (int pass = 0; pass < 5; pass++) {
                            for (int share = 0; share < 2; share++) {
                                bindVariableService.setInt(0, share == 0 ? 25 : 50);
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long groups = 0;
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        groups++;
                                    }
                                }
                                allocated[share] = Math.min(allocated[share], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                Assert.assertEquals(query[0], Long.parseLong(query[1]), groups);
                            }
                        }
                        Assert.assertTrue(query[0] + ": " + allocated[0] + " then " + allocated[1], allocated[1] < allocated[0] + 50_000);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateTextAllocatesNothingPerBatch() throws Exception {
        // the kernels of the ordered families of variable-size values copy values into the heap of their aggregation,
        // never onto the Java heap: over the same values, an execution over eight times the rows allocates what one
        // over the rows does, by batches, by the demand pass of a value that can fail and by one row at a time
        assertMemoryLeak(() -> {
            // a table of one partition each, whose scan allocates nothing per partition
            execute(AGGREGATE_TEXT_TABLE.formatted("small", 10_000, ""));
            execute(AGGREGATE_TEXT_TABLE.formatted("large", 80_000, ""));
            final String[] shapes = {
                    "SELECT first(st), last(vc), first_not_null(a1), last_not_null(a2), arg_max(vc, d), arg_min(vc, n) FROM ",
                    "SELECT k, first(vc), last(st), first_not_null(vc), last_not_null(a3), arg_max(vc, i), arg_min(vc, l) FROM ",
                    "SELECT h, last(vc), last(a1), first(st) FROM ",
                    "SELECT k, first(" + AGGREGATE_TEXT_FAILS_OFTEN + "), arg_max(" + AGGREGATE_TEXT_FAILS_OFTEN + ", -id) FROM ",
                    // arguments that draw random values
                    "SELECT k, first(rnd_varchar(1, 9, 2)), last(rnd_double_array(1, 1)), arg_max(rnd_str(1, 5, 1), id), last_not_null(st) FROM "
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(shape + (t == 0 ? "small" : "large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord();
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateWideAllocatesNothingPerBatch() throws Exception {
        // the kernels over DECIMAL, LONG256, UUID, SYMBOL and text, their arguments and the store of their groups
        // allocate nothing per row or per batch: an execution over eight times the rows allocates what one over the rows
        // does
        assertMemoryLeak(() -> {
            // the tables have one partition each, whose frames allocate per execution
            execute(aggregateWideTable("aw_small", 10_000, "NONE"));
            execute(aggregateWideTable("aw_large", 80_000, "NONE"));
            final String[] shapes = {
                    "SELECT count(d8), count(d128), count(l256), count(u), count(sym), count(s), count(v), sum(d16), sum(d64), sum(d128), "
                            + "sum(d256), sum(l256), avg(d32), avg(d128), avg(d256), avg(d64, 6), min(d8), max(d256), min(d128) FROM %s",
                    "SELECT k, count(d256), count(s), count(v), sum(d64), sum(d256), sum(l256), avg(d16), avg(d256), avg(d8, 3), max(d64), "
                            + "min(d256) FROM %s",
                    "SELECT k, sum(d32), count(s), count(v) FROM %s WHERE id %% 3 = 0"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "aw_small" : "aw_large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateWithoutAKernelIsRefused() throws Exception {
        final FunctionFactory plugin = new IsLongOrderedGroupByFunctionFactory() {
            @Override
            public String getSignature() {
                return "plugin_ordered(L)";
            }
        };
        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(plugin);
                    SqlCompiler compiler = db.getSqlCompiler();
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 1)
            ) {
                db.execute("CREATE TABLE ext AS (SELECT x, x::DOUBLE d, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)", ctx);
                for (String sql : new String[]{
                        "SELECT plugin_ordered(x) o FROM ext",
                        "SELECT sum(d) s, plugin_ordered(x) o FROM ext",
                        "SELECT x, plugin_ordered(x) FILTER (WHERE d > 1) o FROM ext",
                        "SELECT x, plugin_ordered(x) o FROM ext GROUP BY ROLLUP(x)",
                        "SELECT ts, plugin_ordered(x) o FROM ext SAMPLE BY 2U",
                        "SELECT ts, plugin_ordered(x) o FROM ext SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                        "SELECT count() FROM (SELECT x, plugin_ordered(x) o FROM ext) WHERE o"
                }) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final SqlException refusal = Assert.assertThrows(sql, SqlException.class, () -> compiler.compile(sql, ctx));
                    Assert.assertEquals(sql, sql.indexOf("plugin_ordered"), refusal.getPosition());
                    TestUtils.assertEquals(sql, "the batch engine has no kernel for the aggregate function plugin_ordered(L)", refusal.getFlyweightMessage());
                }
            }
        });
    }

    @Test
    public void testAsofAndHorizonOverWideRowsStayWithinMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            // 3_000 keys whose slave rows carry 1 KB each, of which a join keeps the latest ones
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, ('k' || (x % 3_000))::SYMBOL k, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, ('k' || (x % 3_000))::SYMBOL k, rpad(x::VARCHAR, 1_000, 'q')::VARCHAR q,
                            timestamp_sequence('2024-01-01', 999_000) ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String right = "(SELECT * FROM s LIMIT 6_000) s";
            final String[] asof = {
                    "SELECT m.id, s.id, length(s.q) n FROM m ASOF JOIN " + right + " ON (k)",
                    "SELECT m.id, s.id, length(s.q) n FROM m ASOF JOIN " + right + " ON (k) TOLERANCE 30m",
                    "SELECT m.id, s.id, length(s.q) n FROM m LT JOIN " + right + " ON (k) TOLERANCE 30s"
            };
            final String horizon = "SELECT m.id, h.offset, s.id, length(s.q) n FROM m HORIZON JOIN s ON (k) LIST (0s, 2s) AS h";
            assertSweeps(asof);
            assertSerialHorizon(horizon);
            final String[] queries = {asof[0], asof[1], asof[2], horizon};
            final long[] tolerances = {-1L, 30L * 60_000_000L, 30L * 1_000_000L};
            final boolean[] strictLt = {false, false, true};
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final StringSink expected = new StringSink();
                if (q < 3) {
                    expected.put("id\tid1\tn\n");
                    final long tol = tolerances[q];
                    final boolean lt = strictLt[q];
                    for (int mId = 1; mId <= 6_000; mId++) {
                        final long mTs = (mId - 1L) * 1_000_000L;
                        final int k = mId % 3_000;
                        final int s1 = k == 0 ? 3_000 : k;
                        final int s2 = s1 + 3_000;
                        int match = -1;
                        for (int sId : new int[]{s2, s1}) {
                            final long sTs = (sId - 1L) * 999_000L;
                            if ((lt ? sTs < mTs : sTs <= mTs) && (tol < 0 || mTs - sTs <= tol)) {
                                match = sId;
                                break;
                            }
                        }
                        expected.put(mId).put('\t');
                        if (match < 0) {
                            expected.put("null\t-1\n");
                        } else {
                            expected.put(match).put("\t1000\n");
                        }
                    }
                } else {
                    expected.put("id\toffset\tid1\tn\n");
                    for (int mId = 1; mId <= 6_000; mId++) {
                        final long mTs = (mId - 1L) * 1_000_000L;
                        final int k = mId % 3_000;
                        final int s1 = k == 0 ? 3_000 : k;
                        final int s2 = s1 + 3_000;
                        for (long offset : new long[]{0L, 2_000_000L}) {
                            final long targetTs = mTs + offset;
                            int match = -1;
                            for (int sId : new int[]{s2, s1}) {
                                final long sTs = (sId - 1L) * 999_000L;
                                if (sTs <= targetTs) {
                                    match = sId;
                                    break;
                                }
                            }
                            expected.put(mId).put('\t').put(offset).put('\t');
                            if (match < 0) {
                                expected.put("null\t-1\n");
                            } else {
                                expected.put(match).put("\t1000\n");
                            }
                        }
                    }
                }
                // explicit reads keep at most each of the 6,000 rows of s, an id, a key, a timestamp, and a VARCHAR entry
                // with its value of 1,000 bytes and the join's copy of it
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, keepingReadLimit(5L << 20, 6_000, 4 + 4 + 8 + 16 + 1_000 + 16 + 1_000));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertEquals(sql, expected, print(factory));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    @Test
    public void testAsofJoinMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x id, x::int k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT x id, x::int k, rnd_varchar(100, 200, 0) s, timestamp_sequence('2023-12-31', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] rs = readVarcharColumn("r", "s");
            Assert.assertEquals(20_000, rs.length);
            // the batch engine fails at the first limit and passes at the second one: it takes 192 KiB, 160 KiB and 3 MiB.
            // A scan of l by explicit reads holds a batch of its rows of 20 bytes, and past the page cache some blocks for
            // each column, where a mapped one holds nothing
            final long readBytes = !isExplicitRead() ? 0
                    : 20 * BatchRuntime.BATCH_ROW_COUNT + (configuration.getBatchReadMode().isDirectIo() ? 3 * 3 * Files.DIRECT_IO_ALIGNMENT : 0);
            final String[][] shapes = {
                    {"SELECT l.id, r.s FROM l ASOF JOIN r ON (k)", "131072", "229376"},
                    {"SELECT l.id, r.s FROM l HORIZON JOIN r ON (k) LIST (-1s, 1s) AS h", "131072", "196608"},
                    {"SELECT l.id, r.s FROM l SPLICE JOIN r ON (k)", "1048576", "3670016"}
            };
            for (int idx = 0; idx < shapes.length; idx++) {
                final String[] shape = shapes[idx];
                final String sql = shape[0];
                final long limit = Long.parseLong(shape[1]);
                final StringSink expected = new StringSink();
                expected.put("id\ts\n");
                if (idx == 0) {
                    for (int i = 1; i <= 20_000; i++) {
                        expected.put(i).put('\t').put(rs[i - 1]).put('\n');
                    }
                } else if (idx == 1) {
                    for (int i = 1; i <= 20_000; i++) {
                        expected.put(i).put('\t').put(rs[i - 1]).put('\n');
                        expected.put(i).put('\t').put(rs[i - 1]).put('\n');
                    }
                } else {
                    for (int i = 1; i <= 20_000; i++) {
                        expected.put("null\t").put(rs[i - 1]).put('\n');
                    }
                    for (int i = 1; i <= 20_000; i++) {
                        expected.put(i).put('\t').put(rs[i - 1]).put('\n');
                    }
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getVarcharA(1);
                        }
                        Assert.fail("expected the memory limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    final StringSink actual = new StringSink();
                    Assert.assertNotNull(sql, memoryFloorRows(factory, sqlExecutionContext, Long.parseLong(shape[2]) + readBytes, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testBlockJoinDerivedLateErrorUnderBudget() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 32768);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 2);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (1)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(64) + "'::varchar v FROM long_sequence(30000))", context);
            final String projection = "SELECT y, v, (CASE WHEN y=25000 THEN 1000 ELSE 1 END)::decimal(2,0) q FROM r";
            final String limited = projection + " LIMIT 30000";
            final String union = projection + " UNION ALL SELECT y, v, 1::decimal(2,0) FROM r WHERE y<0";
            for (String input : new String[]{limited, union}) {
                final String sql = "SELECT d.y, d.v FROM l LEFT JOIN (" + input + ") d ON l.x <= d.q";
                // the row whose q fails is one of the build, but no pair that the LIMIT takes
                final String first = printRows(compiler, context, sql + " LIMIT 1", QueryEngine.BATCH);
                Assert.assertTrue(first, first.matches("y\tv\n\\d+\tv{64}\n") && !first.contains("\n25000\t"));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final Record row = cursor.getRecord();
                    final BitSet rows = new BitSet();
                    final ImplicitCastException e = Assert.assertThrows(ImplicitCastException.class, () -> {
                        while (cursor.hasNext()) {
                            Assert.assertFalse(rows.get(row.getInt(0)));
                            rows.set(row.getInt(0));
                            Assert.assertEquals(64, row.getVarcharA(1).size());
                        }
                    });
                    Assert.assertTrue(rows.cardinality() < 30_000 && !rows.get(25_000));
                    TestUtils.assertContains(e.getFlyweightMessage(), "1000 [INT -> DECIMAL(2,0)]");
                }
                Assert.assertNull(context.getMemoryTracker());
            }
            engine.execute("TRUNCATE TABLE l", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final String empty = "SELECT d.y, d.q FROM l %s JOIN (" + limited + ") d ON l.x <= d.q";
            try (RecordCursorFactory factory = compiler.compile(empty.formatted("LEFT"), context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertFalse(cursor.hasNext());
            }
            try (RecordCursorFactory factory = compiler.compile(empty.formatted("FULL"), context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final Record row = cursor.getRecord();
                final BitSet rows = new BitSet();
                while (cursor.hasNext()) {
                    rows.set(row.getInt(0));
                    if (row.getInt(0) == 25_000) {
                        // the unmatched row keeps the error of its q, which a read of the value raises
                        final ImplicitCastException e = Assert.assertThrows(ImplicitCastException.class, () -> row.getDecimal8(1));
                        TestUtils.assertContains(e.getFlyweightMessage(), "1000 [INT -> DECIMAL(2,0)]");
                    } else {
                        Assert.assertEquals(1, row.getDecimal8(1));
                    }
                }
                Assert.assertEquals(30_000, rows.cardinality());
            }
            engine.execute("INSERT INTO l VALUES (1)", context);
            final String ordered = "SELECT d.y, d.v FROM l LEFT JOIN (SELECT y,v FROM r ORDER BY y DESC LIMIT 30000) d ON l.x <= d.y LIMIT 1";
            final long limit = configuration.getQueryMemoryLimitBytes();
            try (RecordCursorFactory factory = compiler.compile(ordered, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                try {
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            cursor.hasNext();
                        }
                    });
                    Assert.assertTrue(error.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                }
                Assert.assertNull(context.getMemoryTracker());
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getInt(0) >= 1);
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testBlockJoinFailsWhenItsBuildExceedsTheMemoryLimit() throws Exception {
        // the build of a join without keys keeps a copy of the values that its input computes, so an input that the memory
        // limit cannot hold fails the query, which returns its rows once the limit has room
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (0), (1)", context);
            // a copy of d takes more than 15 MB
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(512) + "'::varchar v FROM long_sequence(30_000))", context);
            // {the join, the pairs with l.x 0, those with l.x 1, the rows of d without a pair}
            final Object[][] joins = {
                    {"CROSS JOIN (SELECT y * 2 y, concat(v, 'w') v FROM r) d", 30_000, 30_000, 0},
                    // l.x 0 matches the d.y 2 to 8, and l.x 1 those to 12
                    {"FULL JOIN (SELECT y * 2 y, concat(v, 'w') v FROM r) d ON d.y < l.x * 4 + 10", 4, 6, 29_994}
            };
            for (Object[] join : joins) {
                final String sql = "SELECT l.x, d.y, length(d.v) n FROM l " + join[0];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int pass = 0; pass < 2; pass++) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 20);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final Record row = cursor.getRecord();
                            final Set<Long> pairs = new HashSet<>();
                            final int[] counts = new int[3];
                            while (cursor.hasNext()) {
                                final int x = row.getInt(0) == Numbers.INT_NULL ? 2 : row.getInt(0);
                                final int y = row.getInt(1);
                                counts[x]++;
                                Assert.assertTrue(y % 2 == 0 && y >= 2 && y <= 60_000 && pairs.add(3L * y + x));
                                Assert.assertEquals(513, row.getInt(2));
                                Assert.assertTrue(counts[2] == 0 || x == 2);
                            }
                            Assert.assertArrayEquals(new int[]{(int) join[1], (int) join[2], (int) join[3]}, counts);
                        }
                        Assert.assertNull(context.getMemoryTracker());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testBudgetFixCancellationStopsTheQueryItIsFor() throws Exception {
        // cursor a of one context, then b, each of a query the registry can cancel: cancelling a stops a and leaves b
        // to its end, and cancelling b stops b and leaves a to its end, as the execution of each checks the
        // cancellation of its own query; where a's consumer checked the context's breaker, whose cancellation the
        // registry rebinds to the query of each cursor that opens, cancelling b stopped a too
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence(0, 100_000) ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR",
                    context);
            final String sql = "SELECT x FROM t WHERE x % 3 <> 5";
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
                 RecordCursorFactory first = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursorFactory second = compiler.compile(sql, context).getRecordCursorFactory()) {
                breaker.setTimeout(600_000);
                ((SqlExecutionContextImpl) context).with(breaker);
                for (boolean isCancellingA : new boolean[]{true, false}) {
                    breaker.resetTimer();
                    try (RecordCursor a = first.getCursor(context)) {
                        final long aId = context.getMemoryTracker().getQueryId();
                        Assert.assertTrue(a.hasNext());
                        try (RecordCursor b = second.getCursor(context)) {
                            final long bId = context.getMemoryTracker().getQueryId();
                            Assert.assertTrue(b.hasNext());
                            Assert.assertTrue(engine.getQueryRegistry().cancel(isCancellingA ? aId : bId, context));
                            Assert.assertEquals(isCancellingA ? -1 : 1_000_000, budgetFixRowsUntilCancelled(a));
                            Assert.assertEquals(isCancellingA ? 1_000_000 : -1, budgetFixRowsUntilCancelled(b));
                        }
                    }
                    Assert.assertNull(context.getMemoryTracker());
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testBudgetFixCursorContextForwardsEveryCall() throws Exception {
        // the context of an execution answers every call of the consumer's context: a method the interface adds that
        // the context does not forward would answer the interface's default instead of the consumer's own
        final Class<?> cursorContext = Class.forName("io.questdb.griffin.batch.CursorContext");
        for (java.lang.reflect.Method method : SqlExecutionContext.class.getMethods()) {
            if (!java.lang.reflect.Modifier.isStatic(method.getModifiers())) {
                Assert.assertEquals(method.toString(), cursorContext, cursorContext.getMethod(method.getName(), method.getParameterTypes()).getDeclaringClass());
            }
        }
    }

    @Test
    public void testBudgetFixCursorReopenedOnAnotherThreadKeepsItsQuery() throws Exception {
        // cursor a rewinds on another thread, which opens a's execution again, while the test thread opens cursor b of
        // the same context, whose open puts b's query's tracker on the context: the open of a, paused before its first
        // step until b opened, charges a's tracker and registers its consumers with a's budget, so b's close finds b's
        // budget with its own consumers alone and b's tracker with nothing held. Where the opens read the context's
        // tracker, also while a's consumer put a's tracker on it for the call, they read b's
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, (x % 1_000)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(200_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT y, (x % 1_000)::INT k FROM long_sequence(1_000))", context);
            final String sql = "SELECT t.x, u.y FROM t JOIN u ON (k) WHERE t.x % 3 = 0";
            final long[] expected = {66_666L, 3L * 66_666L * 66_667L / 2L};
            final CountDownLatch paused = new CountDownLatch(1);
            final CountDownLatch resumed = new CountDownLatch(1);
            final AtomicReference<Thread> opener = new AtomicReference<>();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (pipeline == null && Thread.currentThread() == opener.get() && paused.getCount() > 0) {
                    paused.countDown();
                    try {
                        Assert.assertTrue(resumed.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                try (RecordCursor a = factory.getCursor(context)) {
                    final MemoryTracker aTracker = context.getMemoryTracker();
                    TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(budgetFixCountAndSum(a, 0, 0)));
                    final AtomicReference<long[]> rewound = new AtomicReference<>();
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final Thread thread = new Thread(() -> {
                        try {
                            a.toTop();
                            rewound.set(budgetFixCountAndSum(a, 0, 0));
                        } catch (Throwable th) {
                            failure.set(th);
                        }
                    });
                    opener.set(thread);
                    thread.start();
                    final MemoryTracker bTracker;
                    try {
                        Assert.assertTrue(paused.await(30, TimeUnit.SECONDS));
                        try (RecordCursor b = factory.getCursor(context)) {
                            bTracker = context.getMemoryTracker();
                            Assert.assertNotSame(aTracker, bTracker);
                            resumed.countDown();
                            thread.join(TimeUnit.SECONDS.toMillis(60));
                            Assert.assertFalse(thread.isAlive());
                            Assert.assertNull(failure.get());
                            TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(rewound.get()));
                            TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(budgetFixCountAndSum(b, 0, 0)));
                        }
                    } finally {
                        resumed.countDown();
                        thread.join();
                    }
                    Assert.assertEquals(sql, 0, bTracker.getUsed());
                }
                Assert.assertNull(context.getMemoryTracker());
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testBudgetFixTwoCursorsOfOneContextKeepTheirOwnBudgets() throws Exception {
        // two cursors of one context, whose open put the tracker of its own query on the context: cursor a's execution
        // opens again, as it rewinds or resumes an open that paused at a wait, and runs after b opened, and charges a's
        // tracker and registers its consumers with a's budget, not b's, so b's close finds b's budget with its own
        // consumers alone and b's tracker with nothing held, whatever the order of the opens and the closes; a parallel
        // hash join and a parallel block join over a copy, which register the consumers of their drivers, gathers and
        // copies under the limit
        final String[] shapes = {
                "SELECT t.x, u.y FROM t JOIN u ON (k) WHERE t.x % 3 = 0",
                "SELECT t.x, u.y FROM t JOIN (SELECT y + 0 y, k FROM u) u ON t.k < u.k WHERE t.x < 30"
        };
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, (x % 1_000)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(200_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT y, (x % 1_000)::INT k FROM long_sequence(1_000))", context);
            final AtomicBoolean isPendingOpen = new AtomicBoolean();
            final Thread tester = Thread.currentThread();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (pipeline == null && Thread.currentThread() == tester && isPendingOpen.compareAndSet(true, false)) {
                    sink.accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                            wake.run();
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_PROGRESS;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }
            });
            try {
                long blockCount = 0;
                long blockSum = 0;
                for (int x = 1; x < 30; x++) {
                    blockCount += 999 - x;
                    blockSum += (long) x * (999 - x);
                }
                final long[][] expectedPerShape = {
                        {66_666L, 3L * 66_666L * 66_667L / 2L},
                        {blockCount, blockSum}
                };
                for (int s = 0; s < shapes.length; s++) {
                    final String sql = shapes[s];
                    final long[] expected = expectedPerShape[s];
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                        for (boolean isRewound : new boolean[]{true, false}) {
                            // a's open pauses before its first step when it does not rewind, and resumes after b opened
                            isPendingOpen.set(!isRewound);
                            final RecordCursor a = factory.getCursor(context);
                            final MemoryTracker aTracker = context.getMemoryTracker();
                            try {
                                if (isRewound) {
                                    TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(budgetFixCountAndSum(a, 0, 0)));
                                }
                                final MemoryTracker bTracker;
                                final long first;
                                try (RecordCursor b = factory.getCursor(context)) {
                                    bTracker = context.getMemoryTracker();
                                    Assert.assertNotSame(aTracker, bTracker);
                                    TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(budgetFixCountAndSum(b, 0, 0)));
                                    if (isRewound) {
                                        a.toTop();
                                    }
                                    Assert.assertTrue(a.hasNext());
                                    first = a.getRecord().getLong(0);
                                    // the execution of a holds the buffers of the rows it read
                                    Assert.assertTrue(sql, aTracker.getUsed() > 0);
                                }
                                Assert.assertEquals(sql, 0, bTracker.getUsed());
                                TestUtils.assertEquals(sql, Arrays.toString(expected), Arrays.toString(budgetFixCountAndSum(a, 1, first)));
                            } finally {
                                a.close();
                            }
                            Assert.assertEquals(sql, 0, aTracker.getUsed());
                            Assert.assertFalse(isPendingOpen.get());
                            Assert.assertNull(context.getMemoryTracker());
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
            }
        });
    }

    @Test
    public void testBufferOwnerRetainedStageOutputPublishesFromItsFirstBatch() throws Exception {
        assertMemoryLeak(() -> {
            // the stage before one that keeps its input batches writes buffers of the pipeline's pool from its first batch
            // on: each kept batch holds an owner of its own, so the stage writes its next batch elsewhere, and a pin keeps
            // a kept batch readable after the pipeline has closed
            final long[][] batches = {{1, 1, 2, 2}, {3, 3}, {4, 4, 5, 5, 6, 6}};
            final BufferOwnerKeeper keeper = new BufferOwnerKeeper();
            final ObjList<BatchOperator> stages = new ObjList<>();
            stages.add(new BufferOwnerTimesTen());
            stages.add(keeper);
            try {
                try (BatchPipeline pipeline = new BatchPipeline(batchSource(batches), stages)) {
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    pipeline.drain(batch -> Assert.fail("the keeper outputs no rows"));
                }
                Assert.assertEquals(batches.length, keeper.pins.size());
                long id = 1;
                for (int i = 0; i < batches.length; i++) {
                    for (int k = 0; k < i; k++) {
                        Assert.assertNotSame(keeper.owners.getQuick(k), keeper.owners.getQuick(i));
                    }
                    Assert.assertEquals(batches[i].length / 2, keeper.rowCounts.getQuick(i));
                    for (int row = 0; row < keeper.rowCounts.getQuick(i); row++) {
                        Assert.assertEquals(10 * id++, Unsafe.getLong(keeper.addresses.getQuick(i) + (long) row * Long.BYTES));
                    }
                }
            } finally {
                Misc.freeObjList(keeper.pins);
            }
        });
    }

    @Test
    public void testBufferOwnerSortAndWindowBatchesKeepOnlyWhatTheirOwnersKeep() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // four days of 6_000 rows, the first two in Parquet; v interleaves the days in its order
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad((x % 7)::VARCHAR, 24, '.')::VARCHAR v, timestamp_sequence('2024-01-01', 14_400_000) ts
                        FROM long_sequence(24_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);
            // a consumer holds every column of a batch that it can pin and reads the pinned values once the execution has
            // released the batch, a second execution has written the memory the first one released, and the factory has
            // closed. The batches that the drivers of a sort put out, and those of a window that keeps whole partitions,
            // have an owner that holds the values of their rows, and no decoded storage of either outlives the factory; the
            // rows of the Top K lie in one native frame, whose pages its columns read in place by a list of the rows where the
            // scan maps them, so none of these can be pinned; the columns of a scan, passed on by a window that keeps no rows,
            // read storage with an owner, whose pin keeps its decoded frames until the pin closes. The flags tell whether
            // columns can be pinned and whether that keeps decoded storage
            final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
            final Object[][] shapes = {
                    {"SELECT x, v FROM t", true, true},
                    {"SELECT x, v FROM t ORDER BY x DESC", true, false},
                    {"SELECT x, v FROM t ORDER BY v, x", true, false},
                    {"SELECT x, v FROM t ORDER BY x DESC LIMIT 100", isExplicitRead(), false},
                    {"SELECT x, v, row_number() OVER (PARTITION BY v ORDER BY ts) r FROM t", true, true},
                    {"SELECT x, v, sum(x) OVER (PARTITION BY v) s FROM t", true, false},
                    {"SELECT x, v, row_number() OVER (PARTITION BY v ORDER BY x DESC) r FROM t", true, false}
            };
            for (int shapeIdx = 0; shapeIdx < shapes.length; shapeIdx++) {
                final Object[] shape = shapes[shapeIdx];
                final String sql = (String) shape[0];
                assertBatchParallel(compiler, context, sql, expectedBufferOwnerShape(shapeIdx), true);
                final ObjList<QuietCloseable> pins = new ObjList<>();
                final LongList addresses = new LongList();
                final LongList values = new LongList();
                final long decoded = Unsafe.getMemUsedByTag(tag);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                            while (batch.ensureRows()) {
                                for (int c = 0; c < 2; c++) {
                                    final ColumnView column = batch.denseColumn(c);
                                    final QuietCloseable pin = column != null ? column.retainData() : null;
                                    if (pin != null) {
                                        pins.add(pin);
                                        if (c == 0) {
                                            final long address = column.getDataAddress() + (long) column.getIdentityStart() * Long.BYTES;
                                            // the pinned storage holds the value the batch's first row reads
                                            Assert.assertEquals(sql, batch.peekRow(0).getLong(0), Unsafe.getLong(address));
                                            addresses.add(address);
                                            values.add(Unsafe.getLong(address));
                                        }
                                    }
                                }
                                batch.skip(batch.remaining());
                            }
                        }
                        long rows = 0;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.assertTrue(cursor.getRecord().getLong(0) > 0);
                                rows++;
                            }
                        }
                        Assert.assertEquals(sql, sql.endsWith("LIMIT 100") ? 100 : 24_000, rows);
                        assertBufferOwnerPinnedValues(sql, addresses, values);
                    }
                    assertBufferOwnerPinnedValues(sql, addresses, values);
                    Assert.assertEquals(sql, shape[1], pins.size() > 0);
                    Assert.assertEquals(sql, shape[2], Unsafe.getMemUsedByTag(tag) > decoded);
                } finally {
                    Misc.freeObjList(pins);
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(sql, decoded, Unsafe.getMemUsedByTag(tag));
            }
        });
    }

    @Test
    public void testCatalogueBuffersForSmallResultUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS SELECT sum(v) s, ts FROM base SAMPLE BY 1h");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024);
            try {
                assertQuery("SELECT view_status FROM materialized_views WHERE view_name = 'mv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("view_status\nvalid\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testCatalogueFunctionsChargeTheMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createCatalogueObjects();
            for (String sql : catalogueFunctionQueries()) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink expected = new StringSink();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
                    }
                    Assert.assertTrue(sql, expected.toString().lines().count() >= 2);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024L);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord();
                        }
                        Assert.fail("expected the memory limit: " + sql);
                    } catch (CairoException e) {
                        Assert.assertTrue(sql, e.isOutOfMemory());
                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    assertFactory(expected, factory);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testComputedSymbolMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            // the dictionary holds every distinct value, the column of strings a batch of them
            final StringSink expectedSymbols = new StringSink();
            expectedSymbols.put("k\n");
            for (int x = 1; x <= 200_000; x++) {
                expectedSymbols.put('k').put(x).put('\n');
            }
            assertBatchMemoryLimitCharged("SELECT ('k' || x)::symbol k FROM long_sequence(200_000)",
                    "SELECT length((('k' || x)::string)::symbol) FROM long_sequence(200_000)",
                    1024 * 1024, expectedSymbols, false);
            // the dictionary of a computed key returns its memory before the tracker serves the next query
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT ('k' || (x % 3_000))::symbol k, count() c FROM long_sequence(9_000)")) {
                Assert.assertEquals(3_000, count(factory, sqlExecutionContext));
                Assert.assertEquals(3_000, count(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testCoveringIndexBoundsDecodedRowsAndReusesFactoryAfterMemoryFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE (s), s VARCHAR)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT timestamp_sequence(0, 1), CASE WHEN x <= 20000 THEN 'A' ELSE 'B' END, lpad(x::varchar, 256, 'x') FROM long_sequence(45000)");
            sqlExecutionContext.changePageFrameSizes(100_000, 100_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s FROM t WHERE k = 'A'")) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024);
                Assert.assertEquals(20000, count(factory, sqlExecutionContext));
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                final CairoException failure = Assert.assertThrows(CairoException.class, () -> count(factory, sqlExecutionContext));
                Assert.assertTrue(failure.isOutOfMemory());
                TestUtils.assertContains(failure.getFlyweightMessage(), "query memory limit exceeded");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024);
                Assert.assertEquals(20000, count(factory, sqlExecutionContext));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDecodeWindowDenseFilterPayloadStaysWithinTheBudget() throws Exception {
        final int frameRows = 65_536;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        // pages of 1_024 rows, 128 KiB of VARCHAR values
        final long pageBytes = 128 * 1024;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-dense", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 128, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 100_000) ts
                        FROM long_sequence(131_072)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the filter keeps every row of the first and the last quarter of each frame and a row in 4_096 of the rest. It
            // reads x first in the first window of a driver, and in each window after one it kept few rows of: the window
            // that comes to the second dense quarter from the middle decodes the payload of many rows
            final String filtered = "SELECT x, v FROM t WHERE x > 0 AND ((x - 1) % 65_536 < 16_384 OR (x - 1) % 65_536 >= 49_152 OR x % 4_096 = 1)";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // four drivers share a quarter of the limit in five slots, and a window may take half a slot: 409.6 KiB
            final long limit = 16L << 20;
            final long windowBytes = limit / 4 / 5 / 2;
            try {
                // a backward read emits the kept rows of each window from its end
                for (boolean isDesc : new boolean[]{false, true}) {
                    final String sql = isDesc ? filtered + " ORDER BY ts DESC" : filtered;
                    final StringSink expected = new StringSink();
                    expected.put("x\tv\n");
                    final int start = isDesc ? 131_072 : 1;
                    final int end = isDesc ? 0 : 131_073;
                    final int step = isDesc ? -1 : 1;
                    for (int x = start; x != end; x += step) {
                        final int mod = (x - 1) % 65_536;
                        if (mod < 16_384 || mod >= 49_152 || x % 4_096 == 1) {
                            expected.put(x).put('\t');
                            appendRpad(expected, Integer.toString(x), 128, 'w');
                            expected.put('\n');
                        }
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink actual = new StringSink();
                        long largest = 0;
                        final long windows;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch batch = ResultBatch.of(cursor);
                            Assert.assertNotNull(batch);
                            CursorPrinter.println(factory.getMetadata(), actual);
                            while (batch.ensureRows()) {
                                // the rows of a backward read map their storage backward, which no dense column shows
                                if (sql == filtered) {
                                    // the batches of a window that decoded every column may select rows of it
                                    final ColumnView v = batch.denseColumn(1);
                                    if (v != null) {
                                        largest = Math.max(largest, Objects.requireNonNull(v.getDataOwner()).getCapacity());
                                    }
                                }
                                for (int i = 0, n = batch.remaining(); i < n; i++) {
                                    CursorPrinter.println(batch.nextRow(), factory.getMetadata(), actual);
                                }
                            }
                            windows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                        // the payload of the rows a window keeps decodes in parts that the budget of the window holds, a
                        // batch at least, with the pages their values point into, which may begin before the first row
                        // of a part and end after its last
                        Assert.assertTrue(sql + " largest payload storage " + largest, sql != filtered || largest > 0 && largest <= windowBytes + 2 * pageBytes);
                        // a window takes the rows its budget holds were every row kept: the 8 MiB of v of the dense
                        // quarters take more than 20 windows
                        Assert.assertTrue(sql + " windows " + windows, windows > 2L * 32_768 * 128 / windowBytes);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowReusesTheMemoryOfReleasedWindows() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-reuse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of eight row groups
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v,
                            timestamp_sequence('1970-01-01', 500_000) ts
                        FROM long_sequence(131_072)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, d, v FROM t";
            final StringSink expected = new StringSink();
            expected.put("x\td\tv\n");
            for (int x = 1; x <= 131_072; x++) {
                expected.put(x).put('\t').put(x * 0.5).put('\t');
                appendRpad(expected, Integer.toString(x), x % 60, '.');
                expected.put('\n');
            }
            expected.put("0\tnull\t\n");
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // a small limit splits each frame into windows of a batch
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), sink);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                    }
                    TestUtils.assertEquals(sql, expected, sink);
                    final long windows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                    Assert.assertEquals(8 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), windows);
                    // a window decodes into the memory of a window its consumer released: a driver takes storage
                    // without memory only while the windows its batches hold at once grow, or when the windows it
                    // keeps fill its window budget, where taking it for each window would take as many as the windows
                    final long freshStorages = metrics.get(PlanAnalysis.Metric.FRESH_STORAGES);
                    Assert.assertTrue("fresh " + freshStorages, freshStorages * 2 < windows);
                    // a driver that has no more morsels frees the memory it kept: what is left once the consumer has
                    // read every row is less than the x of a window
                    final long used = context.getMemoryTracker().getUsed();
                    Assert.assertTrue("used " + used, used < (long) BatchRuntime.BATCH_ROW_COUNT * Long.BYTES);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowWideValuesStayWithinTheMemoryLimit() throws Exception {
        final int frameRows = 8_192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        // pages of 1_024 rows: a window holds the pages its VARCHAR values point into
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-wide", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // four frames of VARCHAR values of 1_000 bytes: each frame decodes into 8 MiB
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 1_000, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(32_768)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, v FROM t";
            final StringSink expected = new StringSink();
            expected.put("x\tv\n");
            for (int x = 1; x <= 32_768; x++) {
                expected.put(x).put('\t');
                appendRpad(expected, Integer.toString(x), 1_000, 'w');
                expected.put('\n');
            }
            expected.put("0\t\n");
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // four drivers that each decoded a whole frame would take the whole limit
            final long limit = 32L << 20;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try {
                final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected.toString());
                // windows of a batch, the least a window takes
                Assert.assertEquals(4 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                // the exchange holds at most its capacity ahead, a quarter of the limit, and the windows at its head
                Assert.assertTrue("retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) <= limit / 2);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testExpressionHygieneFilterExecutionsAllocateNothing() throws Exception {
        // once warm, an execution of a filter allocates nothing on the thread that reads its batches past its first
        // batch, though the filter's output holds a second row selection while its consumer reads the first: the buffer
        // pool keeps its buffers for the next execution. Of four runs of each query, one at least allocates nothing at
        // all, as an allocation of the execution recurs in every run while the JVM's own, as it recompiles a method,
        // does not. The filters: a kernel and a compiled filter over the same predicates, a symbol pattern, a predicate
        // that calls a function, and a filter under a LIMIT
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE hyg_filter_alloc AS (
                        SELECT x, ('k' || (x % 7))::SYMBOL k, ('s' || (x % 13))::VARCHAR s FROM long_sequence(200_000)
                    )""");
            final String[] queries = {
                    "SELECT x FROM hyg_filter_alloc WHERE x % 3 = 1",
                    "SELECT x, s FROM hyg_filter_alloc WHERE k = 'k1' AND s <> 's2'",
                    "SELECT x FROM hyg_filter_alloc WHERE k LIKE 'k1%'",
                    "SELECT x FROM hyg_filter_alloc WHERE length(concat(s, k)) > 4",
                    "SELECT x FROM hyg_filter_alloc WHERE x % 50 = 7 LIMIT 3_000"
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (int jit = 0; jit < 2; jit++) {
                    sqlExecutionContext.setJitMode(jit == 0 ? SqlJitMode.JIT_MODE_DISABLED : SqlJitMode.JIT_MODE_ENABLED);
                    Misc.freeObjList(factories);
                    factories.clear();
                    for (String sql : queries) {
                        factories.add(select(sql));
                    }
                    final long[] least = new long[queries.length];
                    Arrays.fill(least, Long.MAX_VALUE);
                    for (int pass = 0; pass < 6; pass++) {
                        for (int i = 0; i < queries.length; i++) {
                            try (RecordCursor cursor = factories.getQuick(i).getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                Assert.assertTrue(queries[i], batch.ensureRows());
                                batch.skip(batch.remaining());
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                int batches = 0;
                                while (batch.ensureRows()) {
                                    batch.skip(batch.remaining());
                                    batches++;
                                }
                                final long allocated = scope.getBean().getThreadAllocatedBytes(threadId) - before;
                                Assert.assertTrue(queries[i], batches > 0);
                                if (pass > 1) {
                                    least[i] = Math.min(least[i], allocated);
                                }
                            }
                        }
                    }
                    for (int i = 0; i < queries.length; i++) {
                        Assert.assertEquals("jit=" + jit + ": " + queries[i], 0, least[i]);
                    }
                }
            } finally {
                Misc.freeObjList(factories);
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExpressionPartsBindEachBatchWithoutAllocating() throws Exception {
        // the expression binds the parts its kernels registered to each batch: once warm, an execution of a projection
        // over columns, a bind variable, a text reader, a symbol key, CASE keys and a function input reads its batches
        // without allocating on the thread that evaluates them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE expression_batches AS (SELECT x, ('k' || (x % 7))::SYMBOL k, ('s' || (x % 13))::VARCHAR s, "
                    + "rnd_uuid4() u FROM long_sequence(200_000))");
            bindVariableService.clear();
            bindVariableService.setLong(0, 5);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("""
                    SELECT x * $1 a, length(s) b, k = 'k1' c, CASE x % 3 WHEN 0 THEN 10 WHEN 1 THEN 20 ELSE 30 END d,
                    concat(u, '-') e FROM expression_batches""");
                 TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                // the lengths of 's0'..'s12' and of a UUID with its dash, a key of 7 and the CASE value of the rows
                // the measured window reads
                long expected = 0;
                for (long row = 50_001; row <= 150_000; row++) {
                    expected += (row % 13 < 10 ? 2 : 3) + (row % 7 == 1 ? 1 : 0) + (row % 3 == 0 ? 10 : row % 3 == 1 ? 20 : 30) + 37;
                }
                final long threadId = Thread.currentThread().threadId();
                long allocated = 0;
                for (int execution = 0; execution < 3; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        long x = 0;
                        while (x < 50_000 && cursor.hasNext()) {
                            x++;
                        }
                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                        long checksum = 0;
                        while (x < 150_000 && cursor.hasNext()) {
                            x++;
                            checksum += record.getLong(0) - 5 * x + record.getInt(1) + (record.getBool(2) ? 1 : 0) + record.getInt(3) + record.getStrLen(4);
                        }
                        allocated = scope.getBean().getThreadAllocatedBytes(threadId) - before;
                        while (cursor.hasNext()) {
                            x++;
                        }
                        Assert.assertEquals(200_000, x);
                        Assert.assertEquals(expected, checksum);
                    }
                }
                // the last execution, which the earlier ones warmed
                Assert.assertEquals(0, allocated);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFilteredTailUnderQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 2))::SYMBOL s, timestamp_sequence(0,100_000) ts "
                    + "FROM long_sequence(100_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(1_000, 1_000);
            final String sql = "SELECT id, s, ts FROM t WHERE ts IN '1970-01-01' AND s IN ('k0','k1') "
                    + "AND id > 0 ORDER BY s, ts LIMIT $1,$2";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
                for (long[] bound : new long[][]{{-20_000, 0}, {-40_000, -9_999}, {-120_000, -99_995}, {2, 4}}) {
                    bindVariableService.setLong(0, bound[0]);
                    bindVariableService.setLong(1, bound[1]);
                    final long lo = bound[0] < 0 ? Math.max(0, 100_000 + bound[0]) : bound[0];
                    final long hi = bound[0] < 0 ? 100_000 + bound[1] : bound[1];
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (long row = lo; row < hi; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(row < 50_000 ? (row + 1) * 2 : (row - 50_000) * 2 + 1, cursor.getRecord().getLong(0));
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
    public void testFollowingRowsFramesCancelRebindAndMemoryLimit() throws Exception {
        // the test trips each check in turn by its count, to which the owner adds a check each time it waits for a driver
        // that waits for an asynchronous read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createFollowingRowsTable(3_000);
            final String sql = "SELECT ts, sum(v * $1) OVER w s, last_value(l) OVER w l, min(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 50 FOLLOWING) m "
                    + "FROM fr WINDOW w AS (PARTITION BY p ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 40 FOLLOWING)";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (long factor : new long[]{2, -3, 0, 2}) {
                    bindVariableService.setLong(0, factor);
                    assertFactory(expectedFollowingRows(3_000, factor), factory);
                }
                bindVariableService.setLong(0, 2);
                final String expected = expectedFollowingRows(3_000, 2);
                // trips at the first check, halfway through and at the last check
                final long[] checks = {0};
                final long[] cancelAt = {-1};
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        if (++checks[0] == cancelAt[0]) {
                            cancel();
                        }
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                });
                assertFactory(expected, factory);
                final long total = checks[0];
                for (long at : new long[]{1, total / 2, total}) {
                    checks[0] = 0;
                    cancelAt[0] = at;
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        }
                    });
                    Assert.assertTrue(e.isInterruption());
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            if (++checks[0] == cancelAt[0]) {
                                cancel();
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    });
                }
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 65_536);
                final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                        }
                    }
                });
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFrameLookupBatchesAllocateNothing() throws Exception {
        // once warm, the frame lookups on the calling thread, ASOF on a key and HORIZON JOIN over a filtered table, match
        // the rows of a batch of master rows and publish them without a heap allocation. The JVM allocates on the calling
        // thread once for each class whose first method that thread queues for the optimizing compiler: it interns the
        // class's string constants, such as the messages of the exceptions it never throws, as DriverSegment's and
        // BatchView's, and a loaded machine queues the methods passes later. Those allocations do not recur, so of the
        // warm passes the least allocates nothing, where an allocation per batch or per row recurs in each
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fl_l AS (
                        SELECT x id, (x % 97)::INT k, timestamp_sequence('2024-01-01', 7_000_000) ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE fl_r AS (
                        SELECT x id, (x % 89)::INT k, timestamp_sequence('2023-12-31T23', 5_000_000) ts FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String[] queries = {
                    "SELECT l.id, r.id FROM fl_l l ASOF JOIN fl_r r ON (k)",
                    "SELECT l.id, h.offset, r.id FROM fl_l l HORIZON JOIN (fl_r WHERE id % 3 <> 0) r ON (k) LIST (0s, 30s) AS h"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql)) {
                        long least = Long.MAX_VALUE;
                        for (int pass = 0; pass < 12; pass++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                Assert.assertTrue(sql, batch.ensureRows());
                                batch.skip(batch.remaining());
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                int batches = 0;
                                while (batch.ensureRows()) {
                                    batch.skip(batch.remaining());
                                    batches++;
                                }
                                final long allocated = scope.getBean().getThreadAllocatedBytes(threadId) - before;
                                Assert.assertTrue(sql, batches > 3);
                                if (pass >= 2) {
                                    least = Math.min(least, allocated);
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, least);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFunctionsReleaseMemoryWhenCursorCloses() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE js (j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO js VALUES ('{\"a\": 1}', '2024-01-01'), ('{\"a\": 2}', '2024-01-02'), ('{\"b\": 3}', '2024-01-03')");
            assertBatch("SELECT json_extract(j, '$.a') a FROM js", "a\n1\n2\n\n", null);
            assertBatch("SELECT ts FROM js WHERE json_extract(j, '$.a')::int > 1", "ts\n2024-01-02T00:00:00.000000Z\n", "ts");
        });
    }

    @Test
    public void testGatherCountsAllocatedCapacityOncePerBuffer() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try (
                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    BatchView batch = new BatchView(3)
            ) {
                batch.open(tracker);
                final ColumnBuffer values = batch.getBuffer(0, ColumnType.VARCHAR);
                values.append(new VarcharConstant("x".repeat(80_000)), null);
                values.publish(batch.getColumn(0), null);
                batch.getColumn(1).copyFrom(batch.getColumn(0));
                final ColumnBuffer ids = batch.getBuffer(2, ColumnType.LONG);
                ids.appendLong(42);
                batch.getIntList(0).add(0);
                final long allocated = tracker.getUsed();
                Assert.assertTrue(allocated > 80_000);
                Assert.assertEquals(allocated, batch.getOwnedSize());
                values.clear();
                ids.clear();
                batch.getIntList(0).clear();
                Assert.assertEquals(allocated, batch.getOwnedSize());
                batch.release();
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, batch.getOwnedSize());
            }
        });
    }

    @Test
    public void testGroupingSetsMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT a_varchar, a_long, count() c, string_agg(a_string, ',') s FROM all_types GROUP BY CUBE(a_varchar, a_long)";
            try {
                final String expected = computeCubeMemoryLimitExpected();
                try (RecordCursorFactory factory = select(sql)) {
                    for (long limit : new long[]{1_024, 16 * 1_024, 1_024 * 1_024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getVarcharA(0);
                            }
                            Assert.fail("expected the memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                    TestUtils.assertEquals(expected, printSorted(factory, true));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHashJoinReadsNativeBuildColumnsUnderMemoryLimits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT 11999::int id FROM long_sequence(1))");
            execute("CREATE TABLE r AS (SELECT x::int id, '" + "z".repeat(2048) + "'::varchar payload FROM long_sequence(12000))");
            final StringBuilder longs = new StringBuilder();
            for (int i = 0; i < 24; i++) {
                longs.append(", x + ").append(i).append(" c").append(i);
            }
            // a copy of f takes 12,000 rows of 196 bytes, more than 2 MiB
            execute("CREATE TABLE f AS (SELECT x::int id" + longs + " FROM long_sequence(12000))");
            final String payload = "SELECT l.id, length(r.payload) n FROM l LEFT JOIN r ON l.id = r.id";
            final String computed = "SELECT l.id, length(r.payload) n, r.w FROM l LEFT JOIN (SELECT id, payload, id * 2 w FROM r) r ON l.id = r.id";
            if (isExplicitRead()) {
                // a build over a computed column keeps the VARCHAR values in the windows it read, which the limit charges,
                // where mapped pages leave them in place
                assertBatchMemoryLimitCharged(computed, "SELECT id, payload, id * 2 w FROM r",
                        explicitReadLimit(engine, "r", 2L << 20, 1), "id\tn\tw\n11999\t2048\t23998\n", false);
            }
            try {
                for (long limit : new long[]{2L << 20, 8L << 20, 16L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "payload", limit, 1));
                    assertBatch(payload, "id\tn\n11999\t2048\n", null);
                    // explicit reads keep each of the 12,000 rows of r of the build over the computed column, see above: an
                    // id, a computed w, and a VARCHAR entry with its 2 KiB value
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, keepingReadLimit(limit, 12_000, 4 + 8 + 16 + 2_048));
                    assertBatch(computed, "id\tn\tw\n11999\t2048\t23998\n", null);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "f", limit, 1));
                    assertBatch("SELECT l.id, f.c0, f.c23 FROM l LEFT JOIN f ON l.id = f.id", "id\tc0\tc23\n11999\t11999\t12022\n", null);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testIndexScanMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, CASE WHEN x % 5 = 0 THEN 'A' ELSE 'B' END::SYMBOL sym, x v
                        FROM long_sequence(400_000)
                    ), INDEX(sym) TIMESTAMP(ts) PARTITION BY YEAR
                    """);
            sqlExecutionContext.changePageFrameSizes(400_000, 1_000_000);
            final String query = "SELECT v FROM m WHERE sym = 'A'";
            final StringSink expected = new StringSink();
            expected.put("v\n");
            for (int v = 5; v <= 400_000; v += 5) {
                expected.put(v).put('\n');
            }
            // the index scan maps the pages it reads, which the scan of the baseline reads explicitly
            assertBatchMemoryLimitCharged(query, "SELECT v FROM m", explicitReadLimit(engine, "m", 4 * 1024, 1), 4 * 1024, expected, false);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12 * 1024);
            try (RecordCursorFactory factory = select(query)) {
                Assert.assertEquals(80_000, count(factory, sqlExecutionContext));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinBuildOverlapsWithinTheMemoryLimit() throws Exception {
        // a build overlaps unfinished ones only while the query memory limit leaves room for the estimated size of all of
        // them (estimateBuildBytes); from a limit with room for every build down to one the builds do not fit in, each
        // execution returns the expected rows or fails for memory, and leaks nothing
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN y ON w.c = y.c";
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                final StringSink expectedSink = new StringSink();
                expectedSink.put("id\tv\tc\tid1\n");
                final IntList[] yByC = {new IntList(), new IntList(), new IntList()};
                for (int yId = 1; yId <= 16_000; yId++) {
                    final int c = yId % 401;
                    if (c == 100 || c == 200 || c == 300) {
                        yByC[c / 100 - 1].add(yId);
                    }
                }
                for (int tId = 1; tId <= 2_000; tId++) {
                    final int k = tId % 6;
                    final int j = tId % 4;
                    if (k == 0 || j == 0) {
                        continue;
                    }
                    final int c = j * 100;
                    final IntList ys = yByC[j - 1];
                    for (int yi = 0, yn = ys.size(); yi < yn; yi++) {
                        expectedSink.put(tId).put('\t').put(k).put('\t').put(c).put('\t').put(ys.getQuick(yi)).put('\n');
                    }
                }
                final String expected = sortedRows(expectedSink);
                final StringSink actual = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                int succeeded = 0;
                for (long limit : new long[]{256L << 20, 32L << 20, 16L << 20, 8L << 20, 4L << 20, 2L << 20, 1L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        TestUtils.printSql(compiler, context, sql, actual);
                        TestUtils.assertEquals(sql, expected, sortedRows(actual));
                        succeeded++;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                    }
                }
                Assert.assertTrue(succeeded > 0);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT a.a_varchar, b.* FROM all_types a LEFT JOIN all_types b ON a.a_long = b.a_long";
            try {
                final String expectedDigest = computeSelfLeftJoinDigest();
                try (RecordCursorFactory factory = select(sql)) {
                    for (long limit : new long[]{1_024, 256 * 1_024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getVarcharA(0);
                            }
                            Assert.fail("expected the memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                    Assert.assertEquals(expectedDigest, rowsDigest(factory));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinRowsAsofCandidateErrorsAllocateNothingPerFailingRow() throws Exception {
        // the slave rows of each timestamp are a row whose value fails, then a row of the same key that replaces it, so no
        // master row reads a failure: once warm, an execution keeps each failure with the row of its key without
        // allocating, with a tolerance whose evictions drop them too
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x, ((x + 1) / 2) % 3_000 k, ((x + 1) / 2 * 1_000)::TIMESTAMP ts FROM long_sequence(400_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m AS (SELECT x, x % 3_000 k, (x * 2_000 + 500)::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "(SELECT k, ts, x % 90 + CASE WHEN x % 2 = 1 THEN 'y' ELSE '0' END::LONG v FROM s)";
            // the value of the row each master row of the measured window joins, the replacing row of the latest
            // timestamp of its key: the slave rows of timestamp t ms are those of x = 2t - 1 and x = 2t
            long expected = 0;
            for (long x = 50_001; x <= 90_000; x++) {
                long t = 2 * x;
                t -= (t % 3_000 - x % 3_000 + 3_000) % 3_000;
                expected += (2 * t) % 90;
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory factory = select("SELECT max(v) FROM " + right)) {
                    Assert.assertThrows(ImplicitCastException.class, () -> count(factory, sqlExecutionContext));
                }
                for (String tolerance : new String[]{"", " TOLERANCE 10s"}) {
                    try (RecordCursorFactory factory = select("SELECT m.x, s.v FROM m ASOF JOIN " + right + " s ON (k)" + tolerance);
                         TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final long threadId = Thread.currentThread().threadId();
                        long leastAllocated = Long.MAX_VALUE;
                        for (int execution = 0; execution < 6; execution++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                long rows = 0;
                                while (rows < 50_000 && cursor.hasNext()) {
                                    rows++;
                                }
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long checksum = 0;
                                while (rows < 90_000 && cursor.hasNext()) {
                                    rows++;
                                    checksum += record.getLong(1);
                                }
                                leastAllocated = Math.min(leastAllocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(100_000, rows);
                                Assert.assertEquals(expected, checksum);
                            }
                        }
                        // an allocation per failing row would show in every execution; the compiler's work in some does not
                        Assert.assertEquals(0, leastAllocated);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestOnCancellationAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String input = "SELECT * FROM all_types WHERE a_int > -2_000";
            final String sql = "SELECT * FROM (" + input + ") LATEST ON ts PARTITION BY a_double";
            final String expected = computeLatestOnAllTypesByDouble();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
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
                    Assert.fail("expected cancellation while emitting");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertEquals(2_047, rowCount);
                }
                breaker.reset();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while reading");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the key and the row id of each of the 10,000 winners stay in memory, while the input streams through
            assertBatchMemoryLimitCharged(sql, input, explicitReadLimit(engine, "all_types", 10_000 * 2 * Long.BYTES, 1), expected, true);
        });
    }

    @Test
    public void testLatestOnIndexCancellationMemoryLimitAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE keys (k SYMBOL)");
            execute("CREATE TABLE m (ts TIMESTAMP, s SYMBOL INDEX, v STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m SELECT timestamp_sequence('2024-01-01', 10_000_000) ts, ('k' || (x % 20_000))::SYMBOL s, rnd_str(100, 100, 0) v
                    FROM long_sequence(40_000)
                    """);
            final String[] mv = readStrColumn("m", "v");
            Assert.assertEquals(40_000, mv.length);
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink expectedM = new StringSink();
            expectedM.put("ts\ts\tv\n");
            for (int x = 20_001; x <= 40_000; x++) {
                appendTimestamp(expectedM, baseTs + (x - 1L) * 10_000_000L);
                expectedM.put("\tk").put(x % 20_000).put('\t').put(mv[x - 1]).put('\n');
            }
            final String sql = "SELECT * FROM m LATEST ON ts PARTITION BY s";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while reading");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                assertFactory(expectedM, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the key and the row id of each of the 20_000 winners stay in memory, the one winner of a key does not
            assertBatchMemoryLimitCharged(sql, "SELECT * FROM m WHERE s = 'k1' LATEST ON ts PARTITION BY s", 20_000 * 2 * Long.BYTES, expectedM, false);
            // a reused factory reads the keys, the rows and the bound key of each execution
            execute("""
                    CREATE TABLE r AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, ('k' || (x % 5))::SYMBOL s, rnd_str(3, 3, 0) v FROM long_sequence(50)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] rvInit = readStrColumn("r", "v");
            final List<long[]> rTsList = new ArrayList<>();
            final List<String> rSymList = new ArrayList<>();
            final List<String> rValList = new ArrayList<>();
            for (int x = 1; x <= 50; x++) {
                rTsList.add(new long[]{baseTs + (x - 1L) * 3_600_000_000L});
                rSymList.add("k" + (x % 5));
                rValList.add(rvInit[x - 1]);
            }
            final Set<String> keyTable = new HashSet<>();
            final String all = "SELECT * FROM r LATEST ON ts PARTITION BY s";
            final String keyed = "SELECT * FROM r WHERE s IN ('k1', $1) AND v > $2 LATEST ON ts PARTITION BY s";
            final String fromKeys = "SELECT * FROM r WHERE s IN (SELECT k FROM keys) LATEST ON ts PARTITION BY s";
            bindVariableService.clear();
            bindVariableService.setStr(0, "k2");
            bindVariableService.setStr(1, "");
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                factories.add(select(all));
                factories.add(select(keyed));
                factories.add(select(fromKeys));
            } catch (Throwable th) {
                Misc.freeObjList(factories);
                sqlExecutionContext.setQueryEngine(previousEngine2);
                throw th;
            }
            try {
                final String[] boundSym = {"k2", "new0", null};
                final String[] boundVal = {"", "a", null};
                for (int round = 0; round < 3; round++) {
                    assertFactory(computeLatestOnR(rTsList, rSymList, rValList, null, false, null), factories.getQuick(0));
                    final Set<String> keyedSet = new HashSet<>();
                    keyedSet.add("k1");
                    if (boundSym[round] != null) {
                        keyedSet.add(boundSym[round]);
                    }
                    assertFactory(computeLatestOnR(rTsList, rSymList, rValList, keyedSet, true, boundVal[round]), factories.getQuick(1));
                    assertFactory(computeLatestOnR(rTsList, rSymList, rValList, keyTable, false, null), factories.getQuick(2));
                    // a newer row of k1, a new key, a key the sub-query now returns and another bound key
                    final String t1 = "2024-01-04T0" + round + ":00";
                    final String t2 = "2024-01-04T0" + round + ":30";
                    execute("INSERT INTO r VALUES ('" + t1 + "', 'k1', 'n" + round + "'), ('" + t2 + "', 'new" + round + "', 'x')");
                    rTsList.add(new long[]{MicrosTimestampDriver.INSTANCE.parseFloorLiteral(t1)});
                    rSymList.add("k1");
                    rValList.add("n" + round);
                    rTsList.add(new long[]{MicrosTimestampDriver.INSTANCE.parseFloorLiteral(t2)});
                    rSymList.add("new" + round);
                    rValList.add("x");
                    execute("INSERT INTO keys VALUES ('k" + (round + 2) + "'), ('new" + round + "')");
                    keyTable.add("k" + (round + 2));
                    keyTable.add("new" + round);
                    bindVariableService.setStr(0, round == 0 ? "new0" : null);
                    bindVariableService.setStr(1, round == 0 ? "a" : null);
                }
            } finally {
                Misc.freeObjList(factories);
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testLatestOnTableCancellationAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT timestamp_sequence('2024-01-01', 60_000_000) ts, x, x::double d, rnd_str(100, 100, 0) v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] tv = readStrColumn("t", "v");
            Assert.assertEquals(5_000, tv.length);
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink expected = new StringSink();
            expected.put("ts\tx\td\tv\n");
            for (int x = 1; x <= 5_000; x++) {
                appendTimestamp(expected, baseTs + (x - 1L) * 60_000_000L);
                expected.put('\t').put(x).put('\t').put((double) x).put('\t').put(tv[x - 1]).put('\n');
            }
            final String sql = "SELECT * FROM t LATEST ON ts PARTITION BY d";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                long rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(1));
                    breaker.cancel();
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.fail("expected cancellation while emitting");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    // the oldest winners come first, in batches of 2,048
                    Assert.assertEquals(2_047, rowCount);
                }
                breaker.reset();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while reading");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the key and the row id of each of the 5,000 winners stay in memory, while the input streams through;
            // LATEST ON defers wide v via late read while the full-table baseline reads every column eagerly
            final long winnerLimit = 5_000 * 2 * Long.BYTES;
            assertBatchMemoryLimitCharged(
                    sql,
                    "SELECT * FROM t",
                    explicitReadLimit(engine, "t", winnerLimit, 1),
                    isExplicitRead() ? winnerLimit + 64 * 1024 : winnerLimit,
                    expected,
                    false
            );
        });
    }

    @Test
    public void testLatestRowsAllocateNothingPerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE la AS (SELECT x, (x % 1_000)::INT k, x * 3 v, timestamp_sequence('2024-01-01', 100_000) ts"
                    + " FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the latest rows keep scan row ids over a derived input and the table read newest first, and copies of the
            // rows of a computed column; 1,000 keys win among a quarter of the rows, then among all of them
            final String[] queries = {
                    "SELECT * FROM (SELECT * FROM la WHERE x <= $1) LATEST ON ts PARTITION BY k",
                    "SELECT * FROM la WHERE x <= $1 LATEST ON ts PARTITION BY k",
                    "SELECT * FROM (SELECT k, v + x w, ts FROM la WHERE x <= $1) LATEST ON ts PARTITION BY k"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String sql : queries) {
                    bindVariableService.clear();
                    bindVariableService.setLong(0, 50_000);
                    try (RecordCursorFactory factory = select(sql)) {
                        final long[] allocated = new long[2];
                        for (int pass = 0; pass < 3; pass++) {
                            for (int share = 0; share < 2; share++) {
                                bindVariableService.setLong(0, share == 0 ? 50_000 : 200_000);
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long winners = 0;
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        winners++;
                                    }
                                }
                                allocated[share] = scope.getBean().getThreadAllocatedBytes(threadId) - before;
                                Assert.assertEquals(sql, 1_000, winners);
                            }
                        }
                        // 150,000 rows more, so an allocation per row would take megabytes
                        Assert.assertTrue(sql + ": " + allocated[0] + " then " + allocated[1], allocated[1] < allocated[0] + 50_000);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitFromTheEndKeepsOnlyItsRowsWithinQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            // a row takes about 1.6 KB, so that a batch of them outgrows the limit and the rows a LIMIT keeps do not
            execute("""
                    CREATE TABLE w AS (
                        SELECT x::int a, rpad('v' || x, 400, 'x')::STRING str, rnd_bin(400, 400, 0) bin, rnd_double_array(1, 0, 50) arr,
                            timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] wRows = readAllFormattedRows("w");
            Assert.assertEquals(6_001, wRows.length);
            final String[] queries = {
                    "SELECT * FROM w WHERE a > 0 LIMIT -7",
                    "SELECT * FROM w WHERE a > 0 LIMIT -10, -3",
                    "SELECT * FROM w WHERE a > 0 LIMIT 5_990, -3",
                    "SELECT * FROM w WHERE a % 1_000 > 990 LIMIT 40, -3"
            };
            final String[] expectedQueries = new String[4];
            expectedQueries[0] = sliceFormattedRows(wRows, 5_993, 6_000);
            expectedQueries[1] = sliceFormattedRows(wRows, 5_990, 5_997);
            expectedQueries[2] = sliceFormattedRows(wRows, 5_990, 5_997);
            final StringSink filteredSink = new StringSink();
            filteredSink.put(wRows[0]);
            final IntList modMatches = new IntList();
            for (int a = 1; a <= 6_000; a++) {
                if (a % 1_000 > 990) {
                    modMatches.add(a);
                }
            }
            for (int idx = 40, hi = modMatches.size() - 3; idx < hi; idx++) {
                filteredSink.put(wRows[modMatches.getQuick(idx)]);
            }
            expectedQueries[3] = filteredSink.toString();
            final StringSink actual = new StringSink();
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedQueries[q];
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "w", 256 * 1024L, 1));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    printSql(sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                assertBatch(sql, expected, "ts");
            }
            // a chunk holds at most a batch of rows, and the chunk size follows the bounds of each execution
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final String[][] limitCases = {
                    {"-2_049, -2_042", "3952", "3958"},
                    {"-4_097", "1904", "6000"},
                    {"10, -2_049", "11", "3951"},
                    {"5_000, -1", "5001", "5999"}
            };
            for (String[] limitCase : limitCases) {
                final int lo = Integer.parseInt(limitCase[1]);
                final int hi = Integer.parseInt(limitCase[2]);
                final StringSink limitExpected = new StringSink();
                limitExpected.put("a\tts\n");
                for (int a = lo; a <= hi; a++) {
                    limitExpected.put(a).put('\t');
                    appendTimestamp(limitExpected, baseTs + (a - 1L) * 60_000_000L);
                    limitExpected.put('\n');
                }
                assertBatch("SELECT a, ts FROM w WHERE a > 0 LIMIT " + limitCase[0], limitExpected.toString(), "ts");
            }
            bindVariableService.clear();
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a FROM w WHERE a > 0 LIMIT $1")) {
                for (long lo : new long[]{-3, -3_000, -2, 4}) {
                    bindVariableService.setLong(0, lo);
                    final StringSink expected = new StringSink();
                    expected.put("a\n");
                    final int start = lo < 0 ? (int) (6_001 + lo) : 1;
                    final int end = lo < 0 ? 6_000 : (int) lo;
                    for (int a = start; a <= end; a++) {
                        expected.put(a).put('\n');
                    }
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testLimitMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            execute("CREATE TABLE wide AS (SELECT x::int a, rnd_varchar(500, 500, 0) v FROM long_sequence(6_000))");
            final String[] wideV = readVarcharColumn("wide", "v");
            Assert.assertEquals(6_000, wideV.length);
            final String narrow = "SELECT a, v FROM wide WHERE a > 0 LIMIT -10";
            final StringSink narrowExpected = new StringSink();
            narrowExpected.put("a\tv\n");
            for (int a = 5_991; a <= 6_000; a++) {
                narrowExpected.put(a).put('\t').put(wideV[a - 1]).put('\n');
            }
            if (isExplicitRead()) {
                // the limit leaves room for a batch of wide rows beside the windows that read them, so the LIMIT shows the
                // rows it keeps against the floor of its scan
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    Assert.assertTrue(memoryFloorOf(compiler, sqlExecutionContext, narrow, QueryEngine.BATCH)
                            <= memoryFloorOf(compiler, sqlExecutionContext, "SELECT a, v FROM wide WHERE a > 0", QueryEngine.BATCH) + 1_024L * 1_024);
                }
            }
            final String sql = "SELECT * FROM all_types WHERE a_int > -1_000 LIMIT -9_000";
            final String[] allRows = readAllFormattedRows("all_types");
            final int[] aInts = readIntColumn("all_types", "a_int");
            final IntList keptRows = new IntList();
            for (int i = 0; i < aInts.length; i++) {
                if (aInts[i] != Numbers.INT_NULL && aInts[i] > -1_000) {
                    keptRows.add(i + 1);
                }
            }
            final StringSink expected = new StringSink();
            expected.put(allRows[0]);
            for (int idx = Math.max(0, keptRows.size() - 9_000), n = keptRows.size(); idx < n; idx++) {
                expected.put(allRows[keptRows.getQuick(idx)]);
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursorFactory volatileTail = select("SELECT * FROM all_types WHERE a_int > -1_000 AND rnd_long(1,2,0) > 0 LIMIT -9_000");
                    RecordCursorFactory unlimited = select("SELECT * FROM all_types WHERE a_int > -1_000");
                    RecordCursorFactory narrowFactory = select(narrow)
            ) {
                final long limit = explicitReadLimit(engine, "all_types", 1_024L * 1_024, 1);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try (RecordCursor cursor = unlimited.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getInt(4);
                    }
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "wide", 1_024L * 1_024, 1));
                assertFactory(narrowExpected, narrowFactory);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                assertFactory(expected, factory);
                try (RecordCursor cursor = volatileTail.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                assertFactory(expected, volatileTail);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLocatorRetentionUnderMemoryLimitFailsAndReleasesEverything() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, rnd_long() r FROM long_sequence(100_000))");
            final long[] r = readLongColumn("t", "r");
            final long[] negR = new long[r.length];
            for (int i = 0; i < r.length; i++) {
                negR[i] = r[i] == Numbers.LONG_NULL ? Numbers.LONG_NULL : -r[i];
            }
            final int[] order = sortedIndicesByLong(negR, false);
            final StringSink expected = new StringSink();
            expected.put("id\tk\tp\n");
            for (int i = 0; i < 3; i++) {
                final int idx = order[i];
                final int id = idx + 1;
                expected.put(id).put('\t').put(negR[idx]).put('\t');
                appendRpad(expected, Integer.toString(id), 1024, 'p');
                expected.put('\n');
            }
            // dense batches: the sort by a key of the projection keeps every one, about 100 MiB of payload, which the
            // limit refuses
            final String sql = "SELECT id, -r k, rpad(id::VARCHAR, 1024, 'p') p FROM t ORDER BY k";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getVarcharA(2);
                        }
                        Assert.fail("expected the memory limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    for (int i = 0; i < 3 && cursor.hasNext(); i++) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                }
                TestUtils.assertEquals(expected, actual);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLocatorTopKOverLargeInputMatchesLegacyWithinMemoryLimit() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, rnd_long(0, 1_000_000, 0) r, (x % 11)::INT k, timestamp_sequence('2024-01-01', 100_000) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final long[] r = readLongColumn(compiler, context, "t", "r");
            final int[] byRAsc = sortedIndicesByLong(r, false);
            final int[] byRDesc = sortedIndicesByLong(r, true);
            final Integer[] byKRDescObj = new Integer[r.length];
            for (int i = 0; i < r.length; i++) {
                byKRDescObj[i] = i;
            }
            Arrays.sort(byKRDescObj, (a, b) -> {
                final int ka = (a + 1) % 11;
                final int kb = (b + 1) % 11;
                int cmp = Integer.compare(ka, kb);
                if (cmp != 0) {
                    return cmp;
                }
                cmp = Long.compare(r[b], r[a]);
                return cmp != 0 ? cmp : Integer.compare(a, b);
            });
            final String[] expectedShapes = new String[7];
            expectedShapes[0] = formatLocatorTopKRows(r, byRAsc, 0, 10);
            expectedShapes[1] = formatLocatorTopKRows(r, byRDesc, 0, 10);
            expectedShapes[2] = formatLocatorTopKRows(r, byRAsc, r.length - 10, r.length);
            expectedShapes[3] = formatLocatorTopKRows(r, byRAsc, 5, 25);
            final int[] byKRDescTop15 = new int[15];
            for (int i = 0; i < 15; i++) {
                byKRDescTop15[i] = byKRDescObj[i];
            }
            expectedShapes[4] = formatLocatorTopKRows(r, byKRDescTop15, 0, 15);
            final int[] byKDescTop12 = new int[12];
            for (int i = 0; i < 12; i++) {
                byKDescTop12[i] = 10 + i * 11 - 1;
            }
            expectedShapes[5] = formatLocatorTopKRows(r, byKDescTop12, 0, 12);
            final int[] byIdDescTop7 = new int[7];
            for (int i = 0; i < 7; i++) {
                byIdDescTop7[i] = r.length - 1 - i;
            }
            expectedShapes[6] = formatLocatorTopKRows(r, byIdDescTop7, 0, 7);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T04'", context);
            // a payload of 1 KiB per row: 400 MiB that a sort holding its input would retain
            final String input = "SELECT id, r, k, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t";
            final String[] shapes = {
                    " ORDER BY r LIMIT 10", " ORDER BY r DESC LIMIT 10", " ORDER BY r LIMIT -10", " ORDER BY r LIMIT 5, 25",
                    " ORDER BY k, r DESC LIMIT 15", " ORDER BY k DESC LIMIT 12", " ORDER BY id DESC LIMIT 7"
            };
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 20);
            try {
                for (int s = 0; s < shapes.length; s++) {
                    final String sql = "SELECT * FROM (" + input + ")" + shapes[s];
                    assertBatchParallel(compiler, context, sql, expectedShapes[s], true);
                    // candidates that keep only a few rows of their batches move to the copy, at most once each
                    Assert.assertTrue(sql, retainedCopyBytes(compiler, context, sql) < 8L << 20);
                }
                // the limit bounds what a full sort retains: a sort by a key of the projection keeps the projection's rows
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT id, -r nr, k, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY nr", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getVarcharA(3);
                    }
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertNull(context.getMemoryTracker());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testLocatorWindowKeepsNativePayloadInPlaceUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            final String padding = "z".repeat(1024);
            execute("CREATE TABLE wide AS (SELECT x id, (x % 7)::INT k, rnd_double() d, ('" + padding + "' || x)::VARCHAR payload,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(24_001)) TIMESTAMP(ts) PARTITION BY HOUR");
            final double[] ds = readDoubleColumn("wide", "d");
            Assert.assertEquals(24_001, ds.length);
            final long[] rn = new long[ds.length];
            for (int k = 0; k < 7; k++) {
                final List<Integer> part = new ArrayList<>();
                for (int i = 0; i < ds.length; i++) {
                    if ((i + 1) % 7 == k) {
                        part.add(i);
                    }
                }
                part.sort((a, b) -> {
                    final int cmp = Double.compare(ds[a] * 2.0, ds[b] * 2.0);
                    return cmp != 0 ? cmp : Integer.compare(a, b);
                });
                for (int pos = 0, n = part.size(); pos < n; pos++) {
                    rn[part.get(pos)] = pos + 1L;
                }
            }
            final StringSink expected = new StringSink();
            expected.put("id\tpayload\trn\n");
            for (int i = 0; i < ds.length; i++) {
                final int id = i + 1;
                expected.put(id).put('\t').put(padding).put(id).put('\t').put(rn[i]).put('\n');
            }
            // the window's input computes a column, so its rows are not the scan's: the payload of 24 MiB stays on the
            // table's pages, which the window's locators read when it emits the rows
            final String input = "SELECT id, k, d * 2 d2, payload FROM wide";
            final String sql = "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d2) rn FROM (" + input + ")";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                // explicit reads read the payload back for the rows that the window emits, so they need no room for it but
                // that of the windows of the driver
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "wide", 8L << 20, 1));
                assertFactory(expected, factory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutOffsetsReleaseAfterMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 0)");
            final String sql = "SELECT /*+ markout_horizon(m o) */ id, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(100000)) o ORDER BY m.ts + o.x LIMIT 1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the offset build to exceed the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                assertFactory("id\tx\tht\n1\t1\t1970-01-01T00:00:00.000001Z\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializeAppendAfterAllocationFailure() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("n", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("s", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
            final BatchCopier copier = new BatchCopier(metadata);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchView source = new BatchView(3); BatchRecord record = new BatchRecord()) {
                copier.clear(source);
                final ColumnBuffer numbers = source.getBuffer(0, ColumnType.LONG);
                final ColumnBuffer strings = source.getBuffer(1, ColumnType.STRING);
                final ColumnBuffer payloads = source.getBuffer(2, ColumnType.VARCHAR);
                for (int i = 1; i <= 3; i++) {
                    numbers.appendLong(10L * i);
                    strings.append(new StrConstant("s" + i), null);
                    payloads.append(new VarcharConstant(i == 2 ? "x".repeat(2 << 20) : "v" + i), null);
                }
                numbers.publish(source.getColumn(0), null);
                strings.publish(source.getColumn(1), null);
                payloads.publish(source.getColumn(2), null);
                source.setRowCount(3);
                try (BatchView target = new BatchView(3)) {
                    target.open(tracker);
                    copier.append(source, 0, 1, target);
                    Assert.assertTrue(Assert.assertThrows(CairoException.class, () -> copier.append(source, 1, 2, target)).isOutOfMemory());
                    Assert.assertEquals(1, target.getRowCount());
                    copier.append(source, 2, 3, target);
                    Assert.assertEquals(2, target.getRowCount());
                    record.of(target);
                    for (int row = 0; row < 2; row++) {
                        record.setRow(row);
                        final int value = 2 * row + 1;
                        Assert.assertEquals(10L * value, record.getLong(0));
                        TestUtils.assertEquals("s" + value, record.getStrA(1));
                        TestUtils.assertEquals("v" + value, record.getVarcharA(2));
                    }
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testMemoryAccountBatchesOfAReadStayWithinTheShare() throws Exception {
        // document 21, section 3 (batch rows): a hash probe that pairs each row of m with the 100 rows of u of its key,
        // and an UNNEST of 100 elements, publish the output of one read in batches of up to 2_048 rows, which a computed
        // 256-byte VARCHAR makes 276 bytes a row wide, 565_248 bytes a batch. At 16 MiB the 4 drivers and their consumer
        // share 419_430 bytes a batch. Each driver reads a quarter of the 400 rows. Its first read, of 32 rows, it sizes
        // from nothing; from then on it sizes its reads from every batch of a read: once one did not fit the share, the
        // output of a read must fit it whole, so each batch of a read it sized fits. Sized from the first batch of a
        // read alone, its second read, of 23 rows, still published 2_048 rows in a batch.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 100)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(400))"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, (x % 100)::INT k FROM long_sequence(10_000))", context);
            engine.execute("CREATE TABLE a AS (SELECT x id, rnd_double_array(1, 0, 0, 100) arr, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final long limit = 16L << 20;
            final long share = limit / 8 / 4;
            final String[] sqls = {
                    // a LEFT step builds its slave, though it has more rows
                    "SELECT m.id, rpad(u.id::VARCHAR, 256, 'p')::VARCHAR p FROM m LEFT JOIN u ON m.k = u.k",
                    "SELECT a.id, rpad(x::VARCHAR, 256, 'p')::VARCHAR p FROM a, UNNEST(a.arr) AS t(x)"
            };
            final String[] expectedSqls = new String[2];
            final StringSink joinExp = new StringSink();
            joinExp.put("id\tp\n");
            for (int mId = 1; mId <= 400; mId++) {
                final int k = mId % 100;
                final int u0 = k == 0 ? 100 : k;
                for (int j = 0; j < 100; j++) {
                    joinExp.put(mId).put('\t');
                    appendRpad(joinExp, Integer.toString(u0 + j * 100), 256, 'p');
                    joinExp.put('\n');
                }
            }
            expectedSqls[0] = sortedRows(joinExp);
            expectedSqls[1] = computeUnnestRpadExpected(compiler, context);
            for (int s = 0; s < sqls.length; s++) {
                final String sql = sqls[s];
                // the projection runs in the drivers that publish the output of the probe or the UNNEST
                assertPlanLine(compiler, context, sql, "Projection", 4);
                final String expected = expectedSqls[s];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int execution = 0; execution < 2; execution++) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, sortedRows(actual));
                        final long bytes = evidence.getMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES);
                        Assert.assertTrue(sql + ": " + bytes, bytes <= share);
                        Assert.assertTrue(sql + ": " + bytes, bytes > share / 2);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMemoryAccountFailedMorselLetsGoOfItsPages() throws Exception {
        // document 21, section 3 (admission per unit): the two drivers of t's scan collect a hash build. Each day of t is a
        // Parquet row group whose s chunk is one page of 1_000 values of 2_000 bytes, more than the half of 3.5 MiB the
        // pages of the drivers may take, so a driver waits for the page of the other. The first row of the scan fails
        // its morsel once the other driver waits: the driver lets go of its page as it leaves the morsel, which wakes
        // the other, so the query fails with that error. A failed morsel that kept its page left the other driver
        // waiting and the query hanging until its timeout. The factory runs again.
        runParallel(2, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rpad(x::VARCHAR, 2_000, 's')::VARCHAR s, timestamp_sequence('2024-01-01', 86_400_000) ts"
                    + " FROM long_sequence(2_001)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("CREATE TABLE x AS (SELECT 1L k FROM long_sequence(1))", context);
            final AtomicBoolean isArmed = new AtomicBoolean();
            final CountDownLatch waited = new CountDownLatch(1);
            final AtomicBoolean isWaitSeen = new AtomicBoolean();
            // the first row the drivers evaluate keeps its morsel, and the page of its window, until the other driver
            // parks to wait for pages
            registerRowObserver(engine, "fail_once_waited", n -> {
                if (isArmed.compareAndSet(true, false)) {
                    try {
                        isWaitSeen.set(waited.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    throw CairoException.nonCritical().put("morsel fails at ").put(n);
                }
                return n;
            });
            // a LEFT step builds its slave, whose key its scan drivers compute from s
            final String sql = "SELECT x.k, t.id FROM x LEFT JOIN (SELECT id, fail_once_waited(length(s)) v FROM t) t ON x.k = t.v";
            assertPlanLine(compiler, context, sql, "Hash Build", 2);
            final String expected = "k\tid\n1\tnull\n";
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, engine.getConfiguration().getCircuitBreakerConfiguration())) {
                breaker.setTimeout(20_000);
                ((SqlExecutionContextImpl) context).with(breaker);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final long limit = 7L << 19;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    engine.getBatchTestHooks().setPageWaitObserver(waited::countDown);
                    breaker.resetTimer();
                    isArmed.set(true);
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.fail("no row survives the failure");
                            }
                        }
                    });
                    TestUtils.assertContains(failure.getFlyweightMessage(), "morsel fails at 2000");
                    Assert.assertTrue("no driver waited for the page of the failing morsel", isWaitSeen.get());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    engine.getBatchTestHooks().setPageWaitObserver(null);
                    breaker.resetTimer();
                    final StringSink actual = new StringSink();
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                    Assert.assertNotNull(evidence);
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    engine.getBatchTestHooks().setPageWaitObserver(null);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                engine.getFunctionFactoryCache().getFactories().remove("fail_once_waited");
            }
        });
    }

    @Test
    public void testMemoryAccountHashBuildFitsItsEstimate() throws Exception {
        // the preparations of a segment overlap when the memory limit has room for what each reports to take at most, so a
        // build must not take more: twice the values of its 400,000 rows, an INT key and a LONG, as they move into their
        // partitions, 24 bytes a row for its table, and a MiB for each of the four drivers. The scan and the output take
        // 2 MiB. A limit without room for the values themselves fails the query, which then runs again
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x * 100)::INT id, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE y AS (SELECT (x % 1_000)::INT c, x id, timestamp_sequence(0, 100_000L) ts FROM long_sequence(400_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            // a LEFT step builds its slave
            final String sql = "SELECT t.id, y.id FROM t LEFT JOIN y ON t.id = y.c";
            final long rows = 400_000;
            final long values = Integer.BYTES + Long.BYTES;
            final StringSink expSink = new StringSink();
            expSink.put("id\tid1\n");
            for (int tId = 100; tId <= 800; tId += 100) {
                for (int yId = tId; yId <= 400_000; yId += 1_000) {
                    expSink.put(tId).put('\t').put(yId).put('\n');
                }
            }
            final String expected = sortedRows(expSink);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int execution = 0; execution < 3; execution++) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, rows * (2 * values + 24) + (4L << 20) + (2L << 20));
                    TestUtils.assertEquals(expected, sortedRows(printFactoryRows(factory, context)));
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, rows * values);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryAccountLookupOfAHugeMissedKey() throws Exception {
        // a row of e looks up a VARCHAR key of 300_000 bytes that r lacks, which the driver keeps with its other keys
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE r AS (SELECT x id, rpad(x::VARCHAR, 100, 's')::VARCHAR s, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("""
                    CREATE TABLE e AS (
                        SELECT x id, CASE WHEN x = 1 THEN rpad('miss', 300_000, 'm') ELSE rpad((x * 7 % 5_000 + 1)::VARCHAR, 100, 's') END::VARCHAR s,
                            timestamp_sequence('2024-01-01T01:00:00', 1_000_000) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String sql = "SELECT e.id, r.id FROM e ASOF JOIN r ON (s)";
            final StringSink expSink = new StringSink();
            expSink.put("id\tid1\n1\tnull\n");
            for (int x = 2; x <= 2_000; x++) {
                final int rId = (int) ((x * 7L) % 5_000L + 1L);
                expSink.put(x).put('\t');
                if (rId <= 3_600 + x) {
                    expSink.put(rId);
                } else {
                    expSink.put("null");
                }
                expSink.put('\n');
            }
            final String expected = expSink.toString();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                for (long limit : new long[]{4L << 20, 16L << 20}) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                    Assert.assertNotNull(evidence);
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryAccountReadsKeepTheirRowsWhileTheirBatchesFitTheShare() throws Exception {
        // a hash probe that pairs each row of m with the 8 rows of u of its key publishes the output of a read in batches of
        // up to 2_048 pairs of 16 bytes, 32_768 bytes, within the 104_857 bytes a batch the 4 drivers and their consumer
        // share at 4 MiB. While every batch of a read fits the share, the probe's own batches bound what a batch takes, so
        // the probe reads the most rows at once, 2_048, though the output of such a read, 262_144 bytes, would not fit the
        // share whole
        runParallel(4, (engine, compiler, context) -> {
            // each of the 5 drivers has 8_000 rows, as a scan of explicit reads begins with a window of one batch, and reads
            // the rest in one that holds more than the rows of the most that the probe reads at once
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 100)::INT k, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(40_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, (x % 100)::INT k FROM long_sequence(800))", context);
            final String sql = "SELECT m.id, u.id FROM m JOIN u ON m.k = u.k";
            final long limit = 4L << 20;
            final StringSink expSink = new StringSink();
            expSink.put("id\tid1\n");
            for (int mId = 1; mId <= 40_000; mId++) {
                final int k = mId % 100;
                final int u0 = k == 0 ? 100 : k;
                for (int j = 0; j < 8; j++) {
                    expSink.put(mId).put('\t').put(u0 + j * 100).put('\n');
                }
            }
            final String expected = sortedRows(expSink);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                Assert.assertNotNull(evidence);
                TestUtils.assertEquals(expected, sortedRows(actual));
                Assert.assertEquals(2_048, evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS));
                Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES) <= limit / 8 / 5);
                // without a limit, the server default, the reads keep their rows and no stage sizes them
                evidence = memoryFloorRows(factory, context, 0, actual);
                Assert.assertNotNull(evidence);
                TestUtils.assertEquals(expected, sortedRows(actual));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.SIZED_READ_ROWS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.SIZED_BATCH_BYTES));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryAccountVarcharKeyLookupsStayWithinTheLimit() throws Exception {
        // the lookups of 5_000 keys of 64 bytes, alone and with an INT, by each of 4 drivers under a limit of 24 MiB,
        // over native and Parquet partitions
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT x id, (x % 5_000)::INT k, rpad((x % 5_000)::VARCHAR, 64, 'v')::VARCHAR vk,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE m AS (
                        SELECT id, k, rpad(k::VARCHAR, 64, 'v')::VARCHAR vk, ts FROM (
                            SELECT x id, (x * 7 % 5_000 + CASE WHEN x % 50 = 0 THEN 10_000 ELSE 0 END)::INT k,
                                timestamp_sequence('2024-01-01T00:00:05', 10_000_000) ts
                            FROM long_sequence(10_000)
                        )
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String[] sqls = {
                    "SELECT m.id, q.id FROM m ASOF JOIN q ON (vk)",
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (vk) LIST (-5s, 0s, 5s) AS h",
                    "SELECT m.id, q.id FROM m ASOF JOIN q ON (k, vk)"
            };
            final String[] expectedSqls = {
                    expectedFullCacheShape(0),
                    expectedFullCacheShape(7),
                    expectedFullCacheShape(0)
            };
            final long limit = 24L << 20;
            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
                for (int s = 0; s < sqls.length; s++) {
                    final String sql = sqls[s];
                    final String expected = expectedSqls[s];
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink actual = new StringSink();
                        for (int execution = 0; execution < 2; execution++) {
                            Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, actual));
                            TestUtils.assertEquals(sql, expected, actual);
                            // an execution that fails lets go of its keys, so the next takes the same memory
                            Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryFloorAsofAndHorizonUnderALimit() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : MEMORY_FLOOR_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            // every row of d looks up a key of r that its search finds below the newest keys; the driver of d's first
            // rows looks up the oldest key of r, so its search passes every key of r
            engine.execute("CREATE TABLE d AS (SELECT x id, x::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(2_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String all = "SELECT d.id, r.s FROM d ASOF JOIN r ON (k)";
            final StringSink expectedAllSink = new StringSink();
            expectedAllSink.put("id\ts\n");
            for (int x = 1; x <= 2_000; x++) {
                expectedAllSink.put(x).put('\t');
                appendRpad(expectedAllSink, Integer.toString(x), 100 + x % 100, 's');
                expectedAllSink.put('\n');
            }
            final String expectedAll = expectedAllSink.toString();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(all, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                for (long limit : new long[]{0, 20L << 20}) {
                    Assert.assertNotNull(memoryFloorRows(factory, context, limit, actual));
                    TestUtils.assertEquals(expectedAll, actual);
                }
                // a lookup publishes the rows of a batch it reads once it has matched them all, so its batches hold at
                // least the 32 rows of a driver's first batches on average, however long its searches take
                Assert.assertTrue(memoryFloorBatches(factory, context, latestRowsLimit(4)) <= 2_000 / 32);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final String[] sqls = {
                    "SELECT l.id, r.s FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, h.offset, r.s, p.s FROM l HORIZON JOIN r ON (k) HORIZON JOIN r p ON (k) LIST (0s) AS h"
            };
            final StringSink expectedHorizonTwo = new StringSink();
            expectedHorizonTwo.put("id\toffset\ts\ts1\n");
            for (int x = 1; x <= 20_000; x++) {
                final int k = lookupLeftKey(x);
                expectedHorizonTwo.put(x).put("\t0\t");
                if (k >= 1) {
                    appendRpad(expectedHorizonTwo, Integer.toString(k), 100 + k % 100, 's');
                    expectedHorizonTwo.put('\t');
                    appendRpad(expectedHorizonTwo, Integer.toString(k), 100 + k % 100, 's');
                } else {
                    expectedHorizonTwo.put('\t');
                }
                expectedHorizonTwo.put('\n');
            }
            final String[] expectedSqls = {expectedLookupAsof(false, false), expectedHorizonTwo.toString()};
            for (int s = 0; s < sqls.length; s++) {
                final String sql = sqls[s];
                final String expected = expectedSqls[s];
                // the two slaves of the HORIZON JOIN take as much as those of twice the drivers
                final long limit = batchLookupReadLimit(compiler, context, sql, "l", latestRowsLimit(8), 4);
                final QueryEngine previousEngine2 = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int execution = 0; execution < 2; execution++) {
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, actual));
                        TestUtils.assertEquals(sql, expected, actual);
                        // an execution that fails lets go of its keys, so the next takes the same memory
                        Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                    }
                } finally {
                    context.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorAsofBatchPublishesTheRowsBeforeAFilterError() throws Exception {
        assertMemoryLeak(() -> {
            // m's rows search s 3_000 rows apart, past rows the filter rejects, in more steps than one call takes; the
            // filter of the fourth search fails, after the lookup matched the first three rows of the batch over calls
            execute("CREATE TABLE s AS (SELECT x, ((x - 1) * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x, ((x - 1) * 3_000_000_000 + 500_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.x, s.x sx FROM m ASOF JOIN (s WHERE (CASE WHEN x = 6_100 THEN 1000 WHEN x % 5_000 = 0 THEN 1 ELSE 0 END)::DECIMAL(2,0) = 1) s";
            final String expected = "1\tnull\n2\tnull\n3\t5000\nerror: inconvertible value: 1000 [INT -> DECIMAL(2,0)]\n";
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                TestUtils.assertContains(explain(sql), "Frame Lookup");
                for (int execution = 0; execution < 2; execution++) {
                    printRowsBeforeError(factory, actual);
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorAsofDriversKeepAllKeys() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createLookupTables(engine, context);
            final String sql = "SELECT l.id, r.s FROM l ASOF JOIN r ON (k)";
            final String expected = expectedLookupAsof(false, false);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                Assert.assertNotNull(memoryFloorRows(factory, context, 8L << 20, actual));
                TestUtils.assertEquals(expected, actual);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorAsofLooksTheOldestRowUpAgain() throws Exception {
        assertMemoryLeak(() -> {
            // r has a key a row, and l looks up the key of its oldest row, rowid 0, three times at the same position
            execute("CREATE TABLE r AS (SELECT x id, x::INT k, timestamp_sequence('2023-12-31', 1_000_000) ts FROM long_sequence(1_000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE l AS (SELECT x id, 1::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(3)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT l.id, r.id rid FROM l ASOF JOIN r ON (k)";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String expected = "id\trid\n1\t1\n2\t1\n3\t1\n";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    Assert.assertNotNull(memoryFloorRows(factory, sqlExecutionContext, 999 * 35 * 8, actual));
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorAsofLookups() throws Exception {
        // each driver keeps the last row of the 20_000 keys that its searches passed
        final String[] expected = {
                expectedLookupAsof(false, false),
                expectedLookupAsof(false, false),
                expectedLookupAsof(true, false)
        };
        assertBatchMemoryFloorLookups(1, "Frame Lookup", MEMORY_FLOOR_ASOF_SHAPES, expected);
        assertBatchMemoryFloorLookups(4, "Frame Lookup", MEMORY_FLOOR_ASOF_SHAPES, expected);
        assertBatchMemoryFloorLookups(8, "Frame Lookup", MEMORY_FLOOR_ASOF_SHAPES, expected);
    }

    @Test
    public void testMemoryFloorAsofLookupsOfManyKeysMatchLegacy() throws Exception {
        // the drivers look up 5_000 keys, over native partitions, and over Parquet partitions, where they also keep
        // decoded frames of the slave; over explicit reads, a HORIZON JOIN's drivers read m into windows of their own, see
        // batchLookupReadLimit
        final String[] expectedShapes = new String[MEMORY_FLOOR_FULL_CACHE_SHAPES.length];
        for (int i = 0; i < MEMORY_FLOOR_FULL_CACHE_SHAPES.length; i++) {
            expectedShapes[i] = expectedFullCacheShape(i);
        }
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : MEMORY_FLOOR_FULL_CACHE_TABLES) {
                engine.execute(ddl, context);
            }
            for (int i = 0; i < MEMORY_FLOOR_FULL_CACHE_SHAPES.length; i++) {
                final String sql = MEMORY_FLOOR_FULL_CACHE_SHAPES[i];
                assertBatchLookups(compiler, context, sql, expectedShapes[i], batchLookupReadLimit(compiler, context, sql, "m", latestRowsLimit(4), 4));
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (int i = 0; i < MEMORY_FLOOR_FULL_CACHE_SHAPES.length; i++) {
                final String sql = MEMORY_FLOOR_FULL_CACHE_SHAPES[i];
                assertBatchLookups(compiler, context, sql, expectedShapes[i], batchLookupReadLimit(compiler, context, sql, "m", latestRowsLimit(4), 4));
            }
        });
    }

    @Test
    public void testMemoryFloorAsofUnderASort() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createLookupTables(engine, context);
            // the limit holds the rows of l's lookups beside the sort of the 20_000 joined rows with their payload. In 600 runs
            // the query took up to 17.3 MB: 2.5 MB in each of 5 drivers, which is 128 bytes for each key, as the map from a key
            // to its row grows by doubling, and 4 to 5 MB in the sort
            final String sql = "SELECT l.id, r.s FROM l ASOF JOIN r ON (k) ORDER BY l.id DESC";
            final String expected = expectedLookupAsof(false, true);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0; i < 4; i++) {
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink actual = new StringSink();
                        Assert.assertNotNull(memoryFloorRows(factory, context, latestRowsLimit(5) + (2L << 20), actual));
                        TestUtils.assertEquals(expected, actual);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorBatchBuffersReturnToTheSegmentPool() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // without a limit: morsels of 10_000 rows, a quarter of the frame for each driver, in batches of 2_048 rows
            engine.execute("CREATE TABLE t AS (SELECT x id FROM long_sequence(40_000))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t", context).getRecordCursorFactory()) {
                // the second execution takes no buffer the first one wrote: each execution's buffers are its own
                for (int i = 0; i < 2; i++) {
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(1024, cursor.getRecord().getVarcharSize(1));
                            rows++;
                        }
                        Assert.assertEquals(40_000, rows);
                        // once the consumer has read every batch, every buffer the drivers wrote in this execution is back
                        // in the pool they share, and no other is: a view holds none between its batches
                        Assert.assertEquals(0, metrics.get(PlanAnalysis.Metric.HELD_BUFFERS));
                        final long pooledBytes = metrics.get(PlanAnalysis.Metric.POOLED_BUFFER_BYTES);
                        Assert.assertTrue(pooledBytes > 0);
                        // and the pool keeps what was in flight at once: the batches the gather held, and one batch for
                        // each of the 4 drivers and one more, 2_048 values of 1 KiB in 32 pages of 64 KiB and their
                        // 16-byte entries in one
                        final long batchBytes = 33 * 64 * 1024;
                        Assert.assertTrue(pooledBytes <= metrics.get(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) + 5 * batchBytes);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorBatchesShrinkInEveryDecodeWindow() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // parquet hours of 14_400 rows; 'b' is every 8th row, which an index reads, and 'a' the others, which the scan
            // selects by key; the row of the next day keeps the last hour from being the active partition
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, rnd_long() r, CASE WHEN x % 8 = 0 THEN 'b' ELSE 'a' END::SYMBOL g,
                            timestamp_sequence('2024-01-01', 250_000) ts
                        FROM long_sequence(40_000)
                    ), INDEX(g) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("INSERT INTO t (id, r, g, ts) VALUES (0, 0, 'c', '2024-01-02')", context);
            final long[] rValues = readLongColumn(compiler, context, "t", "r");
            long keptCount = 0;
            for (long v : rValues) {
                if (v != Numbers.LONG_NULL && v % 8 == 0) {
                    keptCount++;
                }
            }
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
            final String payload = "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t";
            final long limit = 16L << 20;
            // the 5 drivers and their consumer share 349_525 bytes a batch: 336 rows of a 1 KiB VARCHAR value with its
            // 16-byte entry, read from forward windows, backward windows, the windows a key filter selects rows in, and
            // the packed windows of index reads in either direction
            final Object[][] shapes = {
                    {payload, 40_001L, 336, "Table Scan"},
                    {payload + " ORDER BY ts DESC", 40_001L, 336, "order: ts desc"},
                    {payload + " WHERE g = 'a'", 35_000L, 336, "Frame Scan"},
                    {payload + " WHERE g = 'b'", 5_000L, 336, "Index Scan"},
                    {payload + " WHERE g = 'b' ORDER BY ts DESC", 5_000L, 336, "Index Scan"},
                    // a filter that keeps an eighth of the rows reads its column first and serves the rows it keeps, whose
                    // batches keep no value of the filter column
                    {payload + " WHERE r % 8 = 0", keptCount, 336, "filter: r % 8 = 0"}
            };
            for (Object[] shape : shapes) {
                final String sql = (String) shape[0];
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), (String) shape[3]);
                final PlanAnalysis evidence = assertMemoryFloorBatchRows(compiler, context, sql, limit, (Long) shape[1], (Integer) shape[2]);
                Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0);
            }
        });
    }

    @Test
    public void testMemoryFloorBatchesShrinkOnlyForWideRows() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // morsels of 10_000 rows, a quarter of the frame for each driver, which hold whole batches
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_long() r FROM long_sequence(40_000))", context);
            final long limit = 16L << 20;
            // the 5 drivers and their consumer share an eighth of the limit, 349_525 bytes a batch: 336 rows of a 1 KiB
            // VARCHAR value with its 16-byte entry, and the most a batch takes, 2_048 rows, of an 8-byte LONG
            assertMemoryFloorBatchRows(compiler, context, "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t", limit, 40_000, 336);
            assertMemoryFloorBatchRows(compiler, context, "SELECT id, r + 1 r FROM t", limit, 40_000, 2_048);
            // without a limit, the server default, a batch takes the most rows whatever their width
            assertMemoryFloorBatchRows(compiler, context, "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t", 0, 40_000, 2_048);
        });
    }

    @Test
    public void testMemoryFloorConcurrentProbesShareOneCopyOfTheBuild() throws Exception {
        // over explicit reads the 4 drivers of the build copy the 12 MB of 1.5 KB VARCHARs of cbuild once, and the probes
        // of 4 drivers read them in place: the floor exceeds the floor over mapped frames, whose pages the build keeps, by
        // those values and the windows of one scan at a time, see locatorWindowLimit
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE cbuild AS (SELECT x::INT id, rpad(x::VARCHAR, 1_500, 'c')::VARCHAR v,"
                    + " timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE cprobe AS (SELECT x, (x * 7_919 % 8_000 + 1)::INT id, timestamp_sequence('2024-01-01', 6_000_000) ts"
                    + " FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = "SELECT cprobe.x, cbuild.id, cbuild.v FROM cprobe JOIN cbuild ON cprobe.id = cbuild.id";
            final StringSink expected = new StringSink();
            expected.put("x\tid\tv\n");
            for (int x = 1; x <= 40_000; x++) {
                final int id = (int) ((x * 7_919L) % 8_000L + 1L);
                expected.put(x).put('\t').put(id).put('\t');
                appendRpad(expected, Integer.toString(id), 1_500, 'c');
                expected.put('\n');
            }
            final LocatedRows located = new LocatedRows("cbuild", "cprobe").driving(4).phased().holding(builtValueBytes(engine, "cbuild", "v", 4));
            for (boolean isDirect : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                final long mappedFloor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                Assert.assertTrue(sql, explainBatch(compiler, context, sql).contains(isDirect ? "read: direct_io" : "read: io"));
                final long explicitFloor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                final long bound = locatorWindowLimit(engine, mappedFloor, located);
                Assert.assertTrue("direct=" + isDirect + ": mapped " + mappedFloor + ", explicit " + explicitFloor + ", bound " + bound,
                        explicitFloor <= bound);
                assertBatchMemoryFloorAt(compiler, context, sql, expected, bound);
            }
        });
    }

    @Test
    public void testMemoryFloorFilterPayloadDecompressesEachPageOnce() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(MEMORY_FLOOR_PAGES_TABLE, context);
            final long[] rValues = readLongColumn(compiler, context, "t", "r");
            final StringSink scanSink = new StringSink();
            final StringSink filteredSink = new StringSink();
            scanSink.put("id\tr\ts\n");
            filteredSink.put("id\ts\n");
            for (int i = 0; i < rValues.length; i++) {
                final int id = i + 1;
                final long rv = rValues[i];
                scanSink.put(id).put('\t').put(rv).put('\t');
                appendRpad(scanSink, Integer.toString(id), 64, 's');
                scanSink.put('\n');
                if (rv != Numbers.LONG_NULL && rv > 0) {
                    filteredSink.put(id).put('\t');
                    appendRpad(filteredSink, Integer.toString(id), 64, 's');
                    filteredSink.put('\n');
                }
            }
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String scan = "SELECT id, r, s FROM t";
            final String filtered = "SELECT id, s FROM t WHERE r > 0";
            final String scanRows = scanSink.toString();
            final String filteredRows = filteredSink.toString();
            try {
                // under a limit a morsel of a whole day decodes in windows of 400 KiB; the filter reads r first and the
                // payload of the rows it keeps, id and s, through a progress of its own, so each window holds the page
                // of s the window before it decompressed
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                final PlanAnalysis whole = decodeEvidence(compiler, context, scan, scanRows);
                final PlanAnalysis windows = decodeEvidence(compiler, context, filtered, filteredRows);
                Assert.assertTrue("windows " + windows.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), windows.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 3 * 4);
                // each page of each chunk decompresses once, as in a scan of the three columns
                Assert.assertEquals(whole.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windows.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testMemoryFloorFullSortTakesTheEntriesOfItsInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, rnd_long() r, x::VARCHAR s FROM long_sequence(100_000))");
            // with a VARCHAR column the sort keeps the row of each entry and reads the scan's pages when it emits
            final String sql = "SELECT id, r, s FROM t ORDER BY r";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the sort reads the scan, which tells its rows
                TestUtils.assertContains(explainBatch(compiler, sqlExecutionContext, sql), "|  0 | Sort         |       |       1 |\n|  1 | └─Table Scan | t     |       1 |\n");
                final long[] r = readLongColumn(compiler, sqlExecutionContext, "t", "r");
                final int[] order = sortedIndicesByLong(r, false);
                final StringSink expSink = new StringSink();
                expSink.put("id\tr\ts\n");
                for (int idx : order) {
                    final int id = idx + 1;
                    expSink.put(id).put('\t').put(r[idx]).put('\t').put(id).put('\n');
                }
                final String expected = expSink.toString();
                // a 16-byte entry a row takes 1.6 MB; the sort keeps those entries and the batches of its
                // emission, which entries that doubled as they grew, 2 MiB, would not leave room for
                final long limit = rowIdSortLimit(100_000, 2) + (192 << 10);
                Assert.assertTrue(limit < 2 << 20);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    // explicit reads copy id, r and s, whose short values take only their 16-byte entries, see
                    // locatorReadLimit
                    Assert.assertNotNull(memoryFloorRows(factory, sqlExecutionContext, locatorReadLimit(engine, "t", limit, 100_000, true, 1,
                            new String[0], Long.BYTES, Long.BYTES, 16, 0), actual));
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorHorizonLookups() throws Exception {
        // the drivers of the master's scan each keep the last row of the 20_000 keys of r
        final String[] expected = expectedLookupHorizonShapes();
        assertBatchMemoryFloorLookups(4, "Horizon Join", MEMORY_FLOOR_HORIZON_SHAPES, expected);
        assertBatchMemoryFloorLookups(8, "Horizon Join", MEMORY_FLOOR_HORIZON_SHAPES, expected);
    }

    @Test
    public void testMemoryFloorJoinInputSizesItsBatchesForTheDeliveryItTakes() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT x id, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT x id FROM long_sequence(40_000))", context);
            context.getBindVariableService().setTimestamp(0, 5_000_000_000L);
            final String sql = "SELECT a.id, a.p, b.q FROM (SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM a WHERE ts < $1) a "
                    + "JOIN (SELECT id, rpad(id::VARCHAR, 1024, 'q')::VARCHAR q FROM b) b ON a.id = b.id";
            // the interval of a tells no rows before the bind variable is read, so the join chooses at execution which
            // input it builds; it builds b, and a, which the plan let deliver to a local sink, delivers in order instead
            final String plan = explainBatch(compiler, context, sql);
            TestUtils.assertContains(plan, "Hash Join");
            Assert.assertFalse(plan, plan.contains("Hash Build"));
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 20);
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                        // the first morsel a driver reads under a limit starts with 32 rows of a value whose width no
                        // operator declares, not the whole morsel of 1_250 rows a local sink would take
                        Assert.assertEquals(32, result.remaining());
                        long rows = 0;
                        do {
                            rows += result.remaining();
                            result.skip(result.remaining());
                        } while (result.poll() == ResultBatch.Status.READY);
                        Assert.assertEquals(ResultBatch.Status.END, result.poll());
                        Assert.assertEquals(5_000, rows);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorLocatedSortsStayWithinTheirLocators() throws Exception {
        // over explicit reads a sort keeps its wide column by locator, as one over mapped frames keeps the row ids of its
        // rows: its floor exceeds the floor over mapped frames by the windows of the scan, the locators and the copies of
        // the other columns of the rows it keeps, and the batch it emits, see locatorWindowLimit. Kept in the
        // windows they came from, the rows took 15.3 MiB more than over mapped frames for a sort of the 12 MiB table, and
        // 9.2 MiB more for its top 1_000
        final String[] shapes = {
                "SELECT id, s FROM t ORDER BY r",
                "SELECT id, s FROM t WHERE k <> 3 ORDER BY r",
                "SELECT id, s FROM t ORDER BY r LIMIT 1_000",
                "SELECT id, s FROM t ORDER BY r LIMIT -1_000"
        };
        // the rows each shape keeps at most: those of the table, in lists sized at the input's rows but behind a filter, and
        // the candidates of a LIMIT up to the batch that reaches a compaction at 4_096 rows, in a copy and its spare
        final long[] keptRows = {MEMORY_FLOOR_ROWS, MEMORY_FLOOR_ROWS, 4_095 + BATCH_ROW_COUNT, 4_095 + BATCH_ROW_COUNT};
        final boolean[] isSized = {true, false, true, true};
        final int[] copies = {1, 1, 2, 2};
        final String[] located = {"s"};
        assertMemoryLeak(() -> {
            execute(MEMORY_FLOOR_TABLE);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                final long[] r = readLongColumn(compiler, serial, "t", "r");
                final int[] orderAll = sortedIndicesByLong(r, false);
                final IntList filteredList = new IntList();
                for (int idx : orderAll) {
                    if ((idx + 1) % 11 != 3) {
                        filteredList.add(idx);
                    }
                }
                final int[] orderFiltered = new int[filteredList.size()];
                for (int i = 0; i < orderFiltered.length; i++) {
                    orderFiltered[i] = filteredList.getQuick(i);
                }
                final String[] expectedShapes = {
                        formatIdAndS1024(orderAll, 0, orderAll.length),
                        formatIdAndS1024(orderFiltered, 0, orderFiltered.length),
                        formatIdAndS1024(orderAll, 0, 1_000),
                        formatIdAndS1024(orderAll, orderAll.length - 1_000, orderAll.length)
                };
                for (boolean isDirect : new boolean[]{false, true}) {
                    for (int i = 0; i < shapes.length; i++) {
                        final String sql = shapes[i];
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                        final long mappedFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                        Assert.assertTrue(sql, explainBatch(compiler, serial, sql).contains(isDirect ? "read: direct_io" : "read: io"));
                        final long explicitFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                        // a row keeps id and r, and a NULL entry of s, in its copy
                        final long bound = locatorWindowLimit(engine, "t", mappedFloor, keptRows[i], isSized[i], copies[i], located,
                                Long.BYTES, Long.BYTES, 16, 0);
                        Assert.assertTrue(sql + " direct=" + isDirect + ": mapped " + mappedFloor + ", explicit " + explicitFloor + ", bound " + bound,
                                explicitFloor <= bound);
                        assertBatchMemoryFloorAt(compiler, serial, sql, expectedShapes[i], bound);
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryFloorLocatedWindowsStayWithinTheirLocators() throws Exception {
        // over explicit reads a stored window keeps a locator of each row for the columns it passes on and does not read, and
        // reads these back as it emits its rows; over mapped frames it leaves all columns in the pages of the table. It
        // holds no storage of the scan, so its floor exceeds the floor over mapped frames by the locators, the copies of the
        // columns it both reads and passes on, the windows of the scan and the batch it emits alone, see locatorWindowLimit
        // the table, the query, the columns the window passes on but does not read, which the scan skips, and the bytes of
        // the locator and of the columns it copies, of each row
        final Object[][] shapes = {
                {"t", "SELECT id, s, sum(r) OVER (PARTITION BY k) w FROM t", "id,s", 8},
                {"t", "SELECT id, s, first_value(r) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) w FROM t WHERE k <> 3", "id,s", 8},
                {"n", "SELECT id, r, v, sum(v) OVER (PARTITION BY k) w FROM n", "id,r", 8 + 8}
        };
        assertMemoryLeak(() -> {
            execute(MEMORY_FLOOR_TABLE);
            execute(MEMORY_FLOOR_NARROW_TABLE);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                final long[] tr = readLongColumn(compiler, serial, "t", "r");
                final long[] nr = readLongColumn(compiler, serial, "n", "r");
                final double[] nv = readDoubleColumn(compiler, serial, "n", "v");
                final String[] expectedShapes = new String[3];
                final double[] sumByK = new double[11];
                final boolean[] hasByK = new boolean[11];
                for (int i = 0; i < tr.length; i++) {
                    if (tr[i] != Numbers.LONG_NULL) {
                        final int k = (i + 1) % 11;
                        sumByK[k] += tr[i];
                        hasByK[k] = true;
                    }
                }
                final StringSink s0 = new StringSink();
                s0.put("id\ts\tw\n");
                for (int i = 0; i < tr.length; i++) {
                    final int id = i + 1;
                    final int k = id % 11;
                    s0.put(id).put('\t');
                    appendRpad(s0, Integer.toString(id), 1024, 'p');
                    s0.put('\t');
                    appendDouble(s0, hasByK[k] ? sumByK[k] : Double.NaN);
                    s0.put('\n');
                }
                expectedShapes[0] = s0.toString();
                final IntList[] tParts = new IntList[11];
                for (int k = 0; k < 11; k++) {
                    tParts[k] = new IntList();
                }
                final int[] posInPart = new int[tr.length];
                for (int i = 0; i < tr.length; i++) {
                    final int k = (i + 1) % 11;
                    if (k != 3) {
                        posInPart[i] = tParts[k].size();
                        tParts[k].add(i);
                    }
                }
                final StringSink s1 = new StringSink();
                s1.put("id\ts\tw\n");
                for (int i = 0; i < tr.length; i++) {
                    final int id = i + 1;
                    final int k = id % 11;
                    if (k == 3) {
                        continue;
                    }
                    final IntList part = tParts[k];
                    final int targetPos = Math.min(part.size() - 1, posInPart[i] + 2);
                    s1.put(id).put('\t');
                    appendRpad(s1, Integer.toString(id), 1024, 'p');
                    s1.put('\t').put(tr[part.getQuick(targetPos)]).put('\n');
                }
                expectedShapes[1] = s1.toString();
                final double[] nSumByK = new double[100];
                final boolean[] nHasByK = new boolean[100];
                for (int i = 0; i < nv.length; i++) {
                    if (Numbers.isFinite(nv[i])) {
                        final int k = (i + 1) % 100;
                        nSumByK[k] += nv[i];
                        nHasByK[k] = true;
                    }
                }
                final StringSink s2 = new StringSink();
                s2.put("id\tr\tv\tw\n");
                for (int i = 0; i < nv.length; i++) {
                    final int id = i + 1;
                    final int k = id % 100;
                    s2.put(id).put('\t').put(nr[i]).put('\t');
                    appendDouble(s2, nv[i]);
                    s2.put('\t');
                    appendDouble(s2, nHasByK[k] ? nSumByK[k] : Double.NaN);
                    s2.put('\n');
                }
                expectedShapes[2] = s2.toString();
                for (boolean isDirect : new boolean[]{false, true}) {
                    for (int sIdx = 0; sIdx < shapes.length; sIdx++) {
                        final Object[] shape = shapes[sIdx];
                        final String table = (String) shape[0];
                        final String sql = (String) shape[1];
                        final String[] located = ((String) shape[2]).split(",");
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                        final long mappedFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                        Assert.assertTrue(sql, explainBatch(compiler, serial, sql).contains(isDirect ? "read: direct_io" : "read: io"));
                        final long explicitFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                        final long bound = locatorWindowLimit(engine, mappedFloor, new LocatedRows(table).skipping(located).emitting(1, located)
                                .keeping("t".equals(table) ? MEMORY_FLOOR_ROWS : MEMORY_FLOOR_NARROW_ROWS, (int) shape[3], false));
                        Assert.assertTrue(sql + " direct=" + isDirect + ": mapped " + mappedFloor + ", explicit " + explicitFloor + ", bound " + bound,
                                explicitFloor <= bound);
                        assertBatchMemoryFloorAt(compiler, serial, sql, expectedShapes[sIdx], bound);
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryFloorNarrowHashBuildHoldsLittleMoreThanItsRows() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE hl AS (SELECT (x * 6_000)::INT id FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE hb AS (SELECT x::INT id, x * 2 a, x * 3 b FROM long_sequence(" + MEMORY_FLOOR_NARROW_ROWS + "))", context);
            final long rows = MEMORY_FLOOR_NARROW_ROWS;
            // what the operators hold beside the rows of a build: of explicit reads also the windows of hb
            final long others = (2L << 20) + (isExplicitRead() ? tableBytes(engine, "hb") : 0);
            for (int workerCount : new int[]{1, 4}) {
                try (SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, workerCount).with(context.getSecurityContext())) {
                    // a row of the build takes its two LONGs, and at most its key and 16 bytes of the table
                    final long wide = heldBytes(compiler, own, "SELECT hl.id, hb.a, hb.b FROM hl LEFT JOIN hb ON hl.id = hb.id");
                    Assert.assertTrue(workerCount + ": " + wide, wide > rows * 16 && wide < rows * 36 + others);
                    // no column that the output does not read
                    final long narrow = heldBytes(compiler, own, "SELECT hl.id, hb.a FROM hl LEFT JOIN hb ON hl.id = hb.id");
                    Assert.assertTrue(workerCount + ": " + narrow, narrow < wide - rows * 7);
                    // an INNER join builds hl, the smaller input, and a filter leaves 500 rows of hb
                    for (String sql : new String[]{"SELECT hl.id, hb.a FROM hl JOIN hb ON hl.id = hb.id",
                            "SELECT hl.id, hb.a, hb.b FROM hl LEFT JOIN (hb WHERE a % 800 = 0) hb ON hl.id = hb.id"}) {
                        final long small = heldBytes(compiler, own, sql);
                        Assert.assertTrue(workerCount + ": " + small, small < others);
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryFloorNarrowSortReservesItsInputRows() throws Exception {
        assertMemoryLeak(() -> {
            execute(MEMORY_FLOOR_NARROW_TABLE);
            final long rows = MEMORY_FLOOR_NARROW_ROWS;
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                final long[] nr = readLongColumn(compiler, serial, "n", "r");
                final double[] nv = readDoubleColumn(compiler, serial, "n", "v");
                final long[] nr2 = new long[nr.length];
                for (int i = 0; i < nr.length; i++) {
                    nr2[i] = nr[i] == Numbers.LONG_NULL ? Numbers.LONG_NULL : nr[i] * 2L;
                }
                final int[] byR = sortedIndicesByLong(nr, false);
                final int[] byR2 = sortedIndicesByLong(nr2, false);
                final IntList k3List = new IntList();
                final IntList vGe0List = new IntList();
                for (int idx : byR2) {
                    if ((idx + 1) % 100 == 3) {
                        k3List.add(idx);
                    }
                    if (Numbers.isFinite(nv[idx]) && nv[idx] >= 0.0) {
                        vGe0List.add(idx);
                    }
                }
                // the sort copies the 28 bytes of each row, whose key it computes, and keeps 16 bytes a row besides, room for
                // which the scan's rows reserve at once; a NULL column holds no bytes
                final String computed = "SELECT id, r * 2 r2, k, v, NULL z FROM n ORDER BY r2";
                final long copied = 3 * reservedCopyBytes(rows, Long.BYTES) + reservedCopyBytes(rows, Integer.BYTES) + rows * 16;
                // the copies and the entries, a key word and a slot a row, take the floor, beside a batch of the scan and
                // the batches of the emission
                assertBatchSortFloor(compiler, serial, computed, formatNarrowSortRows(nr2, nv, byR2, byR2.length, true), copied, rows);
                // over mapped pages the sort keeps the scan row ids of the rows, and explicit reads copy them
                assertBatchSortFloor(compiler, serial, "SELECT id, r, k, v FROM n ORDER BY r", formatNarrowSortRows(nr, nv, byR, byR.length, false), isExplicitRead() ? copied : 0, rows);
                // a LIMIT keeps the rows of its input up to a compaction, at most a batch past twice the limit
                final long limitedRows = 2 * 10_000 - 1 + BATCH_ROW_COUNT;
                final long limited = 2 * (3 * reservedCopyBytes(limitedRows, Long.BYTES) + reservedCopyBytes(limitedRows, Integer.BYTES)) + limitedRows * 16;
                assertBatchSortFloor(compiler, serial, computed + " LIMIT 10_000", formatNarrowSortRows(nr2, nv, byR2, 10_000, true), limited, limitedRows);
                assertBatchSortFloor(compiler, serial, "SELECT id, r, k, v FROM n ORDER BY r LIMIT 10_000", formatNarrowSortRows(nr, nv, byR, 10_000, false), isExplicitRead() ? limited : 0, limitedRows);
                // a copy that holds a VARCHAR, whose values tell their bytes only as they come, grows with its rows: a
                // VARCHAR of at most 9 bytes keeps its value in its 16-byte entry
                final StringSink ksSink = new StringSink();
                ksSink.put("id\tr2\tks\n");
                for (int idx : byR2) {
                    final int id = idx + 1;
                    ksSink.put(id).put('\t').put(nr2[idx]).put('\t').put(id % 100).put('\n');
                }
                assertBatchSortFloor(compiler, serial, "SELECT id, r * 2 r2, k::VARCHAR ks FROM n ORDER BY r2", ksSink,
                        2 * grownCopyBytes(rows, Long.BYTES) + grownCopyBytes(rows, 16) + rows * 16, rows);
                // a filter tells no rows, so the copies and the entries grow with the 2_000 rows the sort keeps, and those of
                // a LIMIT with the rows it keeps up to its first compaction, 10 batches
                assertBatchSortFloor(compiler, serial, "SELECT id, r * 2 r2, k, v FROM n WHERE k = 3 ORDER BY r2",
                        formatNarrowSortSubset(nr2, nv, k3List, k3List.size()), 2_000 * 44, 2_000);
                final long compactedRows = 10 * BATCH_ROW_COUNT;
                assertBatchSortFloor(compiler, serial, "SELECT id, r * 2 r2, k, v FROM n WHERE v >= 0 ORDER BY r2 LIMIT 10_000",
                        formatNarrowSortSubset(nr2, nv, vGe0List, Math.min(10_000, vGe0List.size())),
                        2 * (3 * grownCopyBytes(compactedRows, Long.BYTES) + grownCopyBytes(compactedRows, Integer.BYTES)) + grownLocatorBytes(compactedRows),
                        compactedRows);
                // a LIMIT 0 reads no row and keeps no entry, where the 6_143 rows before a first compaction take 98_288
                // bytes of entries
                Assert.assertTrue(memoryFloorOf(compiler, serial, computed + " LIMIT 0", QueryEngine.BATCH) < 64 << 10);
            }
        });
    }

    @Test
    public void testMemoryFloorNarrowWindowCopiesWhatNoPageHolds() throws Exception {
        assertMemoryLeak(() -> {
            execute(MEMORY_FLOOR_NARROW_TABLE);
            // the read mode, the bytes that the window keeps of a row, and the query
            final Object[][] shapes = {
                    // it keeps the number of the partition of each row, and leaves the columns in the pages of the table
                    {"mmap", 4, "SELECT k, v, sum(v) OVER (PARTITION BY k) w FROM n"},
                    {"mmap", 4, "SELECT id, r, v, sum(v) OVER (PARTITION BY k) w FROM n"},
                    // a copy of each computed column that it passes on: a LONG, and a VARCHAR of 16 bytes that hold its value
                    {"mmap", 4 + 8, "SELECT id, r2, sum(v) OVER (PARTITION BY k) w FROM (SELECT id, r * 2 r2, k, v FROM n)"},
                    {"mmap", 4 + 16, "SELECT id, ks, sum(v) OVER (PARTITION BY k) w FROM (SELECT id, k::VARCHAR ks, k, v FROM n)"},
                    {"mmap", 4 + 16, "SELECT ks, v, sum(v) OVER (PARTITION BY ks) w FROM (SELECT k::VARCHAR ks, v FROM n)"},
                    // explicit reads leave no page: a copy of each column that it reads and passes on, and a locator for the others
                    {"io", 4 + 4 + 8, "SELECT k, v, sum(v) OVER (PARTITION BY k) w FROM n"},
                    {"io", 4 + 8 + 8, "SELECT id, r, v, sum(v) OVER (PARTITION BY k) w FROM n"}
            };
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                for (Object[] shape : shapes) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, (String) shape[0]);
                    final String sql = (String) shape[2];
                    final long kept = (long) MEMORY_FLOOR_NARROW_ROWS * (int) shape[1];
                    final long held = heldBytes(compiler, serial, sql);
                    // its memory grows by doubling
                    Assert.assertTrue(shape[0] + " " + sql + ": " + held, kept <= held && held <= 2 * kept);
                    // a filter leaves 2_000 rows
                    final long filtered = heldBytes(compiler, serial, sql.replace("FROM n", "FROM n WHERE k = 3"));
                    Assert.assertTrue(shape[0] + " " + sql + " filtered: " + filtered, filtered < 512 << 10);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorParquetDriversWaitForThePagesOfOthers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(MEMORY_FLOOR_PAGES_TABLE, context);
            engine.execute("ALTER TABLE t ALTER COLUMN id SET PARQUET(PLAIN)", context);
            // Adaptive primitive page sizing defaults to 32_768 rows (~256 KiB for LONG); pin 8 MiB explicitly so id
            // stays a single ~675 KiB page exceeding half of the 1.25 MiB query limit, exercising page-wait contention.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 << 20);
            try {
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
            }
            final String sql = "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t";
            final String expected = formatSequentialIdAndRpad(200_000, 1024, 'p');
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                // the decompressed pages of the drivers may take half of a limit of 1.25 MiB, less than the page of an id
                // chunk: the driver of the head decodes its windows, and the drivers ahead of it wait for its page
                final PlanAnalysis evidence = memoryFloorRows(factory, context, batchParquetReadLimit(context, "t", 1_310_720, 1), actual);
                Assert.assertNotNull(evidence);
                TestUtils.assertEquals(expected, actual);
                // the limit that has room for the chunks of a row group, which explicit reads hold, has room for the pages
                // of two of them
                Assert.assertTrue("waits " + evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS), isExplicitRead() || evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) > 0);
                // a window reserved the page of the id chunk before it decoded it: 8 bytes a value and the definition
                // levels of the page
                final long page = evidence.getMetric(PlanAnalysis.Metric.RESERVED_PAGE_BYTES);
                Assert.assertTrue("page " + page, page >= 8 * 86_400 && page < 8 * 86_400 + 64);
                // without a limit, the server default, no driver reserves pages or waits for them
                final PlanAnalysis unbounded = memoryFloorRows(factory, context, 0, actual);
                Assert.assertNotNull(unbounded);
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(0, unbounded.getMetric(PlanAnalysis.Metric.RESERVED_PAGE_BYTES));
                Assert.assertEquals(0, unbounded.getMetric(PlanAnalysis.Metric.PAGE_WAITS));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMemoryFloorParquetLocalDriversWaitForThePagesOfOthers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(MEMORY_FLOOR_PAGES_TABLE, context);
            // Adaptive varlen page sizing defaults to 256 KiB pages; pin 8 MiB explicitly so s stays a single ~5.5 MiB
            // page exceeding half of the 10 MiB query limit, exercising cross-driver page-wait contention.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 << 20);
            try {
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
            }
            // the first row a driver aggregates holds it, and the page of its window, until another driver waits for
            // that page, so the pages of the drivers overlap whichever drivers the runtime runs at once
            final AtomicReference<PlanAnalysis> runningMetrics = new AtomicReference<>();
            final AtomicBoolean isHeld = new AtomicBoolean();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            registerRowObserver(engine, "hold_n", n -> {
                final PlanAnalysis metrics = runningMetrics.get();
                if (metrics != null && isHeld.compareAndSet(false, true)) {
                    final long deadline = System.nanoTime() + 10_000_000_000L;
                    while (metrics.getMetric(PlanAnalysis.Metric.PAGE_WAITS) == 0) {
                        if (System.nanoTime() > deadline) {
                            isGuardFired.set(true);
                            break;
                        }
                        Os.pause();
                    }
                }
                return n;
            });
            // the drivers aggregate their own rows, a delivery without a head
            final String sql = "SELECT count() c, sum(hold_n(length(s))) n FROM t";
            Assert.assertFalse(explainBatch(compiler, context, sql).contains("Gather"));
            final String expected = "c\tn\n200000\t12800000\n";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final PlanAnalysis live = PlanAnalysis.forMetrics();
                runningMetrics.set(live);
                final StringSink actual = new StringSink();
                // the pages of the drivers may take half of a limit of 10 MiB, less than the 5.9 MB page of an s chunk:
                // one driver decodes alone, and the others wait until it lets go of its page
                final PlanAnalysis evidence = memoryFloorRows(factory, context, 10L << 20, actual, live);
                Assert.assertNotNull(evidence);
                TestUtils.assertEquals(expected, actual);
                Assert.assertTrue("no driver held its page", isHeld.get());
                Assert.assertFalse("no driver waited for the held page", isGuardFired.get());
                Assert.assertTrue("waits " + evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS), evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) > 0);
                // the 64 bytes of each of the 86_400 values of a day and their lengths, which the page encodes in less
                // than a byte each
                final long page = evidence.getMetric(PlanAnalysis.Metric.RESERVED_PAGE_BYTES);
                Assert.assertTrue("page " + page, page >= 64 * 86_400 && page < 65 * 86_400);
            } finally {
                context.setQueryEngine(previousEngine);
                engine.getFunctionFactoryCache().getFactories().remove("hold_n");
            }
        });
    }

    @Test
    public void testMemoryFloorRepeatPublishersStayWithinTheirLocators() throws Exception {
        // over explicit reads a hash build copies the values of the rows it keeps, which over mapped frames stay in the pages
        // of the table: its floor exceeds the floor over mapped frames by the windows of the scans, those copies and the
        // batch it emits, see locatorWindowLimit
        final String sql = "SELECT hl.id, length(hr.payload) n FROM hl LEFT JOIN hr ON hl.id = hr.id";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hl AS (SELECT (x * 6_000)::INT id FROM long_sequence(3))");
            execute("CREATE TABLE hr AS (SELECT x::INT id, rpad(x::VARCHAR, 2_048, 'z')::VARCHAR payload FROM long_sequence(12_000))");
            final LocatedRows located = new LocatedRows("hr", "hl").holding(builtValueBytes(engine, "hr", "payload", 1));
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
            ) {
                for (boolean isDirect : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    final long mappedFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                    Assert.assertTrue(sql, explainBatch(compiler, serial, sql).contains(isDirect ? "read: direct_io" : "read: io"));
                    final long explicitFloor = memoryFloorOf(compiler, serial, sql, QueryEngine.BATCH);
                    final long bound = locatorWindowLimit(engine, mappedFloor, located);
                    Assert.assertTrue(sql + " direct=" + isDirect + ": mapped " + mappedFloor + ", explicit " + explicitFloor + ", bound " + bound,
                            explicitFloor <= bound);
                    assertBatchMemoryFloorAt(compiler, serial, sql, "id\tn\n6000\t2048\n12000\t2048\n18000\t-1\n", bound);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorSpliceJoinsMatchLegacy() throws Exception {
        // frames of at most 100 rows, so that outputs publish rows of several frames
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        final String[] queries = {
                "SELECT m.*, s.* FROM m SPLICE JOIN s",
                "SELECT m.*, s.* FROM m SPLICE JOIN s ON (k)",
                "SELECT m.*, s.* FROM (m WHERE k = 'a') m SPLICE JOIN (s WHERE k = 'a') s ON (k)",
                "SELECT m.id, m.v, s.id, s.v, s.late FROM m SPLICE JOIN s WHERE s.late IS NOT NULL OR m.id % 7 = 0",
                // a side that computes a column
                "SELECT m.id, m.a, s.id, s.v FROM m SPLICE JOIN (SELECT id, v || '' v, ts FROM s) s",
                "SELECT m.id, m.v, s.id, s.a FROM (SELECT id, k, v || '' v, ts FROM m) m SPLICE JOIN s",
                // a side of a LIMIT
                "SELECT m.id, m.v, s.id, s.v, s.bin FROM m SPLICE JOIN (SELECT * FROM s LIMIT 6_000) s",
                // a master of its timestamp alone
                "SELECT m.ts, s.id, s.v FROM (SELECT ts FROM m LIMIT 2_500) m SPLICE JOIN s",
                // consumers of the join
                "SELECT s.sy, count() c, count(m.id) cm, max(m.d) d, min(s.id) i FROM m SPLICE JOIN s GROUP BY s.sy ORDER BY s.sy",
                "SELECT m.id, m.ts, s.id, s.ts, s.v FROM m SPLICE JOIN s ORDER BY m.ts DESC, s.ts DESC LIMIT 11"
        };
        final CustomisableRunnable splices = (engine, compiler, context) -> {
            createTemporalPayloads(engine, context);
            final TemporalPayloadsModel model = loadTemporalPayloads(compiler, context);
            final String[] expected = expectedSplicePayloadQueries(model);
            final int workers = context.getSharedQueryWorkerCount();
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                // tables slice in place and non-table sides build into SpliceStore; all join time ranges in parallel
                assertPlanLine(compiler, context, sql, "Splice Join", workers);
                assertBatchParallel(compiler, context, sql, expected[q], true);
            }
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00'", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T00'", context);
            for (int q = 0; q < queries.length; q++) {
                assertBatchParallel(compiler, context, queries[q], expected[q], true);
            }
            engine.execute("DROP TABLE m", context);
            engine.execute("DROP TABLE s", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                splices.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, splices);
    }

    @Test
    public void testMemoryFloorSpliceKeepsTheLatestRowPerKey() throws Exception {
        assertBatchTemporalMemoryFloors(false, "Splice Join",
                "SELECT l.id, rr.s FROM l SPLICE JOIN rr ON (k)",
                "SELECT l.id, rr.s FROM l SPLICE JOIN rr"
        );
    }

    @Test
    public void testMemoryFloorSpliceRowIdsMatchReferenceModel() throws Exception {
        // frames of at most 64 rows within hour partitions, so that a key's latest row lies on an earlier frame or
        // partition than the rows it pairs with
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final String[] keys = {"A", "B", "C", "D", null};
            for (int i = 0; i < 4; i++) {
                final int masterCount = 1 + rnd.nextInt(3_000);
                final int slaveCount = 1 + rnd.nextInt(3_000);
                final long[] masterTimestamps = new long[masterCount];
                final String[] masterKeys = new String[masterCount];
                final long[] slaveTimestamps = new long[slaveCount];
                final String[] slaveKeys = new String[slaveCount];
                for (int j = 0, timestamp = 0; j < masterCount; j++) {
                    masterTimestamps[j] = (timestamp += rnd.nextInt(3)) * 3_000_000L;
                    masterKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                for (int j = 0, timestamp = 0; j < slaveCount; j++) {
                    slaveTimestamps[j] = (timestamp += rnd.nextInt(3)) * 3_000_000L;
                    slaveKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                assertBatchSplicePayloads(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys, i % 2 == 1);
            }
        });
    }

    @Test
    public void testMemoryFloorTextOfJoinedRowsFitsItsSinks() throws Exception {
        // STRINGs of 2 KiB over the rows of a join, which a projection computes or the join gathers from its build, for a
        // GROUP BY and for the build of another join. A stage or a sink takes them, so no delivery bounds them: whole
        // batches of them take 4 MiB in each driver and fail both limits, also in a serial plan
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE jl AS (SELECT x id FROM long_sequence(8_192))", context);
            engine.execute("CREATE TABLE jr AS (SELECT x id, (x % 5)::INT g, x % 64 + 1 w FROM long_sequence(8_192))", context);
            engine.execute("CREATE TABLE jd AS (SELECT x id FROM long_sequence(50))", context);
            engine.execute("CREATE TABLE jw AS (SELECT x id, rpad(x::STRING, 1_024, 'p') s FROM long_sequence(64))", context);
            final String[] joins = {
                    "(SELECT jl.id, jr.g, rpad(jl.id::STRING, 1_024, 'p') s FROM jl JOIN jr ON jl.id = jr.id)",
                    "(SELECT jr.id, jr.g, jw.s FROM jr JOIN jw ON jr.w = jw.id)"
            };
            final String[] expectedGrouped = new String[2];
            for (int jIdx = 0; jIdx < 2; jIdx++) {
                final long[] cnts = new long[5];
                final String[] maxS = new String[5];
                for (int id = 1; id <= 8_192; id++) {
                    final int g = id % 5;
                    cnts[g]++;
                    final String s = rpad(Integer.toString(jIdx == 0 ? id : id % 64 + 1), 1_024, 'p');
                    if (maxS[g] == null || s.compareTo(maxS[g]) > 0) {
                        maxS[g] = s;
                    }
                }
                final StringSink gSink = new StringSink();
                gSink.put("g\tc\tm\n");
                for (int g = 0; g < 5; g++) {
                    gSink.put(g).put('\t').put(cnts[g]).put('\t').put(maxS[g]).put('\n');
                }
                expectedGrouped[jIdx] = gSink.toString();
            }
            final String expectedBuilt = "c\tm\n50\t1024\n";
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (int jIdx = 0; jIdx < joins.length; jIdx++) {
                    final String joined = joins[jIdx];
                    final String grouped = "SELECT g, count(s) c, max(s) m FROM " + joined + " GROUP BY g ORDER BY g";
                    assertBatchMemoryFloorAt(compiler, serial, grouped, expectedGrouped[jIdx], 4L << 20);
                    assertBatchMemoryFloorAt(compiler, context, grouped, expectedGrouped[jIdx], 4L << 20);
                    // the build keeps 16 MiB of texts, and each of its drivers a chunk of up to 1 MiB that is not full
                    final String built = "SELECT count() c, max(length(x.s)) m FROM jd LEFT JOIN " + joined + " x ON jd.id = x.id";
                    assertBatchMemoryFloorAt(compiler, serial, built, expectedBuilt, 20L << 20);
                    assertBatchMemoryFloorAt(compiler, context, built, expectedBuilt, 28L << 20);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorTimeJoinsKeepTheLatestRowPerKey() throws Exception {
        assertBatchTemporalMemoryFloors(true, "Horizon Join",
                "SELECT l.id, rr.s FROM l HORIZON JOIN rr ON (k) LIST (-1s, 1s) AS h",
                "SELECT l.id, rr.s FROM (l WHERE id > 0) l HORIZON JOIN rr ON (k) LIST (-1s, 1s) AS h",
                "SELECT l.id, h.offset, rr.s FROM (l WHERE id > 0) l HORIZON JOIN rr RANGE FROM -2s TO 2s STEP 2s AS h"
        );
        assertBatchTemporalMemoryFloors(true, "Asof Join Frame Lookup", "SELECT l.id, rr.s FROM l ASOF JOIN rr ON (k) WHERE rr.id > 0");
    }

    @Test
    public void testMemoryFloorTimeJoinsMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        final String[] horizons = {
                "SELECT m.id, h.offset, s.* FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) LIST (-20s, 0s, 15s) AS h",
                "SELECT m.id, h.offset, s.id, s.v, s.a, s.late FROM (m WHERE id > 0) m HORIZON JOIN s RANGE FROM -30s TO 30s STEP 10s AS h",
                "SELECT m.id, h.offset, s.id, s.v FROM (m WHERE id > 0) m HORIZON JOIN s ON (n) LIST (-1m, 0s) AS h",
                // two slaves, the second filtered
                "SELECT m.id, h.offset, s.v, f.v, f.id FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) HORIZON JOIN (s WHERE id % 3 = 0) f ON (n)"
                        + " LIST (-15s, 0s, 45s) AS h",
                "SELECT h.offset, count() c, max(s.d) d, min(s.id) i FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) LIST (-5s, 5s) AS h"
                        + " GROUP BY h.offset ORDER BY h.offset",
                "SELECT m.k, h.offset, count() c, max(s.d) d, min(s.id) i FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) LIST (-5s, 5s) AS h"
                        + " GROUP BY m.k, h.offset ORDER BY m.k, h.offset",
                // two master keys read one slave column: a master row whose two keys differ matches nothing
                "SELECT m.id, m.k, m.sy, h.offset, s.id FROM (m WHERE id > 0) m HORIZON JOIN s ON m.k = s.k AND m.sy = s.k LIST (0s, 2s) AS h",
                // steps of more horizons than a batch
                "SELECT m.id, h.offset, s.id, s.v FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) RANGE FROM -30m TO 30m STEP 10m AS h"
        };
        final String[] asofs = {
                "SELECT m.id, s.* FROM m ASOF JOIN s ON (k) WHERE s.id IS NULL OR s.id > 0",
                "SELECT m.id, s.id, s.v, s.u FROM m ASOF JOIN s WHERE s.id IS NULL OR s.id > 0",
                // more than 2,048 keys within a tolerance
                "SELECT m.id, s.id, s.v, s.bin FROM m ASOF JOIN s ON (n) TOLERANCE 10s WHERE s.id IS NULL OR s.id > 0",
                "SELECT m.id, s.id, s.st, s.ip FROM m LT JOIN s ON (n) TOLERANCE 20s WHERE s.id IS NULL OR s.id <> m.id",
                "SELECT m.id, s.id, s.late FROM m ASOF JOIN (s WHERE k <> 'b') s ON (k) TOLERANCE 5s WHERE s.id IS NULL OR s.id > 0",
                "SELECT m.id, m.k, m.sy, s.id FROM m ASOF JOIN s ON m.k = s.k AND m.sy = s.k WHERE s.id IS NULL OR s.id > 0",
                // parallel non-table sub-queries (Ordered Build on 4 workers) and single-stream LIMIT sub-queries (sweep)
                "SELECT m.id, s.id, s.v, s.a FROM m ASOF JOIN ((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) s ON (k)",
                "SELECT m.id, s.id, s.v FROM m ASOF JOIN ((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) s",
                "SELECT m.id, s.id, s.v, s.g FROM m ASOF JOIN ((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) s ON (n) TOLERANCE 10s",
                "SELECT m.id, s.id, s.v, s.a FROM m ASOF JOIN (SELECT * FROM s LIMIT 7_000) s ON (k)",
                // each master row reads the key of the slave row 5 seconds before it
                "SELECT me.id, se.id, se.v FROM me ASOF JOIN se ON (n) TOLERANCE 10s WHERE se.id IS NULL OR se.id > 0",
                "SELECT me.id, se.id, se.v FROM me ASOF JOIN ((SELECT * FROM se WHERE id % 2 = 0 UNION ALL SELECT * FROM se WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) se ON (n) TOLERANCE 10s"
        };
        final CustomisableRunnable joins = (engine, compiler, context) -> {
            createTemporalPayloads(engine, context);
            engine.execute("CREATE TABLE se AS (SELECT x::INT id, (x % 3_000)::INT n, rnd_varchar(1, 20, 3) v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE me AS (SELECT x::INT id, ((x + 2_995) % 3_000)::INT n, timestamp_sequence('2024-01-01T00:00:00.5', 1_000_000) ts"
                    + " FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TemporalPayloadsModel model = loadTemporalPayloads(compiler, context);
            final String[] seV = readVarcharColumn(compiler, context, "se", "v");
            final String[] expectedHorizons = expectedHorizonPayloadQueries(model);
            final String[] expectedAsofs = expectedAsofPayloadQueries(model, seV);
            final int workers = context == sqlExecutionContext ? 1 : 4;
            for (int pass = 0; pass < 2; pass++) {
                for (int q = 0; q < horizons.length; q++) {
                    final String sql = horizons[q];
                    assertPlanLine(compiler, context, sql, sql.contains(" GROUP BY h.offset") ? "FusedHorizonAggregate" : "Horizon Join", workers);
                    assertBatchParallel(compiler, context, sql, expectedHorizons[q], true);
                }
                for (int q = 0; q < asofs.length; q++) {
                    final String sql = asofs[q];
                    assertPlanLine(compiler, context, sql, sql.contains(" LT JOIN ") ? "Lt Join" : "Asof Join", workers);
                    assertBatchParallel(compiler, context, sql, expectedAsofs[q], true);
                }
                if (pass == 0) {
                    engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00'", context);
                    engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T00'", context);
                    engine.execute("ALTER TABLE se CONVERT PARTITION TO PARQUET LIST '2024-01-01T00'", context);
                }
            }
            engine.execute("DROP TABLE m", context);
            engine.execute("DROP TABLE s", context);
            engine.execute("DROP TABLE me", context);
            engine.execute("DROP TABLE se", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                joins.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, joins);
    }

    @Test
    public void testMemoryFloorTimeJoinsResumeAfterPendingReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, rnd_symbol('a', 'b', 'c') k, rnd_varchar(1, 30, 3) v, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, rnd_symbol('a', 'b', 'c') k, rnd_varchar(1, 30, 3) v, timestamp_sequence('2023-12-31T23:55', 100_000) ts"
                    + " FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] mk = readSymColumn("m", "k");
            final String[] mv = readVarcharColumn("m", "v");
            final String[] sk = readSymColumn("s", "k");
            final String[] sv = readVarcharColumn("s", "v");
            final String[] expected = expectedPendingTimeJoinQueries(mk, mv, sk, sv);
            // the reads of both inputs pause, and the joins go on with the rows they keep
            final String[] queries = {
                    "SELECT m.id, m.v, s.id, s.v FROM (m WHERE test_latched_counter()) m SPLICE JOIN (s WHERE test_latched_counter()) s",
                    "SELECT m.id, h.offset, s.id, s.v FROM (m WHERE test_latched_counter()) m HORIZON JOIN s ON (k) RANGE FROM -5m TO 5m STEP 1m AS h",
                    "SELECT m.id, s.id, s.v FROM (m WHERE test_latched_counter()) m ASOF JOIN s ON (k) WHERE s.id IS NULL OR s.id > 0"
            };
            for (int q = 0; q < queries.length; q++) {
                for (int period : new int[]{7, 997}) {
                    assertBatchPending(queries[q], expected[q], period);
                }
            }
        });
    }

    @Test
    public void testMemoryFloorWideRowsNative() throws Exception {
        assertBatchMemoryFloorShapes(false);
    }

    @Test
    public void testMemoryFloorWideRowsParquet() throws Exception {
        assertBatchMemoryFloorShapes(true);
    }

    @Test
    public void testMemoryFloorWideRowsParquetPages() throws Exception {
        // one driver decodes its windows whatever the limit, and several wait for the pages of one another: on one
        // driver the batch engine runs within the single-page bound, and on 4 and 8 workers at that bound or at the
        // most its own floor on one driver may grow to on several, which parquetPagesMemoryFloor computes from the
        // shares of the limit, whichever is more
        final LongList baseBounds = new LongList();
        final LongList floors = new LongList();
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                execute(MEMORY_FLOOR_PAGES_TABLE);
                final long[] rValues = readLongColumn(compiler, sqlExecutionContext, "t", "r");
                final String[] expected = expectedParquetPageShapes(rValues);
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                for (int i = 0; i < MEMORY_FLOOR_PAGE_SHAPES.length; i++) {
                    final String sql = MEMORY_FLOOR_PAGE_SHAPES[i];
                    final long bound = batchParquetReadLimit(sqlExecutionContext, "t",
                            Math.max(MEMORY_FLOOR_MIN_LIMIT, MEMORY_FLOOR_PAGE_BYTES[i] + (1L << 20)), 1);
                    final long batchFloor = memoryFloorOf(compiler, sqlExecutionContext, sql, QueryEngine.BATCH);
                    Assert.assertTrue(sql + ": floor " + batchFloor + ", bound " + bound, batchFloor <= bound);
                    assertBatchMemoryFloorAt(compiler, sqlExecutionContext, sql, expected[i], Math.max(MEMORY_FLOOR_MIN_LIMIT, batchFloor));
                    baseBounds.add(bound);
                    floors.add(batchFloor);
                }
                execute("DROP TABLE t");
            }
        });
        for (int workers : new int[]{4, 8}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(MEMORY_FLOOR_PAGES_TABLE, context);
                final long[] rValues = readLongColumn(compiler, context, "t", "r");
                final String[] expected = expectedParquetPageShapes(rValues);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (int i = 0; i < MEMORY_FLOOR_PAGE_SHAPES.length; i++) {
                    assertBatchMemoryFloorAt(compiler, context, MEMORY_FLOOR_PAGE_SHAPES[i], expected[i],
                            Math.max(baseBounds.getQuick(i), parquetPagesMemoryFloor(floors.getQuick(i), MEMORY_FLOOR_PAGE_BYTES[i], workers)));
                }
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testMergeFixKernelsAllocateTheirMergeListsOnlyToMerge() throws Exception {
        // the kernels of an aggregation that merges no partial states hold what its rows and groups need, but none of the
        // three lists of a merge, a long a group each, which only a driver that merges others into its own allocates
        assertMemoryLeak(() -> {
            execute("CREATE TABLE groups AS (SELECT x % 500 l, rnd_double() d FROM long_sequence(20_000))");
            final String sql = "SELECT l, sum(d), count() FROM groups";
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try (RecordCursorFactory factory = select(sql)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long heldApart = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                    // the hash, the number of the group and the address of the states of each row of a batch
                    final long batchLists = (long) BatchRuntime.BATCH_ROW_COUNT * (Integer.BYTES + 2 * Long.BYTES);
                    // the key and two states of each group, in memory that doubles, two slots of the index, and in the
                    // output batch three values and the addresses of the key and the states
                    final long groups = 500L * (2 * 3 * Long.BYTES + 2 * Integer.BYTES + 5 * Long.BYTES);
                    Assert.assertTrue("held apart " + heldApart, heldApart >= batchLists && heldApart < batchLists + groups);
                }
                assertIdleGroupMemory(sql, before);
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentSlicesAllocateNothing() throws Exception {
        // under a limit the slices of the batches whose wide arguments the aggregate computes allocate on the Java heap
        // neither per slice nor per batch: an execution over eight times the rows allocates what one over the rows does
        assertMemoryLeak(() -> {
            // one partition each, which the scan reads with the same objects
            execute("CREATE TABLE w_small AS (SELECT x id, (x % 11)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w_large AS (SELECT x id, (x % 11)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(80_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY");
            final String[] shapes = {
                    "SELECT min(rpad(id::VARCHAR, 1024, 'p')) m, max(rpad(id::VARCHAR, 512, 'q')::VARCHAR) x FROM %s",
                    "SELECT max(rpad(id::VARCHAR, 1024, 'p')) m, min(rpad(id::VARCHAR, 512, 'q')::VARCHAR) x, k FROM %s"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, MEMORY_FLOOR_MIN_LIMIT);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "w_small" : "w_large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getStrA(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMorselSplitWarmSelectionsAllocateNothingPerBatch() throws Exception {
        // once warm, every selection of the rows of a morsel publishes its batches after the first without a heap
        // allocation, over a native day and a Parquet day, which decodes in windows: a range of the frame forward and
        // backward, a key filter, which selects the rows of each window over Parquet, and the rows of one key and of two
        // keys of a bitmap and of a posting index, which a native frame streams through a key cursor and a Parquet frame
        // decodes packed. The reads take one
        // morsel, the day, as the posting reader makes a detached cursor for each; a row of the next day keeps the day
        // from being the active partition, which stays native. A covering read is left out: it claims a morsel of a
        // batch of rows
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000_000);
        assertMemoryLeak(() -> {
            final String[][] shapes = {
                    {"SELECT id, v FROM morsel_split WHERE ts < '2024-01-02'", "Interval Scan"},
                    {"SELECT id, v FROM morsel_split WHERE ts < '2024-01-02' ORDER BY ts DESC", "Interval Scan"},
                    {"SELECT id, v FROM morsel_split WHERE s IN ('k1', 'k2', 'k3', 'k4', 'k5', 'k6', 'k7', 'k8', 'k9', 'k10') AND ts < '2024-01-02'", "Frame Scan"},
                    {"SELECT id, v FROM morsel_split WHERE s = 'k1' AND ts < '2024-01-02'", "Index Scan"},
                    {"SELECT id, v FROM morsel_split WHERE s IN ('k1', 'k2') AND ts < '2024-01-02'", "Index Scan"},
                    {"SELECT id, v FROM morsel_split WHERE s IN ('k1', 'k2') AND ts < '2024-01-02' ORDER BY ts DESC", "Index Scan"}
            };
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                final long threadId = Thread.currentThread().threadId();
                for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                    for (boolean isParquet : new boolean[]{false, true}) {
                        execute("DROP TABLE IF EXISTS morsel_split");
                        execute("CREATE TABLE morsel_split (id LONG, v VARCHAR, s SYMBOL " + index + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                        execute("INSERT INTO morsel_split SELECT x, rpad(x::VARCHAR, 24, '.'), 'k' || (x % 50), timestamp_sequence('2024-01-01', 100_000)"
                                + " FROM long_sequence(120_000)");
                        execute("INSERT INTO morsel_split VALUES (-1, NULL, 'x', '2024-01-02')");
                        if (isParquet) {
                            execute("ALTER TABLE morsel_split CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                        }
                        final String variant = index + (isParquet ? " parquet: " : " native: ");
                        for (String[] shape : shapes) {
                            final String sql = shape[0];
                            TestUtils.assertContains(variant + sql, explainBatch(compiler, sqlExecutionContext, sql), shape[1]);
                            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                                long leastAllocated = Long.MAX_VALUE;
                                for (int execution = 0; execution < 4; execution++) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                        Assert.assertTrue(variant + sql, batch.ensureRows());
                                        batch.skip(batch.remaining());
                                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                        int batches = 0;
                                        while (batch.ensureRows()) {
                                            batch.skip(batch.remaining());
                                            batches++;
                                        }
                                        leastAllocated = Math.min(leastAllocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                        Assert.assertTrue(variant + sql, batches > 0);
                                    }
                                }
                                Assert.assertEquals(variant + sql, 0, leastAllocated);
                            } finally {
                                sqlExecutionContext.setQueryEngine(previousEngine);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testNativeIntegerCountKeepsAggregatePredicateAndBudgetAcrossReopen() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4096);
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_filtered AS (
                        SELECT x id, (x * 1889 % 32000 - 16000)::INT k, (x * 1000000L)::TIMESTAMP ts
                        FROM long_sequence(262177)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String plain = "SELECT k, count(*) FROM count_filtered";
            final String filtered = "SELECT k, count(*) FILTER (WHERE rnd_int(5, 6, 0) <= 6 AND id % 3 = 0) FROM count_filtered ORDER BY k";
            final String observable = "SELECT k, count(*) FILTER (WHERE test_latched_counter() AND id % 3 = 0) FROM count_filtered ORDER BY k";
            final int[] totalCounts = new int[32_000];
            final int[] div3Counts = new int[32_000];
            for (long id = 1; id <= 262_177; id++) {
                final int bucket = (int) ((id * 1889L) % 32_000L);
                totalCounts[bucket]++;
                if (id % 3 == 0) {
                    div3Counts[bucket]++;
                }
            }
            final StringSink plainSink = new StringSink();
            final StringSink filteredSink = new StringSink();
            plainSink.put("k\tcount\n");
            filteredSink.put("k\tcount\n");
            for (int bucket = 0; bucket < 32_000; bucket++) {
                final int k = bucket - 16_000;
                if (totalCounts[bucket] > 0) {
                    plainSink.put(k).put('\t').put(totalCounts[bucket]).put('\n');
                    filteredSink.put(k).put('\t').put(div3Counts[bucket]).put('\n');
                }
            }
            final String expectedPlain = plainSink.toString();
            final String expectedFiltered = filteredSink.toString();
            final long originalLimit = configuration.getQueryMemoryLimitBytes();
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String sql : new String[]{filtered, observable, plain}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final String expected = sql.equals(plain) ? expectedPlain : expectedFiltered;
                    assertPlanLine(compiler, context, sql, "Group By", 1);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024);
                        try (RecordCursor cursor = counts.getCursor(context)) {
                            while (cursor.hasNext()) {
                                // Drain the cursor to execute the aggregation.
                            }
                            Assert.fail("expected the cap to be exceeded");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        for (long limit : new long[]{32 * 1024 * 1024, 0, 32 * 1024 * 1024}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            TestLatchedCounterFunctionFactory.reset(null);
                            TestUtils.assertEquals(sql, inGroupOrder(sql, expected), inGroupOrder(sql, printFactoryRows(counts, context)));
                            if (sql.equals(observable)) {
                                Assert.assertEquals(262177, TestLatchedCounterFunctionFactory.getCount());
                            }
                            Assert.assertNull(context.getMemoryTracker());
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, originalLimit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNumericInSetMemoryFollowsExecution() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder sql = new StringBuilder("select x in ($1");
            for (int i = 2; i <= 8200; i++) {
                sql.append(',').append(i);
            }
            sql.append(") from long_sequence(1)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setLong(0, 1);
            final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS);
            try (RecordCursorFactory factory = select(sql.toString())) {
                Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 65536);
                CairoException error = Assert.assertThrows(CairoException.class, () -> {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                    }
                });
                TestUtils.assertContains(error.getFlyweightMessage(), "query memory limit exceeded");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                for (int bind = 1; bind <= 2; bind++) {
                    bindVariableService.setLong(0, bind);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(bind == 1, cursor.getRecord().getBool(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOperandTextBatchesAllocateNothing() throws Exception {
        // once warm, the text kernels allocate nothing per batch or row on the calling thread: of four runs of each query,
        // one at least allocates nothing at all, as an allocation of the kernels would recur in every run while the JVM's
        // own, as it recompiles a method, does not. The kernels: the column readers of each type, comparisons, a SYMBOL
        // column against a constant and a set, LIKE, transforms, CASE, concat and casts of text that parses
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE operand_text_alloc AS (
                        SELECT x, ('s' || (x % 101)) s, ('vé' || (x % 89))::VARCHAR vc, ('k' || (x % 7))::SYMBOL sym, rnd_bin(2, 8, 1) b,
                            (x % 1_000)::STRING n, ('10.0.' || (x % 250) || '.1')::VARCHAR ip
                        FROM long_sequence(200_000)
                    )""");
            final String[] queries = {
                    "SELECT length(s) a, upper(s) u, s = 's7' e, vc LIKE '%é1%' l, length(vc) n, sym = 'k3' k, sym IN ('k1', 'k2') i, length(b) bl FROM operand_text_alloc",
                    "SELECT CASE WHEN x % 2 = 0 THEN s ELSE vc::STRING END c, concat(s, '-', sym) j, vc::STRING t, s::VARCHAR w, left(vc, 3) p FROM operand_text_alloc",
                    "SELECT s < 's5' AND sym <> 'k0' AND vc LIKE 'vé%' f, n::INT i, n::LONG l, ip::IPv4 a FROM operand_text_alloc"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                for (String sql : queries) {
                    factories.add(select(sql));
                }
                final long threadId = Thread.currentThread().threadId();
                final long[] least = new long[queries.length];
                Arrays.fill(least, Long.MAX_VALUE);
                // every query runs twice before any is measured
                for (int pass = 0; pass < 6; pass++) {
                    for (int i = 0; i < queries.length; i++) {
                        try (RecordCursor cursor = factories.getQuick(i).getCursor(sqlExecutionContext)) {
                            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertTrue(queries[i], batch.ensureRows());
                            batch.skip(batch.remaining());
                            final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                            int batches = 0;
                            while (batch.ensureRows()) {
                                batch.skip(batch.remaining());
                                batches++;
                            }
                            final long allocated = scope.getBean().getThreadAllocatedBytes(threadId) - before;
                            Assert.assertTrue(queries[i], batches > 50);
                            if (pass > 1) {
                                least[i] = Math.min(least[i], allocated);
                            }
                        }
                    }
                }
                for (int i = 0; i < queries.length; i++) {
                    Assert.assertEquals(queries[i], 0, least[i]);
                }
            } finally {
                Misc.freeObjList(factories);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOuterCrossJoinBindVariablesCancellationAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createOuterCrossTables();
            execute("CREATE TABLE big AS (SELECT x::int k, (x % 4)::int w FROM long_sequence(3_000))");
            execute("CREATE TABLE wide AS (SELECT x::int y, rnd_varchar(200, 300, 0) v FROM long_sequence(1_500))");
            final long nul = Numbers.LONG_NULL;
            // a.x = {1,2,3,4,5}, c.y = {10,20,null}, d = {(2,1),(5,2),(null,3),(2,4),(9,5)}
            final int[] aX = {1, 2, 3, 4, 5};
            final int[] cY = {10, 20, Numbers.INT_NULL};
            final int[][] dRows = {{2, 1}, {5, 2}, {Numbers.INT_NULL, 3}, {2, 4}, {9, 5}};
            final String bindSql = "SELECT count() n, sum(c.y) sy, sum(d.w) sw FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k WHERE c.y::LONG > $1 OR d.w::LONG < $2";
            final long[][] bindings = {{nul, nul}, {10, 0}, {0, 3}, {20, 6}, {-1, Long.MAX_VALUE}};
            final QueryEngine prevBindEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            bindVariableService.setLong(0, bindings[0][0]);
            bindVariableService.setLong(1, bindings[0][1]);
            try (RecordCursorFactory bindFactory = select(bindSql)) {
                for (long[] pair : bindings) {
                    bindVariableService.setLong(0, pair[0]);
                    bindVariableService.setLong(1, pair[1]);
                    long n = 0;
                    long sy = 0;
                    boolean hasSy = false;
                    long sw = 0;
                    boolean hasSw = false;
                    for (int[] d : dRows) {
                        boolean matched = false;
                        for (int ax : aX) {
                            if (ax == d[0]) {
                                matched = true;
                                for (int cy : cY) {
                                    final boolean cyMatch = cy != Numbers.INT_NULL && pair[0] != nul && (long) cy > pair[0];
                                    final boolean dwMatch = pair[1] != nul && (long) d[1] < pair[1];
                                    if (cyMatch || dwMatch) {
                                        n++;
                                        if (cy != Numbers.INT_NULL) {
                                            sy += cy;
                                            hasSy = true;
                                        }
                                        sw += d[1];
                                        hasSw = true;
                                    }
                                }
                            }
                        }
                        if (!matched) {
                            if (pair[1] != nul && (long) d[1] < pair[1]) {
                                n++;
                                sw += d[1];
                                hasSw = true;
                            }
                        }
                    }
                    final String expectedBind = "n\tsy\tsw\n" + n + '\t' + (hasSy ? sy : "null") + '\t' + (hasSw ? sw : "null") + '\n';
                    assertFactory(expectedBind, bindFactory);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(prevBindEngine);
            }
            // the build of the CROSS join takes the 375 KB of the texts that the query computes
            final String[] wideV = readVarcharColumn("wide", "v");
            long wideConcatLenSum = 0;
            for (String v : wideV) {
                wideConcatLenSum += (v == null ? 0 : v.length()) + 1L;
            }
            // d has 100 rows (k=1..100, w=k%4): 75 rows have w in {1,2,3} matching 1 row of a x 1500 rows of c;
            // 25 rows have w=0 unmatched -> length(NULL) = -1 each
            final String expectedWide = "n\tl\n" + (75L * wideV.length + 25L) + '\t' + (75L * wideConcatLenSum - 25L) + '\n';
            assertBatchMemoryLimitCharged("SELECT count() n, sum(length(c.v)) l FROM big a CROSS JOIN (SELECT y, concat(v, 'x') v FROM wide) c "
                            + "RIGHT JOIN (SELECT * FROM big WHERE k <= 100) d ON a.k = d.w",
                    "SELECT count() n FROM big a RIGHT JOIN (SELECT * FROM big WHERE k <= 100) d ON a.k = d.w", 384 * 1_024, expectedWide, false);
            final String sql = "SELECT a.k, c.y, d.k FROM big a CROSS JOIN c RIGHT JOIN big d ON a.k = d.k";
            final StringSink expected = new StringSink();
            expected.put("k\ty\tk1\n");
            for (int k = 1; k <= 3_000; k++) {
                expected.put(k).put("\t10\t").put(k).put('\n');
                expected.put(k).put("\t20\t").put(k).put('\n');
                expected.put(k).put("\tnull\t").put(k).put('\n');
            }
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final long rowCount = count(factory, sqlExecutionContext);
                boolean isFirstRowCancelled = false;
                long cancelledEmissions = 0;
                // trips at each check in turn: before the first row, while the CROSS input builds, and while the join emits
                for (int cancelAt = 1; ; cancelAt++) {
                    final int[] checkCount = {0};
                    final int checkToCancel = cancelAt;
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            if (++checkCount[0] == checkToCancel) {
                                cancel();
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    });
                    long emitted = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            emitted++;
                        }
                        Assert.assertEquals(rowCount, emitted);
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        isFirstRowCancelled |= emitted == 0;
                        cancelledEmissions += emitted > 0 ? 1 : 0;
                    }
                }
                Assert.assertEquals(9_000, rowCount);
                Assert.assertTrue(isFirstRowCancelled);
                Assert.assertTrue(cancelledEmissions > 0);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                TestUtils.assertEquals(sortedRows(expected), sortedRows(print(factory)));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOwnershipBatchesReadTheSourceStorage() throws Exception {
        final int frameRows = 4096;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("ownership-storage", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of 16_000 rows in four row groups, then a native day; c becomes VARCHAR after its day became
            // parquet, whose file keeps it INT, so the parquet batches read it converted
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x::INT c, rpad(x::VARCHAR, 20, '.')::VARCHAR v, ARRAY[x::DOUBLE, -x::DOUBLE] a,
                            timestamp_sequence('1970-01-01', 5_400_000) ts
                        FROM long_sequence(32_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            final QueryEngine countEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(1, count(compiler, context, "SELECT * FROM table_partitions('t') WHERE isParquet"));
            } finally {
                context.setQueryEngine(countEngine);
            }
            final String sql = "SELECT x, c, v, a, x xx, ts FROM t";
            final StringSink expectedRows = new StringSink();
            expectedRows.put("x\tc\tv\ta\txx\tts\n");
            for (long x = 1; x <= 32_000; x++) {
                final String xs = Long.toString(x);
                expectedRows.put(x).put('\t').put(xs).put('\t');
                appendRpad(expectedRows, xs, 20, '.');
                expectedRows.put("\t[");
                appendDouble(expectedRows, (double) x);
                expectedRows.put(',');
                appendDouble(expectedRows, (double) -x);
                expectedRows.put("]\t").put(x).put('\t');
                appendTimestamp(expectedRows, (x - 1L) * 5_400_000L);
                expectedRows.put('\n');
            }
            assertBatchParallel(compiler, context, sql, expectedRows, true);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                long pinnedAddress = 0;
                long pinnedValue = 0;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    // the drivers run ahead of the paused consumer and park; the consumer then reads what they left
                    awaitDriversParked(pool);
                    long expected = 1;
                    do {
                        final int rows = batch.remaining();
                        final ColumnView x = Objects.requireNonNull(batch.denseColumn(0));
                        final BufferOwner owner = Objects.requireNonNull(x.getDataOwner());
                        // every column reads the storage of the frame: its decoded and converted values, or its pages
                        for (int column = 1; column < 6; column++) {
                            Assert.assertSame(owner, Objects.requireNonNull(batch.denseColumn(column)).getDataOwner());
                        }
                        Assert.assertEquals(x.getDataAddress(), Objects.requireNonNull(batch.denseColumn(4)).getDataAddress());
                        final boolean isParquet = expected <= 16_000;
                        // explicit reads hold the pages of the native rows too
                        Assert.assertEquals("rows from " + expected, isParquet || isExplicitRead(), owner.getCapacity() > 0);
                        final long address = x.getDataAddress() + (long) x.getIdentityStart() * Long.BYTES;
                        Assert.assertEquals(expected, Unsafe.getLong(address));
                        if (pin == null && isParquet) {
                            pin = Objects.requireNonNull(x.retainData());
                            pinnedAddress = address;
                            pinnedValue = expected;
                        }
                        for (int row = 0; row < rows; row++) {
                            final Record record = batch.nextRow();
                            Assert.assertEquals(expected, record.getLong(0));
                            Assert.assertEquals(expected, record.getLong(4));
                            TestUtils.assertEquals(Long.toString(expected), record.getVarcharA(1));
                            expected++;
                        }
                    } while (batch.ensureRows());
                    Assert.assertEquals(32_001, expected);
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) >= (long) frameRows * Long.BYTES);
                }
                // the pin keeps the decoded frame of the batch after its execution has ended
                Assert.assertEquals(pinnedValue, Unsafe.getLong(pinnedAddress));
                Assert.assertTrue(Unsafe.getMemUsedByTag(tag) > before);
            } finally {
                Misc.free(pin);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testOwnershipCountsHeadWaitsWithLaterOutputReady() throws Exception {
        // a driver waiting for a read counts as parked, so the later morsels need not be ready when the head waits
        readOnTheDriver();
        final TestWorkerPool pool = new TestWorkerPool("ownership-head-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))", context);
            context.changePageFrameSizes(2_000, 2_000);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            final AtomicBoolean isPausing = new AtomicBoolean(true);
            // the first row of the first morsel waits until the test makes it ready; the other seven morsels finish
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) == 1 && TaskWait.current() != null && isPausing.compareAndSet(true, false)) {
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                awaitDriversParked(pool);
                Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                Assert.assertEquals(1, wakes.size());
                Objects.requireNonNull(wakes.poll()).run();
                long x = 0;
                ResultBatch.Status status;
                while ((status = result.poll()) != ResultBatch.Status.END) {
                    if (status == ResultBatch.Status.READY) {
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++x, result.nextRow().getLong(0));
                        }
                    }
                }
                Assert.assertEquals(16_000, x);
                // the consumer waited for one head morsel while later output was ready, however often it polled
                Assert.assertEquals(1, metrics.get(PlanAnalysis.Metric.HEAD_WAITS));
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOwnershipCountsStorageOncePerExchange() throws Exception {
        // the drivers the test awaits park as the gather is full, not for a read
        readOnTheDriver();
        final int frameRows = 8192;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("ownership-identity", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String encoding : new String[]{"DELTA_BINARY_PACKED", "PLAIN"}) {
                // a window decodes deltas to memory of its own, which the tag counts, and points into a page of plain values,
                // whose memory the tag does not count
                final boolean isPlain = encoding.equals("PLAIN");
                engine.execute("CREATE TABLE t (x LONG PARQUET(" + encoding + ", LZ4_RAW), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                engine.execute("INSERT INTO t SELECT x, x::TIMESTAMP FROM long_sequence(" + 16 * frameRows + ")", context);
                engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                final long before = Unsafe.getMemUsedByTag(tag);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t", context).getRecordCursorFactory()) {
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        awaitDriversParked(pool);
                        final long decoded = isPlain ? 16L * (frameRows * Long.BYTES + 1024) : Unsafe.getMemUsedByTag(tag) - before;
                        // four batches of each queued frame read it, and the gather counts it once
                        Assert.assertTrue("decoded " + decoded, decoded >= 4L * frameRows * Long.BYTES);
                        final long retained = metrics.get(PlanAnalysis.Metric.PEAK_RETAINED_BYTES);
                        Assert.assertTrue("retained " + retained + ", decoded " + decoded, retained <= decoded);
                        Assert.assertTrue("retained " + retained, retained >= 2L * frameRows * Long.BYTES);
                        long expected = 1;
                        do {
                            Assert.assertEquals(expected++, cursor.getRecord().getLong(0));
                        } while (expected <= 16L * frameRows && cursor.hasNext());
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(0, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                engine.execute("DROP TABLE t", context);
            }
        });
    }

    @Test
    public void testOwnershipFanOutLanesReuseTheirBuffers() throws Exception {
        final int drivers = 4;
        final int rows = 4_000_000;
        final int warmUpRows = 150_000;
        final TestWorkerPool pool = new TestWorkerPool("ownership-fan-out", drivers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x id, (x % 31)::INT k, x::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE r AS (SELECT x v, (x % 31)::INT k, x::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts)", context);
            // a SPLICE JOIN runs on one thread when a side evaluates an observed filter. This one, which has a row of r
            // with the timestamp of a row of l join it, fans out to drivers that format v; a lane copies each batch it
            // hands to its driver
            TestLatchedCounterFunctionFactory.reset(null);
            final String join = " FROM l SPLICE JOIN (SELECT * FROM r WHERE test_latched_counter() LIMIT 1_000) r ON (k)";
            final String sql = "SELECT l.id, lpad(r.v::VARCHAR, 12, '0')::VARCHAR v" + join;
            // a driver's pool grows only while the batches of the driver in flight outnumber its buffers: at most the
            // gather's window, two morsels a driver, the batch the consumer reads and the one the driver writes, each
            // holding the two columns its lane copies and the offsets and values of v
            final long poolCapacity = drivers * (2L * drivers + 2) * 4;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Round Robin");
                try (RecordCursor cursor = factory.getCursor(context)) {
                    long id = 0;
                    while (id < warmUpRows && cursor.hasNext()) {
                        Assert.assertEquals(++id, cursor.getRecord().getLong(0));
                    }
                    // past the warm-up the lanes and drivers write the buffers their consumed batches returned to their
                    // pools, which grow by their capacity at most, however the batches in flight spread over the
                    // drivers; a buffer for every other one of the 1_880 batches left would take over 900
                    final long mallocs = Unsafe.getMallocCount();
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++id, cursor.getRecord().getLong(0));
                    }
                    final long batchMallocs = Unsafe.getMallocCount() - mallocs;
                    Assert.assertTrue("mallocs over 1_880 batches: " + batchMallocs, batchMallocs <= poolCapacity);
                    Assert.assertEquals(rows, id);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final StringSink expectedLimited = new StringSink();
            expectedLimited.put("id\tv\n");
            for (int id = 1; id <= 50_000; id++) {
                final int v = id <= 1_000 ? id : 1_000 - ((1_000 % 31 - id % 31 + 31) % 31);
                final String vs = Integer.toString(v);
                expectedLimited.put(id).put('\t');
                for (int pad = vs.length(); pad < 12; pad++) {
                    expectedLimited.put('0');
                }
                expectedLimited.put(vs).put('\n');
            }
            assertBatchParallel(compiler, context, sql + " LIMIT 50_000", expectedLimited, true);
            // on its own, the sweep keeps its latest rows as locators of the right input's batches and writes into no
            // pooled buffer: past the warm-up it allocates nothing
            final String direct = "SELECT l.id, r.v" + join;
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile(direct, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                long id = 0;
                while (id < warmUpRows && cursor.hasNext()) {
                    Assert.assertEquals(++id, cursor.getRecord().getLong(0));
                }
                final long mallocs = Unsafe.getMallocCount();
                final long warmWindows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                final long warmFresh = metrics.get(PlanAnalysis.Metric.FRESH_STORAGES);
                final long warmBuilt = metrics.get(PlanAnalysis.Metric.BUILT_STORAGES);
                while (cursor.hasNext()) {
                    Assert.assertEquals(++id, cursor.getRecord().getLong(0));
                }
                if (isExplicitRead()) {
                    // Explicit reads keep a storage for each window in flight. Warm L2 windows (512 KiB) split each
                    // 122_880-row morsel of l into 5 windows, so an OrderedGather with 2 * drivers morsels in flight
                    // can concurrently pin multiple 512 KiB storages per driver. Once built, every released storage
                    // must return warm to its pool without eviction thrash, and most windows must reuse warm storages.
                    final long windows = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS) - warmWindows;
                    final long fresh = metrics.get(PlanAnalysis.Metric.FRESH_STORAGES) - warmFresh;
                    final long built = metrics.get(PlanAnalysis.Metric.BUILT_STORAGES) - warmBuilt;
                    Assert.assertTrue("windows " + windows, windows > 0);
                    Assert.assertEquals("warm storages evicted: fresh=" + fresh + ", built=" + built, built, fresh);
                    Assert.assertTrue("fresh " + fresh + ", windows " + windows, fresh <= drivers * 6L && fresh * 4L < windows);
                } else {
                    Assert.assertEquals(0, Unsafe.getMallocCount() - mallocs);
                }
                Assert.assertEquals(rows, id);
            } finally {
                context.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testOwnershipHeadsAdvanceWhenTheSharedAheadCapacityIsFull() throws Exception {
        final int frameRows = 8192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("ownership-ahead", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String table : new String[]{"a", "b"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x, (x * 2)::TIMESTAMP ts FROM long_sequence(" + 32 * frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + table + " VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            // the merge holds the head of both gathers, whose decoded frames would run ahead by 4 MiB together
            final String sql = "SELECT ts, x FROM (SELECT ts, x FROM a UNION ALL SELECT ts, x FROM b) ORDER BY ts";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Merge Union All");
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final MemoryTracker tracker = context.getMemoryTracker();
                    final long ahead = tracker.getBudget().getGatherAheadBytes();
                    // both gathers ran ahead into the capacity they share, a quarter of the limit, and stopped there
                    Assert.assertTrue("ahead " + ahead, ahead > (1L << 20) / 2 && ahead <= tracker.getLimit() / 4);
                    // the heads advance however full the shared capacity is: every row arrives, each twice
                    long rows = 1;
                    long previous = Long.MIN_VALUE;
                    while (cursor.hasNext()) {
                        final long ts = cursor.getRecord().getTimestamp(0);
                        Assert.assertTrue(ts >= previous);
                        previous = ts;
                        rows++;
                    }
                    Assert.assertEquals(2 * (32L * frameRows + 1), rows);
                    Assert.assertEquals(0, tracker.getBudget().getGatherAheadBytes());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOwnershipQueuedIndexBatchesKeepTheirRows() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("ownership-index", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // each day holds 10_000 rows of key 'a', few enough to read through the index, whose cursor reads a
            // batch of rows at a time into the morsel's storage
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s, timestamp_sequence('2024-01-01', 1_080_000) ts
                        FROM long_sequence(320_000)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT x, s, ts FROM t WHERE s = 'a'";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Ordered Gather");
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    // the batches of each morsel wait in the gather while its driver reads the next rows of the key
                    awaitDriversParked(pool);
                    long expected = 8;
                    do {
                        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                        TestUtils.assertEquals("a", cursor.getRecord().getSymA(1));
                        expected += 8;
                    } while (cursor.hasNext());
                    Assert.assertEquals(320_008, expected);
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) > 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink expectedIndexRows = new StringSink();
            expectedIndexRows.put("x\ts\tts\n");
            for (long x = 8; x <= 320_000; x += 8) {
                expectedIndexRows.put(x).put("\ta\t");
                appendTimestamp(expectedIndexRows, baseTs + (x - 1L) * 1_080_000L);
                expectedIndexRows.put('\n');
            }
            assertBatchParallel(compiler, context, sql, expectedIndexRows, true);
        });
    }

    @Test
    public void testOwnershipQueuedJoinBatchesKeepTheirSlaveRows() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("ownership-joins", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 500_000) ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, rpad(x::VARCHAR, 24, '.')::VARCHAR v, "
                    + "timestamp_sequence('2023-12-31T23:30', 400_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the consumer holds its first batch while the drivers fill the gather: each driver moves on to its next
            // steps, joins and frames while the batches of the earlier ones wait
            final String[] tkRaw = readSymColumn(compiler, context, "t", "k");
            final String[] ukRaw = readSymColumn(compiler, context, "u", "k");
            final byte[] tk = new byte[tkRaw.length];
            for (int i = 0; i < tkRaw.length; i++) {
                tk[i] = tkRaw[i] == null ? 3 : (byte) (tkRaw[i].charAt(0) - 'a');
            }
            final byte[] uk = new byte[ukRaw.length];
            final int[][] uLastByKey = new int[4][ukRaw.length];
            final int[] lastSeen = {-1, -1, -1, -1};
            for (int j = 0; j < ukRaw.length; j++) {
                final byte k = ukRaw[j] == null ? 3 : (byte) (ukRaw[j].charAt(0) - 'a');
                uk[j] = k;
                lastSeen[k] = j;
                for (int key = 0; key < 4; key++) {
                    uLastByKey[key][j] = lastSeen[key];
                }
            }
            final long tBase = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final long uBase = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2023-12-31T23:30");
            final String[] queries = {
                    "SELECT t.id, h.offset, u.id, u.v FROM t HORIZON JOIN u ON (k) LIST (0s) AS h",
                    "SELECT t.id, h.offset, u.id, u.v FROM t HORIZON JOIN u ON (k) RANGE FROM -20s TO 20s STEP 1s AS h",
                    "SELECT t.id, u.id, u.v FROM t ASOF JOIN u ON (k)",
                    "SELECT t.id, u.id, u.v FROM t JOIN u ON (k) WHERE t.id % 97 = u.id % 89"
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink vExpected = new StringSink();
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    try (
                            RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor cursor = batch.getCursor(context)
                    ) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        awaitDriversParked(pool);
                        final Record rec = cursor.getRecord();
                        if (q < 3) {
                            final int minOff = q == 1 ? -20 : 0;
                            final int maxOff = q == 1 ? 20 : 0;
                            final boolean hasOffset = q != 2;
                            final int uIdCol = hasOffset ? 2 : 1;
                            final int uVCol = hasOffset ? 3 : 2;
                            boolean hasRow = true;
                            for (int i = 0; i < tk.length; i++) {
                                final long tTs = tBase + i * 500_000L;
                                final byte mk = tk[i];
                                for (int off = minOff; off <= maxOff; off++) {
                                    Assert.assertTrue(sql, hasRow);
                                    Assert.assertEquals(sql, i + 1L, rec.getLong(0));
                                    if (hasOffset) {
                                        Assert.assertEquals(sql, off * 1_000_000L, rec.getLong(1));
                                    }
                                    final long rel = (tTs + off * 1_000_000L) - uBase;
                                    final int matchJ = rel < 0 ? -1 : uLastByKey[mk][(int) Math.min(uk.length - 1L, rel / 400_000L)];
                                    if (matchJ < 0) {
                                        Assert.assertEquals(sql, Numbers.LONG_NULL, rec.getLong(uIdCol));
                                        Assert.assertNull(sql, rec.getVarcharA(uVCol));
                                    } else {
                                        final long expectedUId = matchJ + 1L;
                                        Assert.assertEquals(sql, expectedUId, rec.getLong(uIdCol));
                                        vExpected.clear();
                                        appendRpad(vExpected, Long.toString(expectedUId), 24, '.');
                                        TestUtils.assertEquals(vExpected, rec.getVarcharA(uVCol).asAsciiCharSequence());
                                    }
                                    hasRow = cursor.hasNext();
                                }
                            }
                            Assert.assertFalse(sql, hasRow);
                        } else {
                            // Unordered inner join: verify exact multiset digest of (t.id, u.id) pairs and every u.v value
                            @SuppressWarnings("unchecked") final IntList[][] tByKeyRem = new IntList[4][89];
                            @SuppressWarnings("unchecked") final IntList[][] uByKeyRem = new IntList[4][89];
                            for (int key = 0; key < 4; key++) {
                                for (int rem = 0; rem < 89; rem++) {
                                    tByKeyRem[key][rem] = new IntList();
                                    uByKeyRem[key][rem] = new IntList();
                                }
                            }
                            for (int i = 0; i < tk.length; i++) {
                                final int id = i + 1;
                                final int rem = id % 97;
                                if (rem < 89) {
                                    tByKeyRem[tk[i]][rem].add(id);
                                }
                            }
                            for (int j = 0; j < uk.length; j++) {
                                final int id = j + 1;
                                uByKeyRem[uk[j]][id % 89].add(id);
                            }
                            long expectedCount = 0;
                            long expectedSumHash = 0;
                            long expectedXorHash = 0;
                            for (int key = 0; key < 4; key++) {
                                for (int rem = 0; rem < 89; rem++) {
                                    final IntList ts = tByKeyRem[key][rem];
                                    final IntList us = uByKeyRem[key][rem];
                                    final int tn = ts.size();
                                    final int un = us.size();
                                    expectedCount += (long) tn * un;
                                    for (int ti = 0; ti < tn; ti++) {
                                        final long tId = ts.getQuick(ti);
                                        for (int ui = 0; ui < un; ui++) {
                                            final long h = mixPairHash(tId, us.getQuick(ui));
                                            expectedSumHash += h;
                                            expectedXorHash ^= h;
                                        }
                                    }
                                }
                            }
                            long actualCount = 0;
                            long actualSumHash = 0;
                            long actualXorHash = 0;
                            do {
                                final long tId = rec.getLong(0);
                                final long uId = rec.getLong(1);
                                vExpected.clear();
                                appendRpad(vExpected, Long.toString(uId), 24, '.');
                                TestUtils.assertEquals(vExpected, rec.getVarcharA(2).asAsciiCharSequence());
                                final long h = mixPairHash(tId, uId);
                                actualCount++;
                                actualSumHash += h;
                                actualXorHash ^= h;
                            } while (cursor.hasNext());
                            Assert.assertEquals(sql, expectedCount, actualCount);
                            Assert.assertEquals(sql, expectedSumHash, actualSumHash);
                            Assert.assertEquals(sql, expectedXorHash, actualXorHash);
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOwnershipStaleWakeOfAnEarlierExecutionResumesNoDriver() throws Exception {
        // drivers must park at the staged waits, and a driver waiting for an asynchronous read parks before its wait
        readOnTheDriver();
        final TestWorkerPool pool = new TestWorkerPool("ownership-stale-wake", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(16_000))", context);
            context.changePageFrameSizes(2_000, 2_000);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            final AtomicInteger waits = new AtomicInteger();
            // the first row of every morsel waits, once in each execution
            final AtomicReference<LongHashSet> paused = new AtomicReference<>(new LongHashSet());
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long x = rec.getLong(0);
                    if (x % 2_000 == 1 && TaskWait.current() != null) {
                        final LongHashSet rows = paused.get();
                        synchronized (rows) {
                            if (!rows.add(x)) {
                                return true;
                            }
                        }
                        waits.incrementAndGet();
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory()) {
                final ObjList<Runnable> stale = new ObjList<>();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertEquals(ResultBatch.Status.PENDING, Objects.requireNonNull(ResultBatch.of(cursor)).poll());
                    awaitDriversParked(pool);
                    for (Runnable wake; (wake = wakes.poll()) != null; ) {
                        stale.add(wake);
                    }
                    Assert.assertTrue(stale.size() > 0);
                }
                // the next execution's drivers wait in their turn; the wakes of the first execution find none of them
                paused.set(new LongHashSet());
                waits.set(0);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    awaitDriversParked(pool);
                    final int waiting = waits.get();
                    for (int i = 0, n = stale.size(); i < n; i++) {
                        stale.getQuick(i).run();
                    }
                    awaitDriversParked(pool);
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertEquals(waiting, waits.get());
                    Assert.assertEquals(waiting, wakes.size());
                    long x = 0;
                    ResultBatch.Status status;
                    while ((status = result.poll()) != ResultBatch.Status.END) {
                        Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                        for (Runnable wake; (wake = wakes.poll()) != null; ) {
                            wake.run();
                        }
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++x, result.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(16_000, x);
                }
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOwnershipValueLargerThanTheExchangeTravelsAsTheHead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("ownership-oversized", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(40_000))", context);
            context.changePageFrameSizes(4_000, 4_000);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // a slot of the gather holds about 100 KiB under this limit; one value of row 20_000 takes 600_000 bytes
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x, CASE WHEN x = 20_000 THEN rpad('v', 600_000, 'w') ELSE 'v' END::VARCHAR v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    long x = 0;
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++x, cursor.getRecord().getLong(0));
                        Assert.assertEquals(x == 20_000 ? 600_000 : 1, cursor.getRecord().getVarcharSize(1));
                    }
                    Assert.assertEquals(40_000, x);
                }
                // a value above the query's limit fails as any allocation over it does
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT x, CASE WHEN x = 20_000 THEN rpad('v', 600_000, 'w') ELSE 'v' END::VARCHAR v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "query memory limit exceeded");
                    Assert.assertTrue(error.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelBlockJoinReadsWideTableWithinBudget() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT 11999::int x)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "z".repeat(2048) + "'::varchar v FROM long_sequence(12000))", context);
            final String sql = "SELECT l.x, r.y, length(r.v) n FROM l LEFT JOIN r ON l.x < r.y";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final long limit = configuration.getQueryMemoryLimitBytes();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "v", 2L << 20, 4));
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(11999, cursor.getRecord().getInt(0));
                        Assert.assertEquals(12000, cursor.getRecord().getInt(1));
                        Assert.assertEquals(2048, cursor.getRecord().getInt(2));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertNull(context.getMemoryTracker());
                }
                for (String join : new String[]{"JOIN", "FULL JOIN"}) {
                    final boolean empty = join.equals("FULL JOIN");
                    if (empty) {
                        engine.execute("TRUNCATE TABLE l", context);
                    }
                    try (RecordCursorFactory all = compiler.compile("SELECT r.y, r.v FROM l " + join + " r ON r.y <= l.x", context).getRecordCursorFactory();
                         RecordCursor cursor = all.getCursor(context)) {
                        final BitSet ys = new BitSet();
                        while (cursor.hasNext()) {
                            final int y = cursor.getRecord().getInt(0);
                            Assert.assertFalse(ys.get(y));
                            ys.set(y);
                            Assert.assertEquals(2048, cursor.getRecord().getVarcharA(1).size());
                        }
                        final int count = empty ? 12_000 : 11_999;
                        Assert.assertEquals(count, ys.cardinality());
                        Assert.assertEquals(count + 1, ys.length());
                        Assert.assertFalse(ys.get(0));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelBlockJoinReferencesFilteredTableWithinBudget() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (11995)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "z".repeat(2048) + "'::varchar v FROM long_sequence(12000))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT l.x, s.y, length(s.v) n FROM l FULL JOIN (SELECT * FROM r WHERE y%2 = 0) s ON l.x < s.y";
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Join") && line.endsWith("4 |")));
            final long limit = configuration.getQueryMemoryLimitBytes();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "v", 2L << 20, 4));
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record row = cursor.getRecord();
                        final BitSet ys = new BitSet();
                        while (cursor.hasNext()) {
                            final int y = row.getInt(1);
                            Assert.assertTrue(y > 0 && y <= 12_000 && y % 2 == 0 && !ys.get(y));
                            ys.set(y);
                            Assert.assertEquals(y > 11_995 ? 11_995 : Numbers.INT_NULL, row.getInt(0));
                            Assert.assertEquals(2048, row.getInt(2));
                        }
                        Assert.assertEquals(6_000, ys.cardinality());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelGatherFitsQueryMemoryBudget() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-gather", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE quotes AS (SELECT x FROM long_sequence(200000))", context);
            context.changePageFrameSizes(50_000, 50_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try (RecordCursorFactory factory = compiler.compile("SELECT x, rpad(x::VARCHAR, 256, '.')::VARCHAR FROM quotes", context).getRecordCursorFactory()) {
                for (long budget : new long[]{32L << 20, 0}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, budget);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        awaitDriversParked(pool);
                        long expected = 1;
                        do {
                            Assert.assertEquals(expected++, cursor.getRecord().getLong(0));
                            Assert.assertEquals(256, cursor.getRecord().getVarcharSize(1));
                        } while (cursor.hasNext());
                        Assert.assertEquals(200_001, expected);
                    }
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                // one gather delivers the rows of both scans, while each scan under a LIMIT has a gather of its own, and the
                // two share what one would hold
                final Object[][] unions = {
                        {"SELECT x FROM quotes UNION ALL SELECT -x FROM quotes", 8L << 20},
                        {"(SELECT x FROM quotes LIMIT 150_000) UNION ALL (SELECT -x FROM quotes LIMIT 150_000)", 4L << 20}
                };
                for (Object[] union : unions) {
                    try (
                            RecordCursorFactory unionFactory = compiler.compile((String) union[0], context).getRecordCursorFactory();
                            RecordCursor cursor = unionFactory.getCursor(context)
                    ) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals((String) union[0], (long) union[1], context.getMemoryTracker().getBudget().getGatherByteLimit());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelPartialGroupsRecoverAfterMemoryLimit() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE g AS (SELECT x k, x v FROM long_sequence(100000))", context);
            final long limit = configuration.getQueryMemoryLimitBytes();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT k, min(v) FROM g", context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    cursor.hasNext();
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
                Assert.assertNull(context.getMemoryTracker());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024 * 1024);
                for (int execution = 0; execution < 2; execution++) {
                    Assert.assertEquals(100000, count(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            }
        });
    }

    @Test
    public void testParquetConvertedColumnsMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT i, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, '2024-01-02')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t ALTER COLUMN i TYPE STRING");
            assertBatchParquetPartitions("t", 1);
            // a forward and a backward read decode and convert the frame in windows, which the limit holds, where the
            // STRING values of the whole frame, 34 bytes a row, would not fit
            final StringSink expected = new StringSink();
            expected.put("i\n");
            for (int i = 1; i <= 100_000; i++) {
                expected.put(i).put('\n');
            }
            expected.put("1\n");
            final StringSink expectedBackward = new StringSink();
            expectedBackward.put("i\n1\n");
            for (int i = 100_000; i >= 1; i--) {
                expectedBackward.put(i).put('\n');
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory factory = select("SELECT i FROM t ORDER BY ts DESC")) {
                    TestUtils.assertEquals(expectedBackward, print(factory));
                }
                try (RecordCursorFactory factory = select("SELECT i FROM t")) {
                    TestUtils.assertEquals(expected, print(factory));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testPostingReadOfNullAndAnotherKeyAllocatesNothingPerWindow() throws Exception {
        // the index lists no row above the column, so a read of NULL takes them from a cursor of its own: the windows of the
        // rows, of 65_536 each, share it, and that of the other key
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");
            execute("ALTER TABLE p ADD COLUMN k SYMBOL INDEX TYPE POSTING");
            execute("INSERT INTO p SELECT 1_000_000 + x, (1_000_000 + x)::TIMESTAMP, CASE WHEN x % 100 = 0 THEN 'A' ELSE 'B' END FROM long_sequence(200_000)");
            execute("CREATE TABLE keys AS (SELECT (CASE WHEN x = 1 THEN NULL ELSE 'A' END)::SYMBOL k FROM long_sequence(2))");
            sqlExecutionContext.changePageFrameSizes(2_000_000, 2_000_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v FROM p WHERE k IN (SELECT k FROM keys)");
                 TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                long least = Long.MAX_VALUE;
                for (int pass = 0; pass < 6; pass++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(batch.ensureRows());
                        long rows = batch.remaining();
                        batch.skip(batch.remaining());
                        final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                        while (batch.ensureRows()) {
                            rows += batch.remaining();
                            batch.skip(batch.remaining());
                        }
                        least = Math.min(least, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                        Assert.assertEquals(1_002_000, rows);
                    }
                }
                Assert.assertEquals(0, least);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPostingScanStreamsUnderQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO p SELECT timestamp_sequence(0, 1), CASE x % 100 WHEN 1 THEN 'A' WHEN 2 THEN 'B' ELSE 'Z' END, x"
                    + " FROM long_sequence(1_000_000)");
            sqlExecutionContext.changePageFrameSizes(1_000_000, 1_000_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
            try {
                for (boolean backward : new boolean[]{false, true}) {
                    final String sql = "SELECT v FROM p WHERE k IN ('B','A','B')" + (backward ? " ORDER BY ts DESC LIMIT 5" : "");
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int limit : new int[]{3, backward ? 5 : 20_000}) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                for (int i = 0; i < limit; i++) {
                                    final int index = backward ? 19_999 - i : i;
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(100L * (index / 2) + 1 + index % 2, record.getLong(0));
                                }
                                if (limit > 3) {
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            }
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testQueryBudgetBlockJoinReadsItsInputOnce() throws Exception {
        // the block join reads d once and keeps it, however many rows of l meet it: one evaluation of the filter per row
        // of r. Its VARCHARs stay in the table, whose pages the query maps, or in the windows it read
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (0), (1)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(640) + "'::varchar v FROM long_sequence(14_000))", context);
            final String sql = "SELECT l.x, d.y, length(d.v) n FROM l CROSS JOIN (SELECT y * 2 y, v FROM r WHERE test_latched_counter()) d";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "r", 16L << 20, 1));
                TestLatchedCounterFunctionFactory.reset(null);
                final BitSet[] ys = {new BitSet(), new BitSet()};
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record row = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final int y = row.getInt(1);
                        Assert.assertTrue(y % 2 == 0 && !ys[row.getInt(0)].get(y / 2));
                        ys[row.getInt(0)].set(y / 2);
                        Assert.assertEquals(640, row.getInt(2));
                    }
                }
                for (BitSet y : ys) {
                    Assert.assertEquals(14_000, y.cardinality());
                    Assert.assertEquals(14_001, y.length());
                }
                Assert.assertNull(context.getMemoryTracker());
                Assert.assertEquals(14_000, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testQueryBudgetFailsAtTheLimitAndTheFactoryRunsAgain() throws Exception {
        // the limit is hard: once another holder of memory of the query took all that is left of it, the next allocation of
        // an operator, in Java or in Rust, fails the query with the error of the limit. No memory leaks, and the next
        // execution of the factory finds the whole limit again
        final long limit = 64L << 20;
        final int blockSize = 64 << 10;
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x * 7 % 50_000)::INT k, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(300_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] queries = {
                    "SELECT id, rpad(id::VARCHAR, 64, 'p')::VARCHAR p FROM t WHERE id % 3 != 0",
                    "SELECT k, sum(id) s, count() c FROM t",
                    "SELECT id, k FROM t ORDER BY k, id",
                    "SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id",
                    "SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) n FROM t",
                    "SELECT a.id, b.id FROM t a ASOF JOIN t b ON (k)"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedQueryBudgetSortedRows(q);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final LongList blocks = new LongList();
                    final StringSink rows = new StringSink();
                    for (int execution = 0; execution < 2; execution++) {
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, rows));
                        TestUtils.assertEquals(sql, expected, sortedRows(rows));

                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final MemoryTracker tracker = context.getMemoryTracker();
                            try {
                                final CairoException full = Assert.assertThrows(CairoException.class, () -> {
                                    while (true) {
                                        blocks.add(Unsafe.malloc(blockSize, MemoryTag.NATIVE_DEFAULT, tracker));
                                    }
                                });
                                TestUtils.assertContains(full.getFlyweightMessage(), "query memory limit exceeded");
                                final CairoException e = Assert.assertThrows(sql, CairoException.class, () -> {
                                    while (cursor.hasNext()) {
                                        Os.pause();
                                    }
                                });
                                Assert.assertTrue(sql, e.isOutOfMemory());
                                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            } finally {
                                for (int i = 0, n = blocks.size(); i < n; i++) {
                                    Unsafe.free(blocks.getQuick(i), blockSize, MemoryTag.NATIVE_DEFAULT, tracker);
                                }
                                blocks.clear();
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        Assert.assertNull(sql, context.getMemoryTracker());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testQueryBudgetLatestRowsKeepTheBuffersTheirWinnersJustify() throws Exception {
        // a computed STRING payload of 64 characters, 132 bytes a copy, in buffers whose capacity reaches twice what a
        // batch writes: the winners of a batch read its buffer whole, which justifies the buffer, so the latest rows keep
        // it rather than move its rows to the copy, and only a buffer the drivers read a small share of each gives way
        // to copies; the 100,000 winners' payloads take 13.2 MB, a rule that weighs the buffers' slack against the rows
        // copied every superseded row too, 136 MB
        final long winnersPayload = 100_000L * (Integer.BYTES + 2 * 64);
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE t AS (SELECT x, (x % 100_000)::INT k, rpad(x::VARCHAR, 64, 'p')::VARCHAR payload,"
                        + " timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                final String sql = "SELECT * FROM (SELECT x, k, (payload || '')::STRING payload, ts FROM t) LATEST ON ts PARTITION BY k";
                TestUtils.assertEquals("frames=0 copies=1", latestRows(compiler, context, sql));
                final long copied = retainedCopyBytes(compiler, context, sql);
                Assert.assertTrue("copied " + copied, copied < winnersPayload);
                if (workers == 1) {
                    Assert.assertEquals(0, copied);
                }
                // the latest row of key k is the last x of its residue
                final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
                final StringSink expected = new StringSink();
                expected.put("x\tk\tpayload\tts\n");
                for (int k = 0; k < 100_000; k++) {
                    final long x = k == 0 ? 1_000_000L : 900_000L + k;
                    expected.put(x).put('\t').put(k).put('\t');
                    appendRpad(expected, Long.toString(x), 64, 'p');
                    expected.put('\t');
                    appendTimestamp(expected, baseTs + (x - 1L) * 100_000L);
                    expected.put('\n');
                }
                TestUtils.assertEquals(
                        expected,
                        printRows(compiler, context, "SELECT * FROM (" + sql + ") ORDER BY k", QueryEngine.BATCH)
                );
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testQueryBudgetPooledBuffersStayWithinTheShares() throws Exception {
        // the drivers put out 200 MB of text, each batch in buffers of the pool, whose consumer gives them back. Under a
        // limit the pool keeps no more of them than an eighth of it, though a gather may hold a quarter in flight; without
        // one it keeps them all for the next batches
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(200_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT id, rpad(id::VARCHAR, 1_000, 'p')::VARCHAR p FROM t WHERE id > 0";
            final String expected = formatSequentialIdAndRpad(200_000, 1_000, 'p');
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink rows = new StringSink();
                for (long limit : new long[]{0, 32L << 20, 8L << 20, 0}) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                    Assert.assertNotNull(evidence);
                    TestUtils.assertEquals(expected, rows);
                    Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.HELD_BUFFERS));
                    final long pooled = evidence.getMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES);
                    Assert.assertTrue("pooled " + pooled + " at " + limit, limit == 0 ? pooled > 0 : pooled <= limit / 8);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testQueryBudgetWarmParallelHashJoinAllocatesNothingPerBatch() throws Exception {
        // warm executions of a parallel hash join on a reused factory: its four drivers take the row mappings and the
        // column buffers that the earlier executions spent, where every execution made all of its mappings anew, 15 to
        // 40 KB of objects an execution over 200,000 rows. A pool makes a buffer only when the most that its execution
        // holds at once of a kind exceeds the spent buffers of the kind, which a timing of the drivers can still raise,
        // and keeps every buffer it made for the next execution. The consumer allocates per execution what opening the
        // plan takes, the same over ten times the rows, so nothing per batch: the least of the last executions, as the
        // JVM's own allocations do not recur
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::INT x, (x % 1_000)::INT k, timestamp_sequence(0, 100_000) ts FROM long_sequence(20_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT x::INT y, (x % 1_000)::INT k, rpad(x::VARCHAR, 20, '.') v, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                 RecordCursorFactory compiled = compiler.compile("SELECT l.x, r.y, r.v FROM l JOIN r ON (k)", context).getRecordCursorFactory()) {
                final BatchRecordCursorFactory factory = (BatchRecordCursorFactory) compiled.getBaseFactory();
                final long[] consumer = new long[2];
                // the buffers the pools made in the executions so far, which they hold spent when the next one opens
                long made = 0;
                for (int size = 0; size < 2; size++) {
                    if (size == 1) {
                        engine.execute("INSERT INTO l SELECT (x + 20_000)::INT, ((x + 20_000) % 1_000)::INT, ((x + 20_000) * 100_000)::TIMESTAMP"
                                + " FROM long_sequence(180_000)", context);
                    }
                    long consumerLeast = Long.MAX_VALUE;
                    final BatchMetrics metrics = BatchMetrics.create();
                    for (int execution = 0; execution < 25; execution++) {
                        metrics.attach();
                        final long allocated;
                        long rows = 0;
                        try {
                            final long before = scope.getBean().getThreadAllocatedBytes(Thread.currentThread().threadId());
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                            }
                            allocated = scope.getBean().getThreadAllocatedBytes(Thread.currentThread().threadId()) - before;
                        } finally {
                            metrics.detach();
                        }
                        Assert.assertEquals(size == 0 ? 20_000 : 200_000, rows);
                        final long fresh = metrics.get(PlanAnalysis.Metric.FRESH_COLUMNS) + metrics.get(PlanAnalysis.Metric.FRESH_MAPPINGS);
                        Assert.assertEquals(metrics.get(PlanAnalysis.Metric.HELD_PEAK_EXCESS), fresh);
                        Assert.assertEquals(made, metrics.get(PlanAnalysis.Metric.SPENT_BUFFERS));
                        made += fresh;
                        if (execution >= 20) {
                            consumerLeast = Math.min(consumerLeast, allocated);
                        }
                    }
                    consumer[size] = consumerLeast;
                }
                Assert.assertTrue(consumer[0] + " then " + consumer[1], consumer[1] < consumer[0] + 2_048);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            final String[] varchars = readVarcharColumn("all_types", "a_varchar");
            final int[] ints = readIntColumn("all_types", "a_int");
            final StringSink expected = new StringSink();
            expected.put("v\tb\n");
            for (int i = 0; i < ints.length; i++) {
                if (ints[i] != Numbers.INT_NULL && ints[i] > 0) {
                    if (varchars[i] != null) {
                        expected.put(varchars[i]);
                    }
                    expected.put("x\t").put(ints[i] + 1).put('\n');
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT a_varchar || 'x' AS v, a_int + 1 AS b FROM all_types WHERE a_int > 0";
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getStrA(0);
                    }
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                assertFactory(expected, factory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRandomTextListMemoryAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd random = new Rnd();
            final String sql = "select rnd_str(4000,31,31,0) s, rnd_varchar('甲',null,'乙') v, rnd_long() n from long_sequence(3)";
            final String filtered = "select count() from long_sequence(3) where length(rnd_str(4000,31,31,0)) = 31";
            sqlExecutionContext.setRandom(random);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql); RecordCursorFactory limited = select(filtered)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024);
                try (RecordCursor cursor = limited.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the random string list to exceed the query memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                final String[] vChoices = {"甲", "", "乙"};
                for (int seed : new int[]{4, 19}) {
                    final Rnd ref = new Rnd(seed, 7);
                    final String[] pool = new String[4000];
                    for (int i = 0; i < pool.length; i++) {
                        pool[i] = ref.nextChars(31).toString();
                    }
                    final StringSink expected = new StringSink();
                    expected.put("s\tv\tn\n");
                    for (int row = 0; row < 3; row++) {
                        expected.put(pool[ref.nextPositiveInt() % 4000]).put('\t');
                        expected.put(vChoices[ref.nextPositiveInt() % 3]).put('\t');
                        final long n = ref.nextLong();
                        if (n == Numbers.LONG_NULL) {
                            expected.put("null");
                        } else {
                            expected.put(n);
                        }
                        expected.put('\n');
                    }
                    final long after = ref.nextLong();
                    random.reset(seed, 7);
                    TestUtils.assertEquals(expected, print(batch));
                    Assert.assertEquals(after, random.nextLong());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testReadParquetCancellationAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            writeAllTypesParquet(9_000, 3_000);
            final String sql = "SELECT * FROM read_parquet('all.parquet')";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final StringSink expected = new StringSink();
            try {
                printSql("SELECT * FROM all_types", expected);
                Assert.assertEquals(9_001, expected.toString().lines().count());
            } catch (Throwable th) {
                sqlExecutionContext.setQueryEngine(previousEngine);
                throw th;
            }
            try (RecordCursorFactory factory = select(sql)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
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
                    // the rows of the first row group's batches
                    Assert.assertTrue(rowCount < 3_000);
                }
                breaker.reset();
                assertFactory(expected, factory);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord();
                    }
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                assertFactory(expected, factory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRetainDataRefusesAColumnThatMapsItsRows() throws Exception {
        // a pin keeps the value buffers and not a mapping, so a mapped column cannot hand one out
        assertMemoryLeak(() -> {
            execute("CREATE TABLE retain_mapped AS (SELECT x FROM long_sequence(16))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x * 2 v FROM retain_mapped");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 BatchView view = new BatchView(1);
                 DirectIntList rows = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                Assert.assertTrue(batch.ensureRows());
                final ColumnView column = view.getColumn(0);
                column.copyFrom(Objects.requireNonNull(batch.denseColumn(0)));
                try (QuietCloseable pin = column.retainData()) {
                    Assert.assertNotNull(pin);
                }
                rows.add(3);
                rows.add(1);
                column.mapIndexed(rows, 2, batch.remaining());
                Assert.assertNull(column.retainData());
                Assert.assertEquals(1, column.physicalRow(1));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessBlockJoinReadsRangesWithoutAllocating() throws Exception {
        // once warm, the driver of a block join over the frames of a table, the frames a filter selects and a copy reads
        // the ranges of the copied input and publishes their rows, the NULL-extended ones of a copy too, without
        // allocating: a plan of four drivers whose executions run one, on the calling thread, once the workers it was
        // prepared with left. The NULL runs of a join over frames, which a range of a frame cannot map, take output
        // buffers each execution
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(400))");
            execute("CREATE TABLE r AS (SELECT x::INT y, (x % 13)::INT m, rpad(x::VARCHAR, 20, '.') v, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // x % 17 of 13 to 16 joins the rows of m below 1 to 4, and the other rows of l are NULL-extended
            final String on = " c ON c.m < l.x % 17 - 12";
            final String[] queries = {
                    "SELECT l.x, c.y::LONG y, c.v FROM l JOIN r" + on,
                    "SELECT l.x, c.y::LONG y, c.v FROM l JOIN (SELECT * FROM r WHERE y % 5 <> 0)" + on,
                    "SELECT l.x, c.y::LONG y, c.v FROM l LEFT JOIN (SELECT y, m, v FROM r LIMIT 19_000)" + on
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext());
                 SqlCompiler compiler = engine.getSqlCompiler();
                 TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                context.setQueryEngine(QueryEngine.BATCH);
                final long threadId = Thread.currentThread().threadId();
                for (String sql : queries) {
                    try (PlanCapacityWorkers ignored = new PlanCapacityWorkers(4)) {
                        assertRowAccessBlockJoin(compiler, context, sql);
                    }
                    try (RecordCursorFactory factory = planCapacityPrepared(sql, context)) {
                        long leastAllocated = Long.MAX_VALUE;
                        long expected = -1;
                        for (int execution = 0; execution < 6; execution++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final Record record = cursor.getRecord();
                                Assert.assertTrue(cursor.hasNext());
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long checksum = 0;
                                long rows = 1;
                                while (cursor.hasNext()) {
                                    rows++;
                                    checksum += record.getLong(1) + rows;
                                }
                                leastAllocated = Math.min(leastAllocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                Assert.assertTrue(sql, expected < 0 || expected == checksum);
                                expected = checksum;
                            }
                        }
                        // an allocation per range or per batch would show in every execution; the compiler's work in some
                        // does not
                        Assert.assertEquals(sql, 0, leastAllocated);
                    }
                }
            }
        });
    }

    @Test
    public void testRowAccessWindowJoinReadsRangesWithoutAllocating() throws Exception {
        // once warm, a window join over the frames of a table and over a copy reads its slave by range without allocating
        // on the thread that runs it
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r AS (SELECT x::INT y, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE w AS (SELECT x id, timestamp_sequence(0, 50_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String window = " RANGE BETWEEN 1 hour PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String[] queries = {
                    "SELECT w.id, count() c, sum(r.y) s FROM w WINDOW JOIN r" + window,
                    "SELECT w.id, count() c, sum(r.y) s FROM w WINDOW JOIN (SELECT * FROM r WHERE ts IN '1970-01-01') r" + window
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql)) {
                        long leastAllocated = Long.MAX_VALUE;
                        for (int execution = 0; execution < 6; execution++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                Assert.assertTrue(cursor.hasNext());
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long count = record.getLong(1);
                                while (cursor.hasNext()) {
                                    count += record.getLong(1);
                                }
                                leastAllocated = Math.min(leastAllocated, scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                // the windows of the 400 rows of w, an hour of rows of r up to each, of which there are 20_000
                                Assert.assertTrue(sql, count > 400 * 3_000);
                            }
                        }
                        // an allocation per range would show in every execution; the compiler's work in some does not
                        Assert.assertEquals(sql, 0, leastAllocated);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByFillCancellationAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String prev = "SELECT ts, a_long, sum(a_int) s, last(a_varchar) l FROM all_types SAMPLE BY 1h";
            final String linear = "SELECT ts, a_long, sum(a_int) s, avg(a_double) d FROM all_types SAMPLE BY 1h";
            final SampleByFillModel model = computeSampleByFillModel();
            final int keys = model.keyCount;
            final String[] sqls = {prev + " FILL(PREV)", linear + " FILL(LINEAR)"};
            for (int q = 0; q < sqls.length; q++) {
                final String sql = sqls[q];
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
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
                        Assert.fail("expected cancellation while filling");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        Assert.assertEquals(BATCH_ROW_COUNT / keys * keys - 1, rowCount);
                    }
                    breaker.reset();
                    final String actual = print(factory);
                    if (q == 0) {
                        TestUtils.assertEquals(sortedBuckets(model.expectedPrev), sortedBuckets(actual));
                    } else {
                        assertSampleByLinearBuckets(model.expectedLinear, actual);
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // the fill keeps the aggregated rows, about 9,700 of 28 bytes and more, and the same query without it one
            // bucket's groups (explicit IO also holds a read window for the 4 scanned columns)
            final long prevLimit = isExplicitRead() ? 384 * 1024 : 256 * 1024;
            assertBatchMemoryLimitCharged(prev + " FILL(PREV)", prev, prevLimit, model.expectedPrev, true);
            assertBatchLinearMemoryLimitCharged(linear + " FILL(LINEAR) ALIGN TO FIRST OBSERVATION", linear + " ALIGN TO FIRST OBSERVATION", 256 * 1024, model.expectedLinear);
        });
    }

    @Test
    public void testSampleByKernelAllocatesNothingPerBucket() throws Exception {
        // the kernels of a SAMPLE BY and the reset of its groups per bucket allocate nothing on the Java heap per row or
        // per bucket: an execution over eight times the rows and the buckets allocates what one over the rows does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sk_small AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, rnd_long() v, rnd_double() d, "
                    + "(x * 100_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sk_large AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, rnd_long() v, rnd_double() d, "
                    + "(x * 100_000)::TIMESTAMP ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] shapes = {
                    "SELECT ts, count(), sum(v), avg(d), min(d), max(v) FROM %s SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count(), sum(v * 2), first(d), last(v) FROM %s WHERE id %% 3 <> 0 SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count_distinct(v), sum(v) FROM %s SAMPLE BY 3s ALIGN TO FIRST OBSERVATION"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "sk_small" : "sk_large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(1);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSerialScanLiveViewMemoryLimitReadsOnOneDriver() throws Exception {
        // the planner reads the applied base of a live view whose refresh has a memory limit of its own on one driver, on
        // the consumer's thread, where the batches an ordered gather keeps would count against the limit (doc 19), and on
        // the drivers the context offers without one; both reads deliver the same rows
        final TestWorkerPool pool = new TestWorkerPool("live-view-scan", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            engine.execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO base SELECT (x * 30_000_000L)::TIMESTAMP, x::DOUBLE FROM long_sequence(12_000)", context);
            context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try {
                for (long limit : new long[]{128L << 20, 0}) {
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, limit);
                    try (RecordCursorFactory factory = engine.select("SELECT ts, x, avg(x) OVER (ORDER BY ts ROWS 10 PRECEDING) ma "
                            + "FROM base WHERE x > 1", context);
                         LiveViewFrameScan scan = new LiveViewFrameScan()) {
                        final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                        final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                        scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0,
                                Long.MAX_VALUE), true, Long.MAX_VALUE, context);
                        for (int i = 2; i <= 12_000; i++) {
                            Assert.assertTrue(scan.hasNext());
                            Assert.assertEquals(i, scan.getRecord().getDouble(1), 0.0);
                        }
                        Assert.assertFalse(scan.hasNext());
                        Assert.assertEquals("limit " + limit, limit == 0, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 0);
                context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
            }
        });
    }

    @Test
    public void testSerialScanLiveViewSerialReadAllocatesNothingPerBatch() throws Exception {
        // a live view's read of its applied base on the consumer's thread, through its filter and projection, in batches
        // of a budget under a batch, allocates nothing natively for a batch of a native frame, nor for a batch or a decode
        // window of a Parquet frame after its first, once a read warmed up, and nothing on the heap that grows with the
        // batches: the thread is charged a few hundred bytes at points that differ from pass to pass, over native frames
        // too, which no batch of the read causes, so the cleanest pass stays under a quarter of an object for each batch
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pv (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pv SELECT timestamp_sequence(0, 500_000), x::DOUBLE FROM long_sequence(100_000)");
            execute("INSERT INTO pv SELECT timestamp_sequence('1970-01-02', 30_000_000), (100_000 + x)::DOUBLE FROM long_sequence(2_000)");
            execute("ALTER TABLE pv CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("SELECT ts, x * 2 p, avg(x) OVER (ORDER BY ts ROWS 10 PRECEDING) ma "
                        + "FROM pv WHERE x > 1", context);
                     LiveViewFrameScan scan = new LiveViewFrameScan();
                     var allocations = TestUtils.threadAllocationScope()) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p");
                    long cleanestHeapBytes = Long.MAX_VALUE;
                    int measured = 0;
                    for (int pass = 0; pass < 6; pass++) {
                        scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0,
                                Long.MAX_VALUE), true, 127, context);
                        final BatchRecord record = scan.getRecord();
                        long expected = 2;
                        long heapBytes = 0;
                        long nativeAllocations = 0;
                        measured = 0;
                        while (true) {
                            final long heapBefore = allocations.getBean().getCurrentThreadAllocatedBytes();
                            final long nativeBefore = Unsafe.getMallocCount();
                            final BatchView batch = scan.nextBatch();
                            // the batches of the Parquet frame after its first ones, and those of the native frame after its
                            // first, which opens it
                            if (expected > 1_000 && expected != 100_001) {
                                heapBytes += allocations.getBean().getCurrentThreadAllocatedBytes() - heapBefore;
                                nativeAllocations += Unsafe.getMallocCount() - nativeBefore;
                                measured++;
                            }
                            if (batch == null) {
                                break;
                            }
                            Assert.assertTrue(batch.getRowCount() <= 127);
                            record.of(batch);
                            for (int r = 0; r < batch.getRowCount(); r++) {
                                record.setRow(r);
                                Assert.assertEquals(2.0 * expected++, record.getDouble(projected), 0.0);
                            }
                        }
                        Assert.assertEquals(102_001, expected);
                        scan.close();
                        if (pass > 0) {
                            Assert.assertEquals("native allocations in pass " + pass, 0, nativeAllocations);
                            cleanestHeapBytes = Math.min(cleanestHeapBytes, heapBytes);
                        }
                    }
                    Assert.assertTrue(measured > 700);
                    Assert.assertTrue("heap bytes " + cleanestHeapBytes + " over " + measured + " batches", cleanestHeapBytes < 4L * measured);
                } finally {
                    context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
                }
            }
        });
    }

    @Test
    public void testSetOperationMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String[] expectedQueries = computeSetOperationMemoryLimitExpected();
            final String[] queries = {
                    "SELECT a_varchar, a_long FROM all_types UNION SELECT a_varchar, a_long FROM all_types",
                    "SELECT a_string, a_long FROM all_types EXCEPT SELECT a_string, a_long FROM all_types WHERE a_boolean",
                    "SELECT a_string, a_int FROM all_types INTERSECT ALL SELECT a_string, a_long FROM all_types WHERE a_boolean",
                    "SELECT a_varchar, ts FROM all_types UNION ALL SELECT a_varchar, ts FROM all_types ORDER BY ts",
                    // the branches share the dictionary of the symbols, which their texts fill
                    "SELECT a_varchar::SYMBOL a_symbol, a_long FROM all_types UNION ALL SELECT a_symbol, a_long FROM all_types"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // a UNION ALL that nothing sorts keeps none of its rows, so it runs in memory that the other operations exceed
                final long[] limits = sql.contains("a_symbol") ? new long[]{1_024} : new long[]{1_024, 64 * 1_024};
                try (RecordCursorFactory factory = select(sql)) {
                    for (long limit : limits) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
                            Assert.fail("expected the memory limit: " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L * 1024 * 1024);
                    if (q < 3) {
                        TestUtils.assertEquals(sql, sortedRows(expectedQueries[q]), sortedRows(print(factory)));
                    } else {
                        assertFactory(expectedQueries[q], factory);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSortMemoryComputedPayloadIsComputedForTheRowsItEmits() throws Exception {
        // the batch sort keeps the scan row ids and computes the 1 KiB values of the rows it emits, in batches that
        // take a share of the limit, where computing them before the sort kept 12 MB of them
        final String[] shapes = {
                "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r",
                "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r LIMIT 1, -1",
                "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r LIMIT 10",
                "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r DESC LIMIT -5"
        };
        // a payload over a stored 1 KiB column, under a filter
        final String stored = "SELECT id, k, s || 'q' p FROM t WHERE k > 2 ORDER BY r LIMIT 20";
        for (boolean isParquet : new boolean[]{false, true}) {
            for (int workers : new int[]{1, 4}) {
                assertBatchSortMemoryFloors(MEMORY_FLOOR_TABLE, 11, isParquet, workers, MEMORY_FLOOR_MIN_LIMIT, shapes);
                // over Parquet a read of a row decodes the page of its value
                assertBatchSortMemoryFloors(MEMORY_FLOOR_TABLE, 11, isParquet, workers, MEMORY_FLOOR_MIN_LIMIT + (isParquet ? MEMORY_FLOOR_PAYLOAD_PAGE_BYTES : 0), stored);
            }
        }
        // a table of one frame emits the sorted rows of the frame together, in batches the limit sizes from the
        // payload's 1 KiB values
        assertBatchSortMemoryFloors("CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 11)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts "
                + "FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY NONE", 11, false, 1, MEMORY_FLOOR_MIN_LIMIT, shapes[0], shapes[1]);
        // 100_000 rows with a narrow payload run at the size of their 16-byte entries
        assertBatchSortMemoryFloors(sortMemoryTable(100_000), 100, false, 1, rowIdSortLimit(100_000, 2),
                "SELECT id, concat('v', id) p FROM t ORDER BY r",
                "SELECT id, concat('v', id) p FROM t ORDER BY r LIMIT 1, -1"
        );
        assertMemoryLeak(() -> {
            execute(MEMORY_FLOOR_TABLE);
            final long[] rCol = readLongColumn("t", "r");
            final long[] nrCol = new long[rCol.length];
            for (int i = 0; i < rCol.length; i++) {
                nrCol[i] = rCol[i] == Numbers.LONG_NULL ? Numbers.LONG_NULL : -rCol[i];
            }
            final int[] nrOrder = sortedIndicesByLong(nrCol, false);
            final StringSink nrExpected = new StringSink();
            nrExpected.put("id\tnr\tp\n");
            for (int i = 0; i < 5; i++) {
                final int idx = nrOrder[i];
                final long id = idx + 1L;
                nrExpected.put(id).put('\t');
                if (nrCol[idx] == Numbers.LONG_NULL) {
                    nrExpected.put("null");
                } else {
                    nrExpected.put(nrCol[idx]);
                }
                nrExpected.put('\t');
                appendRpad(nrExpected, Long.toString(id), 64, 'p');
                nrExpected.put('\n');
            }
            // a projection that computes a sort key computes its values before the sort, and one over the groups of an
            // aggregate, which the sort finds by their places, after it
            final String overGroups = "SELECT k, max(id)::VARCHAR m FROM t GROUP BY k ORDER BY k DESC LIMIT 3";
            final String[][] payloadQueries = {
                    {"SELECT id, -r nr, rpad(id::VARCHAR, 64, 'p')::VARCHAR p FROM t ORDER BY nr LIMIT 5", nrExpected.toString()},
                    {overGroups, "k\tm\n10\t12000\n9\t11999\n8\t11998\n"}
            };
            for (String[] pair : payloadQueries) {
                final String sql = pair[0];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink plan = new StringSink();
                    printSql("EXPLAIN " + sql, plan);
                    Assert.assertEquals(sql, sql.equals(overGroups), Chars.contains(plan, "computes the rows the sort below it emits"));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertBatch(sql, pair[1], null);
            }
            // a LIMIT bound of a type the LIMIT rejects fails the opening of a sort with a payload
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            final String badLimitSql = "SELECT id, rpad(id::VARCHAR, 64, 'p')::VARCHAR p FROM t ORDER BY r LIMIT $1";
            assertBatchFails(badLimitSql, "[" + badLimitSql.indexOf("$1") + "] invalid type: STRING");
            bindVariableService.clear();
            assertExplain("SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r LIMIT 10", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |  1 | └─Projection     |       |       1 |
                    |  2 |   └─Top K        |       |       1 |
                    |  3 |     └─Table Scan | t     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [id, p]
                      1 - columns: [id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR AS p, r]
                      2 - keys: [r]
                          limit: 10
                    
                    Note
                      - operation 1 computes the rows the sort below it emits
                    """);
        });
    }

    @Test
    public void testSortMemoryEmitsFullBatchesOfInterleavedFrames() throws Exception {
        assertMemoryLeak(() -> {
            // 28 hourly partitions, whose rows a sort by a random key interleaves: the sort gathers the rows of several
            // frames into one batch rather than emitting the rows of one frame at a time, a row or two
            execute(sortMemoryTable(100_000));
            execute("CREATE TABLE one AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY NONE");
            final long[] rCol = readLongColumn("t", "r");
            for (String sql : new String[]{
                    "SELECT id, r FROM t ORDER BY r",
                    "SELECT id, r FROM t ORDER BY r LIMIT 1, -1",
                    "SELECT id, concat('v', id) p FROM t ORDER BY r",
                    // the rows of one frame map its pages
                    "SELECT id, r FROM one ORDER BY r"
            }) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    final IntList batchRows = new IntList();
                    while (result.poll() == ResultBatch.Status.READY) {
                        batchRows.add(result.remaining());
                        result.skip(result.remaining());
                    }
                    Assert.assertEquals(sql, ResultBatch.Status.END, result.poll());
                    final int rows = sql.contains("LIMIT") ? 99_998 : 100_000;
                    Assert.assertEquals(sql, (rows + BATCH_ROW_COUNT - 1) / BATCH_ROW_COUNT, batchRows.size());
                    for (int i = 0, n = batchRows.size() - 1; i < n; i++) {
                        Assert.assertEquals(sql, BATCH_ROW_COUNT, batchRows.getQuick(i));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertBatch(sql, expectedSortMemoryShape(sql.replace("FROM one", "FROM t"), rCol, 100), null);
            }
        });
    }

    @Test
    public void testSortMemoryGathersColumnsAddedAfterData() throws Exception {
        // the sort reads each emitted row's values at its frame's pages; a frame that lies before a column was added
        // has no pages of it, and its rows read NULL, also in a partition that the column was added in the middle of;
        // over Parquet partitions, whose columns then change type, the frames decode whole for an emission of several
        // batches and convert the values of the rows the sort reads
        final CustomisableRunnable tops = (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_long() r, timestamp_sequence('2024-01-01', 6_000_000) ts "
                    + "FROM long_sequence(2_950)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE t ADD COLUMN b BYTE, c CHAR, i INT, n LONG, u UUID, l LONG256, s SYMBOL, v VARCHAR, st STRING, a DOUBLE[]", context);
            engine.execute("INSERT INTO t SELECT 2_950 + x, rnd_long(), '2024-01-01T04:54:54'::TIMESTAMP + x * 6_000_000, x::BYTE, 'q', x::INT, "
                    + "x * 7, rnd_uuid4(), rnd_long256(), 's' || (x % 3), 'v' || x, 'st' || x, ARRAY[x * 1.5] FROM long_sequence(3_000)", context);
            final String[][] addedRows = readAddedColumnRows(compiler, context);
            final long[] rCol = new long[addedRows.length];
            for (int row = 0; row < addedRows.length; row++) {
                rCol[row] = "null".equals(addedRows[row][1]) ? Numbers.LONG_NULL : Long.parseLong(addedRows[row][1]);
            }
            final int[] asc = sortedIndicesByLong(rCol, false);
            final int[] desc = sortedIndicesByLong(rCol, true);
            final String[] shapes = {
                    "SELECT id, b, c, i, n, u, l, s, v, st, a FROM t ORDER BY r",
                    "SELECT id, n, v, s FROM t ORDER BY r LIMIT 1, -1",
                    "SELECT id, i, st FROM t ORDER BY r DESC LIMIT 25"
            };
            final String[] expectedNative = expectedAddedColumnsShapes(addedRows, asc, desc, false);
            for (int q = 0; q < shapes.length; q++) {
                assertBatchExecutions(compiler, context, shapes[q], expectedNative[q], true, 2);
            }
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE t ALTER COLUMN i TYPE LONG", context);
            engine.execute("ALTER TABLE t ALTER COLUMN n TYPE VARCHAR", context);
            final String[] expectedParquet = expectedAddedColumnsShapes(addedRows, asc, desc, true);
            for (int q = 0; q < shapes.length; q++) {
                assertBatchExecutions(compiler, context, shapes[q], expectedParquet[q], true, 2);
            }
            engine.execute("DROP TABLE t", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                tops.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, tops);
    }

    @Test
    public void testSortMemoryKeepsTheParquetFramesItReturnsTo() throws Exception {
        // a sort over Parquet partitions fetches the rows it emits by their scan row ids; the rows of every batch of a
        // sort by a random key lie on every frame, so a sort that emits more than one batch keeps the frames it decoded,
        // within half the memory the limit leaves: without a limit it decodes each frame once, where decoding the rows
        // of each batch decoded every frame again for each of the 49 batches
        assertMemoryLeak(() -> {
            execute(sortMemoryTable(100_000));
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final long parquetFrames;
            final QueryEngine prevPartEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() FROM table_partitions('t') WHERE isParquet");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                parquetFrames = cursor.getRecord().getLong(0);
            } finally {
                sqlExecutionContext.setQueryEngine(prevPartEngine);
            }
            // the conversion leaves the active partition native
            Assert.assertEquals(27, parquetFrames);
            execute("CREATE TABLE n AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY HOUR");
            final long[] rCol = readLongColumn("n", "r");
            final StringSink seqModExpected = new StringSink();
            seqModExpected.put("x\tm\n");
            for (int m = 0; m < 7; m++) {
                for (int x = 1; x <= 5_000; x++) {
                    if (x % 7 == m) {
                        seqModExpected.put(x).put('\t').put(m).put('\n');
                    }
                }
            }
            final String[][] nativeQueries = {
                    {"SELECT id, r FROM n ORDER BY r", expectedSortMemoryShape("SELECT id, r FROM t ORDER BY r", rCol, 100)},
                    {"SELECT x, x % 7 m FROM long_sequence(5_000) ORDER BY m", seqModExpected.toString()}
            };
            // a sort over native frames reads their pages, which decode nothing, and a sort over rows of no scan copies them
            for (String[] pair : nativeQueries) {
                final String sql = pair[0];
                final String expected = pair[1];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 0, Objects.requireNonNull(memoryFloorRows(factory, sqlExecutionContext, 0, actual)).getMetric(PlanAnalysis.Metric.FETCH_DECODES));
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertBatch(sql, expected, null);
            }
            for (String sql : new String[]{
                    "SELECT id, r FROM t ORDER BY r",
                    "SELECT id, r FROM t ORDER BY r LIMIT 1, -1",
                    "SELECT id, concat('v', id) p FROM t ORDER BY r",
                    // a sort that emits one batch decodes the rows of that batch alone, once for each frame it reads
                    "SELECT id, r FROM t ORDER BY r LIMIT 10"
            }) {
                final boolean isOneBatch = sql.endsWith("LIMIT 10");
                final String expected = expectedSortMemoryShape(sql, rCol, 100);
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    final PlanAnalysis unlimited = Objects.requireNonNull(memoryFloorRows(factory, sqlExecutionContext, 0, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    if (isExplicitRead()) {
                        // the sort copies the rows of explicit reads, whose columns are too narrow to read back
                        Assert.assertEquals(sql, 0, unlimited.getMetric(PlanAnalysis.Metric.FETCH_DECODES));
                    } else if (isOneBatch) {
                        Assert.assertTrue(sql, unlimited.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0 && unlimited.getMetric(PlanAnalysis.Metric.FETCH_DECODES) <= 10);
                    } else {
                        Assert.assertEquals(sql, parquetFrames, unlimited.getMetric(PlanAnalysis.Metric.FETCH_DECODES));
                        // 3 MiB leave the entries room for a few decoded frames, so the frames beyond them decode again
                        final PlanAnalysis limited = Objects.requireNonNull(memoryFloorRows(factory, sqlExecutionContext, 3 << 20, actual));
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertTrue(sql, limited.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > parquetFrames);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testSortMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, rnd_varchar(10, 30, 0) v FROM long_sequence(200_000))");
            final String[] vCol = readVarcharColumn("t", "v");
            final int[] order = sortedIndicesByUtf8(vCol);
            final StringSink expectedTopK = new StringSink();
            expectedTopK.put("x\tv\n");
            for (int i = 0; i < 10; i++) {
                final int idx = order[i];
                expectedTopK.put(idx + 1L).put('\t').put(vCol[idx]).put('\n');
            }
            final StringSink expectedFull = new StringSink();
            expectedFull.put("x\tv\n");
            for (int idx : order) {
                expectedFull.put(idx + 1L).put('\t').put(vCol[idx]).put('\n');
            }
            final String fullSort = "SELECT * FROM t ORDER BY v";
            final String topK = "SELECT * FROM t ORDER BY v LIMIT 10";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory fullSortFactory = select(fullSort);
                    RecordCursorFactory topKFactory = select(topK)
            ) {
                // the sort retains every row; the top-K retains a bounded number of candidates
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "t", 2L * 1024 * 1024, 1));
                try (RecordCursor cursor = fullSortFactory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getVarcharA(1);
                    }
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                assertFactory(expectedTopK, topKFactory);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L * 1024 * 1024);
                assertFactory(expectedFull, fullSortFactory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSortMemoryNarrowSortKeepsScanRowIds() throws Exception {
        // a sort over native columns keeps the scan row id of each row in its entry, of 16 bytes or 24 with a key before r,
        // and maps the columns of the rows it emits onto the scan's pages, where copying the columns took 5.8 MiB
        final String[] shapes = {
                "SELECT id, r FROM t ORDER BY r",
                "SELECT id, r FROM t ORDER BY r DESC",
                "SELECT id, r, k FROM t ORDER BY k, r"
        };
        assertBatchSortMemoryFloors(sortMemoryTable(100_000), 100, false, 1, rowIdSortLimit(100_000, 2), shapes[0], shapes[1]);
        assertBatchSortMemoryFloors(sortMemoryTable(100_000), 100, false, 1, rowIdSortLimit(100_000, 3), shapes[2]);
        // each of 4 drivers keeps the addresses of its pages besides, so 40_000 rows, whose entries take less than
        // 1 MiB, run at 1 MiB
        assertBatchSortMemoryFloors(sortMemoryTable(40_000), 100, false, 4, MEMORY_FLOOR_MIN_LIMIT, shapes);
        // over Parquet each also holds what it decoded, less than 128 KiB of a partition of 3_600 rows of these columns
        assertBatchSortMemoryFloors(sortMemoryTable(40_000), 100, true, 4, MEMORY_FLOOR_MIN_LIMIT + 4 * (128 << 10), shapes);
    }

    @Test
    public void testSortMemoryOverParquetRunsAtEveryLimitAboveLegacysFloor() throws Exception {
        // 4 drivers read the rows of a sort back from Parquet partitions, and each keeps the frames it decoded for as long
        // as the limit has room for them. The more a limit has, the more they keep, and never what the others need: a
        // sort that runs at its floor also runs at each limit up to twice that, whichever driver comes first
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(sortMemoryTable(40_000), context);
            final long[] rCol = readLongColumn(compiler, context, "t", "r");
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String sql : new String[]{"SELECT id, r FROM t ORDER BY r", "SELECT id, r, k FROM t ORDER BY k, r"}) {
                final String expected = expectedSortMemoryShape(sql, rCol, 100);
                final long batchFloor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                final long maxExpectedFloor = batchParquetReadLimit(context, "t", MEMORY_FLOOR_MIN_LIMIT + 4 * (128 << 10), 2);
                Assert.assertTrue(sql + ": floor=" + batchFloor + ", max=" + maxExpectedFloor, batchFloor <= maxExpectedFloor);
                // Use the deterministic 4-driver Parquet ceiling (1 MiB + 4 * 128 KiB, tighter than legacy's floor)
                // rather than a single-trial parallel binary-search minimum whose 4-driver scheduling jitter can exceed it.
                final long floor = maxExpectedFloor;
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (long limit = floor; limit <= 2 * floor; limit += floor / 8) {
                        for (int i = 0; i < 4; i++) {
                            Assert.assertNotNull(sql + " under " + limit, memoryFloorRows(factory, context, limit, actual));
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            engine.execute("DROP TABLE t", context);
        });
    }

    @Test
    public void testSortMemoryPayloadErrorsWhereItsCellIsRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x v, -x r FROM long_sequence(10))");
            final String failing = "SELECT v, CASE WHEN v = 4 THEN 'x' ELSE '1' END::INT b FROM w ORDER BY r";
            // the full sort emits the rows before v = 4, whose cell fails when read
            withQueryEngine(QueryEngine.BATCH, () -> assertRowsBeforeError(failing, "10\t1\n9\t1\n8\t1\n7\t1\n6\t1\n5\t1\n",
                    "inconvertible value: x [CHAR -> INT]"));
            // a Top K that emits other rows computes no value of that row
            assertBatch(failing + " LIMIT 3", "v\tb\n10\t1\n9\t1\n8\t1\n", null);
            assertBatch(failing + " LIMIT -3", "v\tb\n3\t1\n2\t1\n1\t1\n", null);
        });
    }

    @Test
    public void testSortMemoryPayloadLimitFailureReleasesEverything() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, rnd_long() r FROM long_sequence(100))");
            final long[] rCol = readLongColumn("t", "r");
            final int[] order = sortedIndicesByLong(rCol, false);
            // the sort's entries fit the limit and a payload value of 600 KB does not: the emission fails with the
            // limit's error, releases what it holds, and the factory then runs without a limit
            final String sql = "SELECT id, rpad(id::VARCHAR, 600_000, 'p')::VARCHAR p FROM t ORDER BY r LIMIT 3";
            final StringSink expected = new StringSink();
            expected.put("id\tp\n");
            for (int i = 0; i < 3; i++) {
                final long id = order[i] + 1L;
                expected.put(id).put('\t');
                appendRpad(expected, Long.toString(id), 600_000, 'p');
                expected.put('\n');
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final StringSink actual = new StringSink();
                for (int i = 0; i < 2; i++) {
                    Assert.assertNull(memoryFloorRows(factory, sqlExecutionContext, 512 << 10, actual));
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    Assert.assertNotNull(memoryFloorRows(factory, sqlExecutionContext, 0, actual));
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSortMemoryPayloadOfEveryTypeMatchesLegacy() throws Exception {
        // the payload computes columns of every type for the rows the sort emits, and passes the others on, on one
        // driver and on 4, over native and Parquet partitions
        final String payload = "SELECT a_long, a_int, a_symbol::STRING::SYMBOL s, a_varchar || 'x' v, a_string || 'y' st, a_array, dim_length(a_array, 1) dl, "
                + "a_decimal64 + 1 d, a_decimal256, a_uuid::STRING u, a_long256, a_geoint, a_ipv4, a_char, NOT a_boolean b, a_binary, "
                + "a_float * 2 f, a_date + 1 dt, a_long128, a_byte + 1 by FROM all_types";
        final String[] orders = {
                " ORDER BY a_long, a_int",
                " ORDER BY a_long DESC LIMIT 1, -1",
                " ORDER BY a_long LIMIT 25",
                " ORDER BY a_int DESC LIMIT -25",
                " WHERE a_int > 0 ORDER BY a_long LIMIT 3, 40"
        };
        final CustomisableRunnable types = (engine, compiler, context) -> {
            engine.execute(allTypesTable(5_000, "HOUR"), context);
            final String[] expectedOrders = computeAllTypesPayloadSortExpected(compiler, context);
            for (int format = 0; format < 2; format++) {
                for (int q = 0; q < orders.length; q++) {
                    final String sql = payload + orders[q];
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "computes the rows the sort below it emits");
                    assertBatchExecutions(compiler, context, sql, expectedOrders[q], true, 2);
                }
                // the cursor serves the dictionary of the payload's computed SYMBOL column and of a column it passes on
                final String symbols = "SELECT a_symbol, a_symbol::STRING::SYMBOL s, a_varchar || 'x' v FROM all_types ORDER BY a_long LIMIT 30";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(symbols, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        for (int column = 0; column < 2; column++) {
                            final int key = record.getInt(column);
                            TestUtils.assertEquals(record.getSymA(column), cursor.getSymbolTable(column).valueOf(key));
                            TestUtils.assertEquals(record.getSymA(column), cursor.newSymbolTable(column).valueOf(key));
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            }
            engine.execute("DROP TABLE all_types", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                types.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, types);
    }

    @Test
    public void testSortMemoryPayloadOverEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e (id LONG, r LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE one AS (SELECT 1L id, 7L r, 0::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE nulls AS (SELECT x id, NULL::LONG r, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] tables = {"e", "one", "nulls"};
            final int[] counts = {0, 1, 5};
            final String[] limits = {"", " LIMIT 0", " LIMIT 1, -1", " LIMIT 2", " LIMIT -2"};
            for (int t = 0; t < tables.length; t++) {
                final int n = counts[t];
                for (int l = 0; l < limits.length; l++) {
                    final int lo;
                    final int hi;
                    switch (l) {
                        case 0 -> {
                            lo = 0;
                            hi = n;
                        }
                        case 1 -> {
                            lo = 0;
                            hi = 0;
                        }
                        case 2 -> {
                            lo = Math.min(1, n);
                            hi = Math.max(lo, n - 1);
                        }
                        case 3 -> {
                            lo = 0;
                            hi = Math.min(2, n);
                        }
                        default -> {
                            lo = Math.max(0, n - 2);
                            hi = n;
                        }
                    }
                    final StringSink expected = new StringSink();
                    expected.put("id\tp\n");
                    for (int i = lo; i < hi; i++) {
                        final long id = i + 1L;
                        expected.put(id).put('\t');
                        appendRpad(expected, Long.toString(id), 64, 'p');
                        expected.put('\n');
                    }
                    assertBatch("SELECT id, rpad(id::VARCHAR, 64, 'p')::VARCHAR p FROM " + tables[t] + " ORDER BY r" + limits[l], expected.toString(), null);
                }
            }
            // a sort over a function scan keeps the payload's input rows in its own storage
            final StringSink top7 = new StringSink();
            top7.put("x\tp\n");
            for (int x = 5_000; x > 4_993; x--) {
                top7.put(x).put('\t');
                appendRpad(top7, Integer.toString(x), 64, 'p');
                top7.put('\n');
            }
            assertBatch("SELECT x, rpad(x::VARCHAR, 64, 'p')::VARCHAR p FROM long_sequence(5_000) ORDER BY x DESC LIMIT 7", top7.toString(), null);
            final StringSink all5000 = new StringSink();
            all5000.put("x\tp\n");
            for (int x = 5_000; x >= 1; x--) {
                all5000.put(x).put('\t');
                appendRpad(all5000, Integer.toString(x), 64, 'p');
                all5000.put('\n');
            }
            assertBatch("SELECT x, rpad(x::VARCHAR, 64, 'p')::VARCHAR p FROM long_sequence(5_000) ORDER BY x DESC", all5000.toString(), null);
        });
    }

    @Test
    public void testSortMemoryPayloadResumesAfterPendingRead() throws Exception {
        assertMemoryLeak(() -> {
            execute(sortMemoryTable(6_000));
            final long[] rCol = readLongColumn("t", "r");
            final int[] asc = sortedIndicesByLong(rCol, false);
            final int[] desc = sortedIndicesByLong(rCol, true);
            final StringSink expected0 = new StringSink();
            expected0.put("id\tp\n");
            for (int idx : asc) {
                final long id = idx + 1L;
                expected0.put(id).put('\t');
                appendRpad(expected0, Long.toString(id), 64, 'p');
                expected0.put('\n');
            }
            final StringSink expected1 = new StringSink();
            expected1.put("id\tp\n");
            for (int i = 1; i < asc.length - 1; i++) {
                final long id = asc[i] + 1L;
                expected1.put(id).put('\t').put(id * 2L).put('\n');
            }
            final StringSink expected2 = new StringSink();
            expected2.put("id\tp\n");
            for (int i = 0; i < 100; i++) {
                final long id = desc[i] + 1L;
                expected2.put(id).put('\t').put(id % 100).put('\n');
            }
            // the read of the payload's value pauses the batch the sort emits, which it computes again with the same rows;
            // a Top K reads the values of the rows it emits only, so a row it pauses at is one of those
            final Object[][] queries = {
                    {"SELECT id, CASE WHEN test_latched_counter() THEN rpad(id::VARCHAR, 64, 'p') END p FROM t ORDER BY r", expected0.toString(), new int[]{2, 997, 2_049}},
                    {"SELECT id, CASE WHEN test_latched_counter() THEN id * 2 END p FROM t ORDER BY r LIMIT 1, -1", expected1.toString(), new int[]{2, 997, 2_049}},
                    {"SELECT id, CASE WHEN test_latched_counter() THEN k END p FROM t ORDER BY r DESC LIMIT 100", expected2.toString(), new int[]{2, 3}}
            };
            for (Object[] query : queries) {
                for (int period : (int[]) query[2]) {
                    assertBatchPending((String) query[0], (String) query[1], period);
                }
            }
        });
    }

    @Test
    public void testSortMemoryRandomPayloadComputesBeforeTheSortAsLegacy() throws Exception {
        // a random function cannot be read back by row id, so the batch sort computes its projection in input order
        // before sorting (no deferred projection)
        assertMemoryLeak(() -> {
            execute(sortMemoryTable(10_000));
            final long[] rCol = readLongColumn("t", "r");
            final int[] asc = sortedIndicesByLong(rCol, false);
            final int[] desc = sortedIndicesByLong(rCol, true);
            final Rnd ref = new Rnd(42, 7);
            final int[] fullRnd = new int[rCol.length];
            for (int i = 0; i < rCol.length; i++) {
                fullRnd[i] = ref.nextInt();
            }
            final StringSink expectedFull = new StringSink();
            expectedFull.put("id\tx\n");
            for (int idx : asc) {
                expectedFull.put(idx + 1L).put('\t');
                if (fullRnd[idx] == Numbers.INT_NULL) {
                    expectedFull.put("null");
                } else {
                    expectedFull.put(fullRnd[idx]);
                }
                expectedFull.put('\n');
            }
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            final StringSink fullBatch = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                rnd.reset(42, 7);
                printSql("SELECT id, rnd_int() x FROM t ORDER BY r", fullBatch);
                TestUtils.assertEquals(expectedFull, fullBatch);

                // Query 0: ORDER BY r LIMIT 10 -> matches first 10 rows of full sort
                final StringSink expectedQ0Rows = new StringSink();
                final StringSink expectedQ0Ids = new StringSink();
                expectedQ0Rows.put("id\tx\n");
                expectedQ0Ids.put("id\n");
                for (int i = 0; i < 10; i++) {
                    final int idx = asc[i];
                    expectedQ0Rows.put(idx + 1L).put('\t');
                    if (fullRnd[idx] == Numbers.INT_NULL) {
                        expectedQ0Rows.put("null");
                    } else {
                        expectedQ0Rows.put(fullRnd[idx]);
                    }
                    expectedQ0Rows.put('\n');
                    expectedQ0Ids.put(idx + 1L).put('\n');
                }
                // Query 1: WHERE k > 50 ORDER BY r LIMIT 1, -1
                ref.reset(42, 7);
                final IntList filteredIdx = new IntList();
                final IntList filteredRnd = new IntList();
                for (int i = 0; i < rCol.length; i++) {
                    if (((i + 1) % 100) > 50) {
                        filteredIdx.add(i);
                        filteredRnd.add(ref.nextInt());
                    }
                }
                final long[] filteredR = new long[filteredIdx.size()];
                for (int i = 0; i < filteredR.length; i++) {
                    filteredR[i] = rCol[filteredIdx.getQuick(i)];
                }
                final int[] filteredOrder = sortedIndicesByLong(filteredR, false);
                final StringSink expectedQ1Rows = new StringSink();
                final StringSink expectedQ1Ids = new StringSink();
                expectedQ1Rows.put("id\tx\n");
                expectedQ1Ids.put("id\n");
                for (int pos = 1; pos < filteredOrder.length - 1; pos++) {
                    final int fPos = filteredOrder[pos];
                    final int id = filteredIdx.getQuick(fPos) + 1;
                    final int xVal = filteredRnd.getQuick(fPos);
                    expectedQ1Rows.put(id).put('\t');
                    if (xVal == Numbers.INT_NULL) {
                        expectedQ1Rows.put("null");
                    } else {
                        expectedQ1Rows.put(xVal);
                    }
                    expectedQ1Rows.put('\n');
                    expectedQ1Ids.put(id).put('\n');
                }
                // Query 2: ORDER BY r DESC LIMIT -10
                final StringSink expectedQ2Ids = new StringSink();
                expectedQ2Ids.put("id\n");
                for (int i = desc.length - 10; i < desc.length; i++) {
                    expectedQ2Ids.put(desc[i] + 1L).put('\n');
                }

                final String[] limited = {
                        "SELECT id, rnd_int() x FROM t ORDER BY r LIMIT 10",
                        "SELECT id, rnd_int() x FROM t WHERE k > 50 ORDER BY r LIMIT 1, -1",
                        "SELECT id, rnd_int() x, rnd_str(4, 8, 0) s FROM t ORDER BY r DESC LIMIT -10"
                };
                final String[] expectedIds = {expectedQ0Ids.toString(), expectedQ1Ids.toString(), expectedQ2Ids.toString()};
                final String[] expectedRows = {expectedQ0Rows.toString(), expectedQ1Rows.toString(), null};
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (int q = 0; q < limited.length; q++) {
                        final String sql = limited[q];
                        Assert.assertFalse(sql, explainBatch(compiler, sqlExecutionContext, sql).contains("deferred"));
                        final StringSink batchIds = new StringSink();
                        final StringSink batchRows = new StringSink();
                        rnd.reset(42, 7);
                        printSql(sql, batchRows);
                        rnd.reset(42, 7);
                        printSql("SELECT id FROM (" + sql + ")", batchIds);
                        TestUtils.assertEquals(sql, expectedIds[q], batchIds);
                        if (expectedRows[q] != null) {
                            TestUtils.assertEquals(sql, expectedRows[q], batchRows);
                        } else {
                            final StringSink batchRows2 = new StringSink();
                            rnd.reset(42, 7);
                            printSql(sql, batchRows2);
                            TestUtils.assertEquals(sql, batchRows, batchRows2);
                            final String[] lines = batchRows.toString().split("\n");
                            Assert.assertEquals(11, lines.length);
                            TestUtils.assertEquals("id\tx\ts", lines[0]);
                            for (int i = 0; i < 10; i++) {
                                final String[] parts = lines[i + 1].split("\t", -1);
                                Assert.assertEquals(3, parts.length);
                                Assert.assertEquals(desc[desc.length - 10 + i] + 1L, Long.parseLong(parts[0]));
                                Assert.assertTrue(parts[2].length() >= 4 && parts[2].length() <= 8);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testSortMemoryTopKKeepsScanRowIds() throws Exception {
        // a Top K over a scan keeps the scan row ids of its candidates in their entries, and an input that tells its
        // rows reserves the entries it can hold before a compaction: where it copied its rows, keeping every row but
        // two took 7.9 MB
        final String[] shapes = {
                "SELECT id, r FROM t ORDER BY r LIMIT 1, -1",
                "SELECT id, r FROM t ORDER BY r LIMIT 50_000",
                "SELECT id, r FROM t ORDER BY r LIMIT 1_000, 60_000",
                "SELECT id, r FROM t ORDER BY r LIMIT -60_000, -1_000",
                "SELECT id, r FROM t ORDER BY r LIMIT 10",
                "SELECT id, r FROM t ORDER BY r LIMIT -10",
                // rows of equal keys rank by their scan row ids
                "SELECT id, k FROM t ORDER BY k LIMIT 3_000"
        };
        assertBatchSortMemoryFloors(sortMemoryTable(100_000), 100, false, 1, rowIdSortLimit(100_000, 2), shapes);
        // 4 drivers hold their candidates while the order that they merge them into fills
        assertBatchSortMemoryFloors(sortMemoryTable(40_000), 100, false, 4, 2 * rowIdSortLimit(40_000, 2), shapes);
        // bounds that are bind variables keep the candidates of the drivers, which read the bounds of each opening, and
        // constant bounds the open rejects fail cleanly
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(sortMemoryTable(40_000), context);
            final long[] rCol = readLongColumn(compiler, context, "t", "r");
            final int[] asc = sortedIndicesByLong(rCol, false);
            final String sql = "SELECT id, r FROM t ORDER BY r LIMIT $1";
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Top K");
            for (long limit : new long[]{10, -10, 60_000}) {
                context.getBindVariableService().setLong(0, limit);
                final int lo = limit < 0 ? Math.max(0, asc.length + (int) limit) : 0;
                final int hi = limit < 0 ? asc.length : (int) Math.min(asc.length, limit);
                final StringSink expectedBound = new StringSink();
                expectedBound.put("id\tr\n");
                for (int i = lo; i < hi; i++) {
                    final int idx = asc[i];
                    expectedBound.put(idx + 1L).put('\t');
                    if (rCol[idx] == Numbers.LONG_NULL) {
                        expectedBound.put("null");
                    } else {
                        expectedBound.put(rCol[idx]);
                    }
                    expectedBound.put('\n');
                }
                assertBatchExecutions(compiler, context, sql, expectedBound.toString(), true, 2);
            }
            final String rejected = "SELECT id, r FROM t ORDER BY r LIMIT -5, 10";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(rejected, context).getRecordCursorFactory()) {
                final SqlException e = Assert.assertThrows(SqlException.class, () -> factory.getCursor(context).close());
                Assert.assertEquals(rejected.indexOf("-5"), e.getPosition());
                TestUtils.assertEquals("LIMIT <negative>, <positive> is not allowed", e.getFlyweightMessage());
            } finally {
                context.setQueryEngine(previousEngine);
            }
            // keys equal in their prefix words rank by their tails, which the boundary of the LIMIT leaves to compaction
            final StringSink expectedTail = new StringSink();
            expectedTail.put("id\tv\n");
            for (int j = 0; j < 50; j++) {
                expectedTail.put(99 + 100 * j).put("\tprefix-of-twenty-chars-99\n");
            }
            assertBatchExecutions(compiler, context, "SELECT id, concat('prefix-of-twenty-chars-', k) v FROM t ORDER BY v DESC LIMIT 50", expectedTail.toString(), true, 2);
            engine.execute("DROP TABLE t", context);
        });
    }

    @Test
    public void testSortMemoryTopKTiesOverBackwardScan() throws Exception {
        // a Top K whose leading key is the timestamp in descending order reads a backward scan; its entries hold the
        // scan row ids, which rank rows of equal keys stably by table order, and the boundary of the LIMIT compares
        // the row ids of equal keys: a later row of a backward scan has a smaller row id
        final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
        final int[] descOrder = new int[100_000];
        int pos = 0;
        for (int g = 10; g >= 0; g--) {
            final int idLo = Math.max(1, g * 10_000);
            final int idHi = Math.min(100_000, g * 10_000 + 9_999);
            for (int k = 0; k < 2; k++) {
                int id = (idLo % 2 == k) ? idLo : idLo + 1;
                for (; id <= idHi; id += 2) {
                    descOrder[pos++] = id;
                }
            }
        }
        Assert.assertEquals(100_000, pos);
        final StringSink exp0 = new StringSink();
        exp0.put("id\tts\tk\n");
        for (int i = 0; i < 3_000; i++) {
            final int id = descOrder[i];
            exp0.put(id).put('\t');
            appendTimestamp(exp0, baseTs + (id / 10_000) * 1_000_000L);
            exp0.put('\t').put(id % 2).put('\n');
        }
        final StringSink exp1 = new StringSink();
        exp1.put("id\tts\tk\n");
        for (int i = 97_000; i < 100_000; i++) {
            final int id = descOrder[i];
            exp1.put(id).put('\t');
            appendTimestamp(exp1, baseTs + (id / 10_000) * 1_000_000L);
            exp1.put('\t').put(id % 2).put('\n');
        }
        final StringSink exp2 = new StringSink();
        exp2.put("id\tk\n");
        for (int i = 7; i < 3_000; i++) {
            final int id = descOrder[i];
            exp2.put(id).put('\t').put(id % 2).put('\n');
        }
        final StringSink exp3 = new StringSink();
        exp3.put("id\tk\tp\n");
        for (int i = 0; i < 3_000; i++) {
            final int id = descOrder[i];
            exp3.put(id).put('\t').put(id % 2).put('\t');
            appendRpad(exp3, Integer.toString(id), 64, 'p');
            exp3.put('\n');
        }
        final StringSink exp4 = new StringSink();
        exp4.put("id\tk\n");
        for (int id = 2; id <= 10_000; id += 2) {
            exp4.put(id).put("\t0\n");
        }
        final String[][] queries = {
                {"SELECT id, ts, k FROM t ORDER BY ts DESC, k LIMIT 3_000", exp0.toString()},
                {"SELECT id, ts, k FROM t ORDER BY ts DESC, k LIMIT -3_000", exp1.toString()},
                {"SELECT id, k FROM t ORDER BY ts DESC, k LIMIT 7, 3_000", exp2.toString()},
                {"SELECT id, k, rpad(id::VARCHAR, 64, 'p') p FROM t ORDER BY ts DESC, k LIMIT 3_000", exp3.toString()},
                // a forward scan, whose later rows have larger row ids
                {"SELECT id, k FROM t ORDER BY k LIMIT 5_000", exp4.toString()}
        };
        final CustomisableRunnable ties = (engine, compiler, context) -> {
            // 10_000 rows a timestamp, of 2 values of k: the first compaction keeps rows of the latest timestamp, whose
            // later rows have equal keys and rank before the boundary by their smaller row ids
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 2)::INT k, ('2024-01-01'::TIMESTAMP + (x / 10_000) * 1_000_000) ts "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String[] pair : queries) {
                TestUtils.assertContains(pair[0], explainBatch(compiler, context, pair[0]), "Top K");
                assertBatchExecutions(compiler, context, pair[0], pair[1], true, 2);
            }
            engine.execute("DROP TABLE t", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                ties.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, ties);
    }

    @Test
    public void testSpliceJoinInDriversWithinAMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x, (x % 50)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x, (x % 50)::INT k, rpad(x::VARCHAR, 500, 's')::VARCHAR v, (x * 1_000_000 - 1)::TIMESTAMP ts"
                    + " FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT m.x, s.x, right(s.v, 3) v FROM m SPLICE JOIN s ON (k)";
            final StringSink expected = new StringSink();
            expected.put("x\tx1\tv\n");
            for (int x = 1; x <= 100_000; x++) {
                if (x > 50) {
                    expected.put(x - 50);
                } else {
                    expected.put("null");
                }
                expected.put('\t').put(x).put("\tsss\n");
                expected.put(x).put('\t').put(x).put("\tsss\n");
            }
            final StringSink actual = new StringSink();
            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{100L << 20, 12L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                        Assert.assertNotNull("limit=" + limit + ", parquet=" + isParquet, evidence);
                        TestUtils.assertEquals(expected, actual);
                        // the ranges keep the texts of all their rows where these do not stay on the pages of the table, which
                        // may take any memory: one driver then joins all rows and keeps the last one of each key. So it does
                        // where the limit is too small for ranges
                        final boolean hasRanges = !isParquet && limit > 12L << 20;
                        Assert.assertEquals("limit=" + limit + ", parquet=" + isParquet, hasRanges, evidence.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSpliceJoinSteadyStateAllocations() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE m_small AS (
                        SELECT x id, (x % 500)::INT k, (x * 10_000)::TIMESTAMP ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE s_small AS (
                        SELECT x id, (x % 500)::INT k, (x * 1_000)::TIMESTAMP ts
                        FROM long_sequence(1_000_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE m_large AS (
                        SELECT x id, (x % 500)::INT k, (x * 10_000)::TIMESTAMP ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE s_large AS (
                        SELECT x id, (x % 500)::INT k, (x * 1_000)::TIMESTAMP ts
                        FROM long_sequence(2_000_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String smallSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM m_small m SPLICE JOIN s_small s ON (k)";
            final String largeSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM m_large m SPLICE JOIN s_large s ON (k)";
            final String expectedSmall = expectedSpliceSteadyState(100_000, 1_000_000);
            final String expectedLarge = expectedSpliceSteadyState(200_000, 2_000_000);

            final long smallAllocs = measureSpliceNativeAllocs(compiler, context, smallSql, expectedSmall);
            final long largeAllocs = measureSpliceNativeAllocs(compiler, context, largeSql, expectedLarge);

            // Doubling rows/ranges/batches (1.1M -> 2.2M rows) must not scale native allocations:
            // steady-state rounds reuse all range and partition buffers with ~0 allocs/batch.
            Assert.assertTrue("expected total allocs < 2500, got small=" + smallAllocs + ", large=" + largeAllocs,
                    smallAllocs < 2_500 && largeAllocs < 2_500);
            Assert.assertTrue("expected steady-state O(1) allocs across 2x scale, got small=" + smallAllocs + ", large=" + largeAllocs,
                    largeAllocs <= smallAllocs + 64);
        });
    }

    @Test
    public void testSupportSourceRegisteredQueryKeepsCursorBudget() throws Exception {
        assertMemoryLeak(() -> {
            final String inner = "SELECT x FROM long_sequence(2)";
            final QueryRegistry registry = engine.getQueryRegistry();
            final AtomicReference<MemoryTracker> outer = new AtomicReference<>();
            final AtomicInteger innerRegistrations = new AtomicInteger();
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
                try (RecordCursorFactory factory = select("SELECT x FROM support_rows('" + inner + "')")) {
                    registry.setListener((sql, id, context) -> {
                        if (context == sqlExecutionContext) {
                            outer.set(context.getMemoryTracker());
                        } else if (inner.contentEquals(sql)) {
                            Assert.assertNotNull(outer.get());
                            Assert.assertSame(outer.get(), context.getMemoryTracker());
                            Assert.assertSame(outer.get(), sqlExecutionContext.getMemoryTracker());
                            innerRegistrations.incrementAndGet();
                        }
                    });
                    for (int pass = 0; pass < 2; pass++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(0));
                            if (pass == 1) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(2, cursor.getRecord().getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                    Assert.assertEquals(2, innerRegistrations.get());
                }
            } finally {
                registry.setListener(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testTaskGroupOwnerWithATaskWaitRunsTheTasksAQuiescingRuntimeRefuses() throws Exception {
        // a fiber of the query's runtime reads the distinct keys of a posting index in four tasks under a task-wait sink
        // while the runtime quiesces: the runtime refuses the tasks, so the owner, one of its fibers, runs them itself,
        // with the sink as without it, see QueryTaskGroup#awaitProgress. An owner that waited instead for tasks no fiber
        // runs returned with saved state at every call, and the read never ended
        assertMemoryLeak(() -> {
            execute("CREATE TABLE task_group_keys (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO task_group_keys SELECT (x * 3_600_000_000L)::TIMESTAMP, 'k' || (x % 7), x FROM long_sequence(240)");
            final String sql = "SELECT DISTINCT sym FROM task_group_keys ORDER BY sym";
            final String expected = "sym\nk0\nk1\nk2\nk3\nk4\nk5\nk6\n";
            final FiberRuntime runtime = new FiberRuntime(4, 4, 4, null);
            final QueryParallelFiberDispatcher dispatcher = new QueryParallelFiberDispatcher(engine, engine.getMessageBus(), runtime);
            final var previous = engine.getMessageBus().getQueryParallelFiberDispatcher();
            engine.getMessageBus().setQueryParallelFiberDispatcher(dispatcher);
            final StringSink actual = new StringSink();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final AtomicBoolean isDone = new AtomicBoolean();
            final FiberTask owner = new FiberTask() {
                @Override
                protected boolean runStep() {
                    SuspensionScope.enterTimerShards(engine.getTimerShards());
                    final TaskWait.Sink previousSink = TaskWait.enter(wait -> {
                    });
                    try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                        context.setQueryEngine(QueryEngine.BATCH);
                        runtime.beginQuiesce();
                        final StringSink plan = new StringSink();
                        TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
                        Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Distinct Index Scan") && line.endsWith(" 4 |")));
                        try (RecordCursorFactory factory = engine.select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), actual);
                            for (int pending = 0; ; ) {
                                try {
                                    if (!cursor.hasNext()) {
                                        break;
                                    }
                                } catch (QueryPendingException e) {
                                    Assert.assertTrue("the read returns with saved state at every call", ++pending < 1_000);
                                    continue;
                                }
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        }
                    } catch (Throwable th) {
                        error.set(th);
                    } finally {
                        TaskWait.enter(previousSink);
                        isDone.set(true);
                    }
                    return true;
                }
            };
            try {
                Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(owner));
                final long deadline = System.nanoTime() + 30_000_000_000L;
                while (!isDone.get() && System.nanoTime() < deadline) {
                    runtime.drain(8);
                }
                Assert.assertTrue(isDone.get());
                if (error.get() != null) {
                    throw new AssertionError(error.get());
                }
                TestUtils.assertEquals(expected, actual);
            } finally {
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
    public void testUnnestJsonMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[" + "1,".repeat(60_000) + "1]')");
            final String sql = "SELECT count() FROM r, UNNEST(r.j COLUMNS(v LONG)) u";
            assertBatchMemoryLimitCharged(sql, "SELECT count() FROM r", 512 * 1024, "count\n60001\n", false);
            execute("TRUNCATE TABLE r");
            execute("INSERT INTO r VALUES ('[{\"v\":7,\"pad\":\"" + "x".repeat(650_000) + "\"}]')");
            assertBatchMemoryLimitCharged(sql, "SELECT count() FROM r", 512 * 1024, "count\n1\n", false);
            execute("TRUNCATE TABLE r");
            final String value = "\"" + "2".repeat(900) + "\"";
            execute("INSERT INTO r VALUES ('[\"2024-01-01\"]'), ('[" + (value + ",").repeat(870) + value + "]'), ('" + " ".repeat(512) + "')");
            assertBatchMemoryLimitCharged("SELECT count() FROM r, UNNEST(r.j COLUMNS(v TIMESTAMP)) u", "SELECT count() FROM r", 512 * 1024, "count\n872\n", false);
        });
    }

    @Test
    public void testUnnestJsonParserMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (j VARCHAR)");
            execute("INSERT INTO r VALUES ('[4]'), ('[7" + " ".repeat(120_000) + "]')");
            assertBatchMemoryLimitCharged("SELECT u.v FROM r, UNNEST(r.j COLUMNS(v LONG)) u", "SELECT count() FROM r", 512 * 1024, "v\n4\n7\n", false);
        });
    }

    @Test
    public void testUnnestJsonParserRetainedMemory() throws Exception {
        assertMemoryLeak(() -> {
            final VarcharBindVariable json = new VarcharBindVariable();
            Assert.assertThrows(IllegalArgumentException.class, () -> new JsonUnnestSource(json, new ObjList<>(), new IntList(), 256));
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try (
                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    JsonUnnestSource source = new JsonUnnestSource(json, new ObjList<>("v"), IntList.createWithValues(ColumnType.LONG), 256)
            ) {
                source.setMemoryTracker(tracker);
                for (int pass = 0; pass < 2; pass++) {
                    final String value = "[7" + " ".repeat(120_000) + "]";
                    json.setValue("[1]");
                    Assert.assertEquals(1, source.init(null));
                    final long small = tracker.getUsed();
                    json.setValue("\ufeff[6" + " ".repeat(119_997) + "]");
                    Assert.assertEquals(1, source.init(null));
                    Assert.assertEquals(6, source.getLong(0, 0));
                    json.setValue(value);
                    Assert.assertEquals(1, source.init(null));
                    Assert.assertEquals(7, source.getLong(0, 0));
                    final long large = tracker.getUsed();
                    Assert.assertTrue("used=" + large, large - small > 5L * value.length());
                    json.setValue("[");
                    Assert.assertEquals(0, source.init(null));
                    Assert.assertEquals(large, tracker.getUsed());
                    json.clear();
                    Assert.assertEquals(0, source.init(null));
                    Assert.assertEquals(large, tracker.getUsed());
                    source.cursorClosed();
                    Assert.assertEquals(0L, tracker.getUsed());
                    source.setMemoryTracker(tracker);
                }
            }
        });
    }

    @Test
    public void testWindowFollowupKernelsAllocateNothingPerBatch() throws Exception {
        // the DECIMAL frame kernels and the percentiles of a list allocate nothing per row or per batch: an execution
        // over eight times the rows allocates what one over the rows does, streamed, sorted and over whole partitions
        assertMemoryLeak(() -> {
            for (String table : new String[]{"wfu_small", "wfu_large"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x id, (x % 7)::INT k, (x % 5)::INT g, rnd_decimal(9, 3, 4) e32, "
                        + "rnd_decimal(38, 5, 4) e128, rnd_decimal(70, 6, 4)::DECIMAL(76, 6) e256, rnd_double() d, timestamp_sequence(0, 1_000_000) ts "
                        + "FROM long_sequence(" + (table.equals("wfu_small") ? 10_000 : 80_000) + ")) TIMESTAMP(ts) PARTITION BY YEAR");
            }
            final String[] shapes = {
                    "SELECT id, sum(e32) OVER (PARTITION BY k ORDER BY ts ROWS 20 PRECEDING), max(e128) OVER (ORDER BY ts RANGE 30 SECOND PRECEDING), "
                            + "avg(e256) OVER (PARTITION BY k ORDER BY ts), avg(e32, 5) OVER (ORDER BY ts ROWS BETWEEN 50 PRECEDING AND 10 PRECEDING) FROM %s",
                    "SELECT id, avg(e128) OVER (PARTITION BY k ORDER BY g ROWS 9 PRECEDING), min(e256) OVER (PARTITION BY g ORDER BY id DESC ROWS BETWEEN 3 PRECEDING AND 5 FOLLOWING), "
                            + "sum(e256) OVER (PARTITION BY k), percentile_cont(d, ARRAY[0.1, 0.5, 0.9]) OVER (PARTITION BY g), "
                            + "percentile_disc(d, ARRAY[0.5]) OVER () FROM %s"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                    // the small table runs again once the large one has warmed the code up: until the JIT compiles the
                    // open of the plan, which few executions over few rows do not reach, each open allocates more
                    for (int round = 0; round < 3; round++) {
                        final int t = round % 2;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "wfu_small" : "wfu_large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(0);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowFrameAllocatesNothingPerBatch() throws Exception {
        assertWindowAllocatesNothingPerBatch("wf", new String[]{
                "SELECT sum(d) OVER (PARTITION BY k ORDER BY ts ROWS 20 PRECEDING), max(v) OVER (ORDER BY ts RANGE 30 SECOND PRECEDING), "
                        + "stddev(d) OVER (PARTITION BY k ORDER BY ts), corr(d, v) OVER (ORDER BY ts ROWS BETWEEN 50 PRECEDING AND 10 PRECEDING), "
                        + "avg(d, 'second', 30) OVER (PARTITION BY k ORDER BY ts) FROM %s",
                "SELECT avg(d) OVER (PARTITION BY k ORDER BY g ROWS 9 PRECEDING), min(d) OVER (PARTITION BY g ORDER BY id DESC ROWS BETWEEN 3 PRECEDING AND 5 FOLLOWING), "
                        + "ksum(d) OVER (PARTITION BY k), count(*) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
                        + "percentile_cont(d, 0.5) OVER (PARTITION BY g), avg(d, 'alpha', 0.1, v::DOUBLE) OVER (ORDER BY d) FROM %s"
        }, record -> record.getDouble(0));
    }

    @Test
    public void testWindowJoinKernelAllocatesNothingPerWindow() throws Exception {
        // the kernels of a WINDOW JOIN step reduce its windows without allocating on the Java heap per window or per row:
        // a join of eight times the master and the slave rows allocates what one of the rows does
        assertMemoryLeak(() -> {
            for (int scale : new int[]{1, 8}) {
                execute("CREATE TABLE wm" + scale + " AS (SELECT x id, rnd_symbol('a', 'b', 'c') k, (x * 2_000_000)::TIMESTAMP ts FROM long_sequence("
                        + 500 * scale + ")) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("CREATE TABLE ws" + scale + " AS (SELECT rnd_symbol('a', 'b', 'c') k, rnd_long() v, rnd_double() d, (x * 100_000)::TIMESTAMP ts "
                        + "FROM long_sequence(" + 10_000 * scale + ")) TIMESTAMP(ts) PARTITION BY HOUR");
            }
            final String[] shapes = {
                    "SELECT m.id, count() c, sum(s.v) v, avg(s.d) a, min(s.d) mi, max(s.v) ma FROM wm%1$d m WINDOW JOIN ws%1$d s "
                            + "RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, first(s.v) f, last(s.d) l, sum(s.v * 2) v FROM wm%1$d m WINDOW JOIN ws%1$d s ON (s.d > 0.3) "
                            + "RANGE BETWEEN 4 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, count() c, count_distinct(s.v) cd FROM wm%1$d m WINDOW JOIN ws%1$d s ON (m.k = s.k) "
                            + "RANGE BETWEEN 4 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? 1 : 8))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getLong(1);
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinPrevailingLooksRowsUpUnderLimitedMemory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (CASE WHEN x <= 4096 THEN x + 32 ELSE x % 32 END)::SYMBOL k, x v, timestamp_sequence(1, 1) ts FROM long_sequence(8192)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT (x % 32)::SYMBOL k, timestamp_sequence(8193, 1) ts FROM long_sequence(2048)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT first(s.v) v FROM m WINDOW JOIN s ON (m.k = s.k) "
                    + "RANGE BETWEEN CURRENT ROW AND CURRENT ROW INCLUDE PREVAILING")) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 1; i <= 2048; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(8192 - ((32 - i % 32) % 32), cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinReadsLargeSlaveUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('1970-01-01T00:00:00.180000Z')");
            execute("CREATE TABLE s AS (SELECT x v, timestamp_sequence(0, 1) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() c, sum(s.v) n FROM m WINDOW JOIN s "
                    + "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW INCLUDE PREVAILING")) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the query memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
                assertFactory("c\tn\n3\t540000\n", factory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinSlicesRespectTightMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wm_lim AS (
                        SELECT x id, (x % 16)::INT k, (x * 5_000)::TIMESTAMP ts
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE ws_lim AS (
                        SELECT x id, (x % 16)::INT k, x v, rpad(x::VARCHAR, 400, 'w')::VARCHAR payload,
                            (x * 1_000)::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // Right table holds ~2.4 MiB of VARCHAR payload alone (well above 1 MiB limit), with
            // narrow sliding windows that fit cleanly when SliceRows shrinks/splits slices.
            final String narrowSql = """
                    SELECT m.id, count() c, sum(s.v) sv, first(s.payload) fp
                    FROM wm_lim m WINDOW JOIN ws_lim s ON (m.k = s.k)
                    RANGE BETWEEN 20000 PRECEDING AND 20000 FOLLOWING EXCLUDE PREVAILING""";
            final String wideSql = """
                    SELECT m.id, count() c, first(s.payload) fp
                    FROM wm_lim m WINDOW JOIN ws_lim s ON (m.k = s.k)
                    RANGE BETWEEN 6000000 PRECEDING AND 6000000 FOLLOWING EXCLUDE PREVAILING""";
            final StringSink expectedNarrowSink = new StringSink();
            expectedNarrowSink.put("id\tc\tsv\tfp\n");
            for (int mId = 1; mId <= 1_200; mId++) {
                final int mk = mId % 16;
                final int lo = Math.max(1, 5 * mId - 20);
                final int hi = Math.min(6_000, 5 * mId + 20);
                int cnt = 0;
                long sumV = 0;
                int firstS = -1;
                for (int sId = lo; sId <= hi; sId++) {
                    if (sId % 16 == mk) {
                        if (firstS < 0) {
                            firstS = sId;
                        }
                        cnt++;
                        sumV += sId;
                    }
                }
                expectedNarrowSink.put(mId).put('\t').put(cnt).put('\t');
                if (cnt == 0) {
                    expectedNarrowSink.put("null\t\n");
                } else {
                    expectedNarrowSink.put(sumV).put('\t');
                    appendRpad(expectedNarrowSink, Integer.toString(firstS), 400, 'w');
                    expectedNarrowSink.put('\n');
                }
            }
            final String expectedNarrow = expectedNarrowSink.toString();

            // Convert right table to Parquet so SliceRows must copy VARCHAR texts into its tracked Arena.
            execute("ALTER TABLE ws_lim CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory narrowFactory = select(narrowSql);
                 RecordCursorFactory wideFactory = select(wideSql)) {
                // 1) Tight 1 MiB limit (< 1.8 MiB default slice target and < 2.4 MiB right table)
                //    must succeed via slice splitting and produce the exact expected rows.
                final PlanAnalysis evidence = memoryFloorRows(narrowFactory, sqlExecutionContext, 1L << 20, actual);
                Assert.assertNotNull("narrow sliding window must succeed under 1 MiB limit", evidence);
                TestUtils.assertEquals(expectedNarrow, actual);

                // 2) Impossible 256 KiB limit where a single wide window exceeds the limit must
                //    fail cleanly with query memory limit exceeded and leak nothing.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
                try (RecordCursor cursor = wideFactory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getLong(0);
                    }
                    Assert.fail("expected query memory limit exceeded for wide window");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());

                // 3) Re-executing with a sufficient limit still succeeds after OOM.
                final PlanAnalysis recovered = memoryFloorRows(narrowFactory, sqlExecutionContext, 2L << 20, actual);
                Assert.assertNotNull(recovered);
                TestUtils.assertEquals(expectedNarrow, actual);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowKernelAllocatesNothingPerBatch() throws Exception {
        assertWindowAllocatesNothingPerBatch("wk", new String[]{
                "SELECT row_number() OVER (PARTITION BY k ORDER BY ts), lag(d, 3) OVER (PARTITION BY k ORDER BY ts), "
                        + "first_value(v) OVER (ORDER BY ts ROWS 20 PRECEDING) FROM %s",
                "SELECT rank() OVER (PARTITION BY k ORDER BY g), lead(v, 2, 0) OVER (ORDER BY g), ntile(4) OVER (PARTITION BY k ORDER BY d), "
                        + "last_value(d) IGNORE NULLS OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 3 PRECEDING AND 5 FOLLOWING) FROM %s",
                "SELECT nth_value(d, 2) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 10 SECOND PRECEDING AND CURRENT ROW), "
                        + "cume_dist() OVER (ORDER BY g) FROM %s"
        }, record -> record.getLong(0));
    }

    @Test
    public void testWindowMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, rnd_varchar(10, 30, 0) v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] vCol = readVarcharColumn("t", "v");
            final int[] order = sortedIndicesByUtf8(vCol);
            final long[] ranks = new long[vCol.length];
            for (int pos = 0; pos < order.length; pos++) {
                final int idx = order[pos];
                if (pos == 0 || !Objects.equals(vCol[idx], vCol[order[pos - 1]])) {
                    ranks[idx] = pos + 1L;
                } else {
                    ranks[idx] = ranks[order[pos - 1]];
                }
            }
            final StringSink expectedStreaming = new StringSink();
            expectedStreaming.put("x\trn\ts\n");
            for (long x = 1; x <= 200_000; x++) {
                final long s = x == 1 ? 1 : x == 2 ? 3 : x == 3 ? 6 : 4 * x - 6;
                expectedStreaming.put(x).put('\t').put(x).put('\t').put((double) s).put('\n');
            }
            final StringSink expectedCached = new StringSink();
            expectedCached.put("x\tv\tr\n");
            for (int i = 0; i < vCol.length; i++) {
                expectedCached.put(i + 1L).put('\t').put(vCol[i]).put('\t').put(ranks[i]).put('\n');
            }
            final String cached = "SELECT x, v, rank() OVER (ORDER BY v) r FROM t";
            final String streaming = "SELECT x, row_number() OVER (ORDER BY ts) rn, sum(x) OVER (ORDER BY ts ROWS 3 PRECEDING) s FROM t";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory cachedFactory = select(cached);
                    RecordCursorFactory streamingFactory = select(streaming)
            ) {
                // the cached window retains every row; the streaming one keeps a few rows of state
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try (RecordCursor cursor = cachedFactory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getVarcharA(1);
                    }
                    Assert.fail("expected the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                assertFactory(expectedStreaming, streamingFactory);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L * 1024 * 1024);
                assertFactory(expectedCached, cachedFactory);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowSplitSortEntriesAllocateNothingPerRow() throws Exception {
        // the sort entries of a sort, a Top K and the orders of a materialized window encode, sort and evaluate rows of
        // fixed and of variable keys without allocating per row or per batch: an execution over eight times the rows
        // allocates what one over the rows does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small AS (SELECT x id, rnd_long() r, rnd_varchar(20, 40, 0) v, (x % 13)::INT k FROM long_sequence(10_000))");
            execute("CREATE TABLE large AS (SELECT x id, rnd_long() r, rnd_varchar(20, 40, 0) v, (x % 13)::INT k FROM long_sequence(80_000))");
            final String[] shapes = {
                    "SELECT id FROM %s ORDER BY r",
                    "SELECT id FROM %s ORDER BY v",
                    "SELECT id FROM %s ORDER BY r LIMIT 100",
                    "SELECT id FROM %s ORDER BY v DESC LIMIT 100",
                    "SELECT id, rank() OVER (ORDER BY r) FROM %s",
                    "SELECT id, rank() OVER (ORDER BY v) FROM %s",
                    "SELECT id, row_number() OVER (PARTITION BY k ORDER BY r DESC) FROM %s"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = new long[2];
                    for (int t = 0; t < 2; t++) {
                        leastAllocated[t] = Long.MAX_VALUE;
                        try (RecordCursorFactory factory = select(String.format(shape, t == 0 ? "small" : "large"))) {
                            for (int execution = 0; execution < 8; execution++) {
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                long rows = 0;
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        rows++;
                                    }
                                }
                                leastAllocated[t] = Math.min(leastAllocated[t], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                Assert.assertEquals(shape, shape.contains("LIMIT") ? 100 : t == 0 ? 10_000 : 80_000, rows);
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testZeroGcAsofJoinsAllocateNothingPerBatch() throws Exception {
        // the drivers of a parallel ASOF or LT join look the slave rows of each master batch up in the table's frames
        // and gather them into column buffers of their pool, which keeps the buffers from one execution to the next,
        // their memory freed: an execution of a reused factory over ten times the master rows allocates, on the
        // consumer and on the workers, what one over the rows does, where every execution made each buffer anew, about
        // 1 KB of objects each and more of them in flight over more morsels, 21 KB then 150 KB on the workers of a keyed
        // join. Keyed and by time alone, over native and Parquet frames, on one worker and on four
        final String[][] shapes = {
                {"0", "Asof Join Frame Lookup", "SELECT l.x, r.y FROM l ASOF JOIN r ON (k)"},
                {"0", "Asof Join Frame Lookup", "SELECT l.x, r.y FROM l ASOF JOIN r"},
                {"0", "Lt Join Frame Lookup", "SELECT l.x, r.y FROM l LT JOIN r ON (k)"},
                {"0", "Lt Join Frame Lookup", "SELECT l.x, r.y FROM l LT JOIN r"},
                {"0", "Asof Join Frame Lookup", "SELECT l.x, r.y FROM l ASOF JOIN rp r ON (k)"}
        };
        final long[][] expectedCounts = {
                {20_000, 200_000},
                {20_000, 200_000},
                {20_000, 200_000},
                {20_000, 200_000},
                {20_000, 200_000}
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> assertBatchZeroGcFlat(engine, compiler, context, shapes, expectedCounts, workers));
        }
    }

    @Test
    public void testZeroGcBlockJoinBatchesGoOutFull() throws Exception {
        // a parallel block join adds the pairs of each call to the output it fills, rather than publish the few pairs
        // that one call's candidates match: over one morsel of 1,000 driving rows, one input batch, every batch has at
        // least three quarters of 2,048 rows but the last of the join, and that of the rows a FULL join's build left
        // unmatched. LEFT, RIGHT, FULL and CROSS over a table's frame, over computed rows, over ten daily frames, and over
        // a Parquet frame and a native one. The pairs with the ten frames match so rarely, one in a thousand, that the
        // join puts out what it found after 512 batches of 2,048 candidates, as a consumer may need no more
        final String[][] shapes = {
                {null, "SELECT l.x, r.y FROM bf_l l LEFT JOIN bf_r r ON r.k < l.x % 7"},
                {null, "SELECT l.x, r.y FROM bf_r r RIGHT JOIN bf_l l ON r.k < l.x % 7"},
                {"x IS NULL", "SELECT l.x, r.y FROM bf_l l FULL JOIN bf_r r ON r.k < l.x % 7 - 3"},
                {null, "SELECT l.x, r.y FROM bf_l l CROSS JOIN (SELECT * FROM bf_r WHERE y <= 3) r"},
                {null, "SELECT l.x, r.y FROM bf_l l LEFT JOIN (SELECT y + 0 y, k FROM bf_r) r ON r.k < l.x % 7"},
                {null, "SELECT l.x, w.y FROM bf_l l LEFT JOIN bf_w w ON w.k < l.x % 3"},
                {null, "SELECT l.x, p.y FROM bf_l l LEFT JOIN bf_p p ON p.k < l.x % 7"}
        };
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE bf_l AS (SELECT x::INT x FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE bf_r AS (SELECT x::INT y, (x % 100)::INT k FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE bf_w AS (SELECT x::INT y, (x % 1_000)::INT k, ('2024-01-01'::TIMESTAMP + (x - 1) / 1_000 * 86_400_000_000) ts"
                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE bf_p AS (SELECT x::INT y, (x % 100)::INT k, ('2024-01-01'::TIMESTAMP + x) ts FROM long_sequence(1_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            // a row of a later day keeps the first day from being the active partition, which stays native
            engine.execute("INSERT INTO bf_p VALUES (0, 100_000, '2024-01-03')", context);
            engine.execute("ALTER TABLE bf_p CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute("CREATE TABLE bf_wide AS (SELECT x::LONG y, (x % 13)::INT m, rpad(x::VARCHAR, 512, '.')::VARCHAR v FROM long_sequence(14_000))",
                    context);
            for (int s = 0; s < shapes.length; s++) {
                final String sql = shapes[s][1];
                final BlockJoinExpected expected = expectedBlockJoinBatchesShape(s);
                final IntList sizes = new IntList();
                assertBatchBlockJoinSizes(compiler, context, sql, expected.sortedRows, 0, sizes);
                final int full = sql.contains("bf_w") ? 512 * BATCH_ROW_COUNT / 1_000 / 2 : BATCH_ROW_COUNT / 4 * 3;
                long rows = 0;
                int small = 0;
                for (int i = 0, n = sizes.size(); i < n; i++) {
                    rows += sizes.getQuick(i);
                    small += sizes.getQuick(i) < full ? 1 : 0;
                }
                Assert.assertEquals(sql, expected.joined + expected.unmatched, rows);
                Assert.assertTrue(sql + ": " + sizes, small <= (expected.unmatched > 0 ? 2 : 1));
            }
            assertBatchBlockJoinSizes(compiler, context, "SELECT l.x, c.y, c.v FROM (SELECT * FROM bf_l WHERE x <= 20) l"
                            + " LEFT JOIN (SELECT y + 0 y, m, v FROM bf_wide) c ON c.m < l.x % 17 - 12",
                    expectedBlockJoinWide(), buildReadLimit(engine, "bf_wide", "v", 8L << 20, 4), new IntList());
        });
    }

    @Test
    public void testZeroGcBlockJoinOfEachInputMatchesLegacy() throws Exception {
        // a parallel block join returns the exact expected rows for a build of each kind of input: ten daily frames of
        // 1,000 rows, where a driving row matches a row or two of each frame; computed rows; one frame; and a Parquet
        // frame followed by a native one
        final String[][] shapes = {
                {"Nested Loop Left Join", "SELECT l.x, w.y FROM bf_l l LEFT JOIN bf_w w ON w.k < l.x % 3"},
                {"Nested Loop Left Join", "SELECT l.x, w.y FROM bf_w w RIGHT JOIN bf_l l ON w.k < l.x % 3"},
                {"Nested Loop Full Join", "SELECT l.x, w.y FROM bf_l l FULL JOIN bf_w w ON w.k < l.x % 3 - 1"},
                {"Cross Join", "SELECT l.x, w.y FROM (SELECT * FROM bf_l WHERE x <= 3) l CROSS JOIN bf_w w"},
                {"Nested Loop Left Join", "SELECT l.x, c.y FROM bf_l l LEFT JOIN (SELECT y + 0 y, k FROM bf_w) c ON c.k < l.x % 3"},
                {"Nested Loop Left Join", "SELECT l.x, r.y FROM bf_l l LEFT JOIN bf_r r ON r.k < l.x % 7"},
                {"Nested Loop Left Join", "SELECT l.x, p.y FROM bf_l l LEFT JOIN bf_p p ON p.k < l.x % 7 OR p.k = 100_000"}
        };
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE bf_l AS (SELECT x::INT x FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE bf_r AS (SELECT x::INT y, (x % 100)::INT k FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE bf_w AS (SELECT x::INT y, (x % 1_000)::INT k, ('2024-01-01'::TIMESTAMP + (x - 1) / 1_000 * 86_400_000_000) ts"
                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE bf_p AS (SELECT x::INT y, (x % 100)::INT k, ('2024-01-01'::TIMESTAMP + x) ts FROM long_sequence(1_000))"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            // a row of a later day keeps the first day from being the active partition, which stays native
            engine.execute("INSERT INTO bf_p VALUES (0, 100_000, '2024-01-03')", context);
            engine.execute("ALTER TABLE bf_p CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            for (int s = 0; s < shapes.length; s++) {
                final String[] shape = shapes[s];
                assertPlanLine(compiler, context, shape[1], shape[0], 4);
                TestUtils.assertEquals(shape[1], expectedBlockJoinEachInputShape(s),
                        sortedRows(printRows(compiler, context, shape[1], QueryEngine.BATCH)));
            }
        });
    }

    @Test
    public void testZeroGcBlockJoinsAllocateNothingPerBatch() throws Exception {
        // the drivers of a parallel block join publish a batch for each block of pairs, a few rows each against a copy
        // of a thousand rows, to an ordered gather that the consumer takes them from: the gather's monitor admits the
        // publishes and takes that meet without allocating, where a ReentrantLock queued a node for each, 1.5 MB on the
        // consumer and 1.1 MB on the workers over 270,000 rows; and the drivers' pool keeps the buffers of the
        // NULL-extended rows from one execution to the next. An execution of a reused factory over ten times the driving
        // rows allocates what one over the rows does: LEFT, RIGHT, FULL and CROSS over a table's frames, over a copy of
        // computed rows, over a copy that replays its rows under a memory limit, and over Parquet frames
        final String[][] shapes = {
                {"0", "Nested Loop Left Join", "SELECT l.x, c.y, c.v FROM l LEFT JOIN r c ON c.k < l.x % 17 - 12"},
                {"0", "Nested Loop Left Join", "SELECT l.x, c.y FROM l RIGHT JOIN r c ON c.k < l.x % 17 - 12"},
                {"0", "Nested Loop Full Join", "SELECT l.x, c.y FROM l FULL JOIN r c ON c.k < l.x % 17 - 12"},
                {"0", "Cross Join", "SELECT l.x, c.y FROM l CROSS JOIN (SELECT * FROM r WHERE y <= 3) c"},
                {"0", "Nested Loop Left Join", "SELECT l.x, c.y, c.v FROM l LEFT JOIN (SELECT y + 0 y, k, v FROM r) c ON c.k < l.x % 17 - 12"},
                {"8388608", "Nested Loop Left Join", "SELECT l.x, c.y FROM (SELECT * FROM l WHERE x <= $1) l LEFT JOIN (SELECT y + 0 y, m, v FROM wide) c ON c.m < l.x % 17 - 12"},
                {"0", "Nested Loop Left Join", "SELECT l.x, c.y, c.v FROM l LEFT JOIN rp c ON c.k < l.x % 17 - 12"}
        };
        final long[][] expectedCounts = expectedZeroGcBlockJoinCounts();
        runParallel(4, (engine, compiler, context) -> assertBatchZeroGcFlat(engine, compiler, context, shapes, expectedCounts, 4));
    }

    @Test
    public void testZeroGcSpentBuffersFirstAllocateForTheirExecution() throws Exception {
        // the column buffers that an execution without a memory limit spent, whose first allocations had room for
        // batches of 2,048 rows, first allocate in the next execution, under a limit that reads 32 rows first, for the
        // rows of its batches, as new buffers do: the pooled buffers of that execution hold what those of a factory
        // that never ran hold under the limit, which made every buffer it pooled, where the warm one made none
        assertMemoryLeak(() -> {
            execute("CREATE TABLE zg_spent AS (SELECT x id FROM long_sequence(100_000))");
            final String sql = "SELECT id, rpad(id::VARCHAR, 64, 'p') p FROM zg_spent";
            final long limit = 1L << 20;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory warm = select(sql); RecordCursorFactory fresh = select(sql)) {
                Assert.assertTrue(zeroGcEvidence(warm, 0).getMetric(PlanAnalysis.Metric.FRESH_COLUMNS) > 0);
                final PlanAnalysis warmEvidence = zeroGcEvidence(warm, limit);
                final PlanAnalysis freshEvidence = zeroGcEvidence(fresh, limit);
                Assert.assertEquals(0, warmEvidence.getMetric(PlanAnalysis.Metric.FRESH_COLUMNS));
                Assert.assertTrue(freshEvidence.getMetric(PlanAnalysis.Metric.FRESH_COLUMNS) > 0);
                Assert.assertTrue(freshEvidence.getMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES) > 0);
                Assert.assertEquals(freshEvidence.getMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES), warmEvidence.getMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void appendDouble(StringSink sink, double v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static void appendRpad(StringSink sink, CharSequence s, int len, char fill) {
        if (s == null || len < 0) {
            return;
        }
        final int n = s.length();
        if (len <= n) {
            sink.put(s, n - len, n);
        } else {
            sink.put(s);
            for (int i = n; i < len; i++) {
                sink.put(fill);
            }
        }
    }

    private static void appendTimestamp(StringSink sink, long ts) {
        MicrosTimestampDriver.INSTANCE.append(sink, ts);
    }

    private static void assertBatchAggregateParRowsWithinBudgets(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expectedSorted,
            long... limits
    ) throws Exception {
        TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (long limit : limits) {
                final boolean isEnough = memoryFloorRows(factory, context, Math.abs(limit), actual) != null;
                Assert.assertEquals("query memory limit " + limit, limit >= 0, isEnough);
                if (isEnough) {
                    TestUtils.assertEquals("query memory limit " + limit, expectedSorted, sortedRows(actual));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchBlockJoinSizes(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expectedSorted,
            long limit,
            IntList sizes
    ) throws Exception {
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            TestUtils.printSql(compiler, context, sql, batch);
            try (RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                while (result.ensureRows()) {
                    sizes.add(result.remaining());
                    result.skip(result.remaining());
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
        TestUtils.assertEquals(sql, expectedSorted, sortedRows(batch));
    }

    private static void assertBatchExecutions(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean isOrdered,
            int executions
    ) throws Exception {
        final String expectedStr = isOrdered ? expected.toString() : sortedRows(expected);
        final long rowCount = expectedStr.lines().count() - 1;
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            for (int execution = 0; execution < executions; execution++) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        TestUtils.assertEquals(sql, expectedStr, isOrdered ? actual : sortedRows(actual));
                        cursor.toTop();
                    }
                    counter.clear();
                    cursor.calculateSize(context.getCircuitBreaker(), counter);
                    Assert.assertEquals(sql, rowCount, counter.get());
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchLookups(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            long limit
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, actual));
            TestUtils.assertEquals(sql, expected, actual);
            Assert.assertNull(sql, context.getMemoryTracker());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchMemoryFloorAt(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            long limit
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            Assert.assertNotNull(sql, memoryFloorRows(factory, context, 0, actual));
            TestUtils.assertEquals(sql, expected, actual);
            for (int i = 0; i < 2; i++) {
                if (limit > 0) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                    Assert.assertNotNull(sql + " under " + limit + ", execution " + i, evidence);
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) <= limit / 2);
                }
                Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                Assert.assertNull(context.getMemoryTracker());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchMemoryFloorLookups(
            int workers,
            String operation,
            String[] shapes,
            String[] expected
    ) throws Exception {
        runParallel(workers, (engine, compiler, context) -> {
            for (String ddl : MEMORY_FLOOR_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            for (int i = 0; i < shapes.length; i++) {
                final String sql = shapes[i];
                assertPlanLine(compiler, context, sql, operation, workers);
                assertBatchMemoryFloorAt(compiler, context, sql, expected[i], batchLookupReadLimit(compiler, context, sql, "l", latestRowsLimit(workers), workers));
            }
            engine.execute("DROP TABLE l", context);
            engine.execute("DROP TABLE r", context);
        });
    }

    private static void assertBatchMemoryFloorShapes(boolean isParquet) throws Exception {
        keepWideFileValues();
        final CustomisableRunnable shapes = (engine, compiler, context) -> {
            engine.execute(MEMORY_FLOOR_TABLE, context);
            final long[] rCol = readLongColumn(compiler, context, "t", "r");
            final String[] expected = new String[MEMORY_FLOOR_SHAPES.length];
            expected[0] = formatSequentialIdAndRpad(MEMORY_FLOOR_ROWS, 1024, 'p');
            final StringSink s1 = new StringSink();
            s1.put("id\tp\n");
            for (int i = 0; i < rCol.length; i++) {
                if (rCol[i] > 0) {
                    final int id = i + 1;
                    s1.put(id).put('\t');
                    appendRpad(s1, Integer.toString(id), 1024, 'p');
                    s1.put('\n');
                }
            }
            expected[1] = s1.toString();
            final int[] order = sortedIndicesByLong(rCol, false);
            final StringSink s2 = new StringSink();
            s2.put("id\tr\ts\n");
            for (int idx : order) {
                final int id = idx + 1;
                s2.put(id).put('\t').put(rCol[idx]).put('\t');
                appendRpad(s2, Integer.toString(id), 1024, 'p');
                s2.put('\n');
            }
            expected[2] = s2.toString();
            final long[] cnts = new long[11];
            final String[] maxM = new String[11];
            for (int id = 1; id <= MEMORY_FLOOR_ROWS; id++) {
                final int k = id % 11;
                cnts[k]++;
                final String p = rpad(Integer.toString(id), 1024, 'p');
                if (maxM[k] == null || p.compareTo(maxM[k]) > 0) {
                    maxM[k] = p;
                }
            }
            final StringSink s3 = new StringSink();
            s3.put("k\tc\tm\n");
            for (int k = 0; k < 11; k++) {
                s3.put(k).put('\t').put(cnts[k]).put('\t').put(maxM[k]).put('\n');
            }
            expected[3] = s3.toString();
            if (isParquet) {
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            }
            for (int i = 0; i < MEMORY_FLOOR_SHAPES.length; i++) {
                final String sql = MEMORY_FLOOR_SHAPES[i];
                if (sql.endsWith("ORDER BY r")) {
                    assertBatchRowIdMemoryFloor(compiler, context, sql, expected[i], isParquet, "t",
                            MEMORY_FLOOR_MIN_LIMIT + (isParquet ? MEMORY_FLOOR_PAYLOAD_PAGE_BYTES : 0));
                } else {
                    final long batchFloor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                    final long ceiling = batchParquetReadLimit(context, "t",
                            MEMORY_FLOOR_MIN_LIMIT + (isParquet ? MEMORY_FLOOR_PAYLOAD_PAGE_BYTES : 0), 2);
                    Assert.assertTrue(sql + ": floor=" + batchFloor + ", ceiling=" + ceiling, batchFloor <= ceiling);
                    assertBatchMemoryFloorAt(compiler, context, sql, expected[i], Math.max(MEMORY_FLOOR_MIN_LIMIT, batchFloor));
                }
            }
            engine.execute("DROP TABLE t", context);
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                shapes.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, shapes);
    }

    private static void assertBatchParallel(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean isOrdered
    ) throws Exception {
        final String expectedStr = isOrdered ? expected.toString() : sortedRows(expected);
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                TestUtils.assertEquals(sql, expectedStr, isOrdered ? actual : sortedRows(actual));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchParquetPartitions(String table, int expectedCount) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink actual = new StringSink();
            printSql("SELECT count() FROM table_partitions('" + table + "') WHERE isParquet", actual);
            TestUtils.assertEquals("count\n" + expectedCount + "\n", actual);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchRowIdMemoryFloor(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean isParquet,
            String table,
            long limit
    ) throws Exception {
        if (isExplicitRead() && !isParquet) {
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(context.getCairoEngine(), 1).with(context.getSecurityContext())) {
                assertBatchMemoryFloorAt(compiler, serial, sql, expected, rowIdReadLimit(compiler, serial, sql, table, limit));
            }
        } else {
            assertBatchMemoryFloorAt(compiler, context, sql, expected, batchParquetReadLimit(context, table, limit, 2));
        }
    }

    private static void assertBatchSortFloor(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            long copiedBytes,
            long entryCount
    ) throws Exception {
        final long bytes = copiedBytes + entryCount * 2 * Long.BYTES + (128 << 10);
        assertBatchMemoryFloorAt(compiler, context, sql, expected, explicitReadLimit(context.getCairoEngine(), "n", bytes, 1));
    }

    private static void assertBatchSortMemoryFloors(
            String ddl,
            int kMod,
            boolean isParquet,
            int workers,
            long limit,
            String... shapes
    ) throws Exception {
        final CustomisableRunnable floors = (engine, compiler, context) -> {
            engine.execute(ddl, context);
            final long[] rCol = readLongColumn(compiler, context, "t", "r");
            if (isParquet) {
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            }
            for (String sql : shapes) {
                assertBatchRowIdMemoryFloor(compiler, context, sql, expectedSortMemoryShape(sql, rCol, kMod), isParquet, "t", limit);
            }
            engine.execute("DROP TABLE t", context);
        };
        if (workers > 1 && (isParquet || !isExplicitRead())) {
            runParallel(workers, floors);
        } else {
            assertMemoryLeak(() -> {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    floors.run(engine, compiler, sqlExecutionContext);
                }
            });
        }
    }

    private static void assertBatchTemporalMemoryFloors(boolean isShared, String join, String... shapes) throws Exception {
        for (int workers : new int[]{1, 4, 8}) {
            final int drivers = isShared ? workers : 1;
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(MEMORY_FLOOR_TEMPORAL_LEFT, context);
                engine.execute(MEMORY_FLOOR_TEMPORAL_RIGHT, context);
                final String[] rrS = readVarcharColumn(compiler, context, "rr", "s");
                final long limit = latestRowsLimit(isExplicitRead() ? 5 * drivers : drivers);
                for (String sql : shapes) {
                    final StringSink expected = new StringSink();
                    if (sql.contains("SPLICE JOIN")) {
                        expected.put("id\ts\n");
                        for (String s : rrS) {
                            expected.put("null\t").put(s).put('\n');
                        }
                        final boolean isKeyed = sql.contains("ON (k)");
                        for (int i = 0; i < rrS.length; i++) {
                            expected.put(i + 1).put('\t').put(isKeyed ? rrS[i] : rrS[rrS.length - 1]).put('\n');
                        }
                    } else if (sql.contains("RANGE FROM -2s TO 2s STEP 2s")) {
                        expected.put("id\toffset\ts\n");
                        final String lastS = rrS[rrS.length - 1];
                        for (int i = 0; i < rrS.length; i++) {
                            expected.put(i + 1).put("\t-2000000\t").put(lastS).put('\n');
                            expected.put(i + 1).put("\t0\t").put(lastS).put('\n');
                            expected.put(i + 1).put("\t2000000\t").put(lastS).put('\n');
                        }
                    } else if (sql.contains("HORIZON JOIN")) {
                        expected.put("id\ts\n");
                        for (int i = 0; i < rrS.length; i++) {
                            expected.put(i + 1).put('\t').put(rrS[i]).put('\n');
                            expected.put(i + 1).put('\t').put(rrS[i]).put('\n');
                        }
                    } else {
                        expected.put("id\ts\n");
                        for (int i = 0; i < rrS.length; i++) {
                            expected.put(i + 1).put('\t').put(rrS[i]).put('\n');
                        }
                    }
                    assertPlanLine(compiler, context, sql, join, workers);
                    assertBatchMemoryFloorAt(compiler, context, sql, expected, explicitReadLimit(engine, "l", limit, drivers));
                }
                engine.execute("DROP TABLE l", context);
                engine.execute("DROP TABLE rr", context);
            });
        }
    }

    private static void assertBatchZeroGcFlat(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String[][] shapes,
            long[][] expectedCounts,
            int workerCount
    ) throws Exception {
        engine.execute("CREATE TABLE l AS (SELECT x::INT x, (x % 1_000)::INT k, timestamp_sequence(0, 100_000) ts FROM long_sequence(20_000))"
                + " TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE r AS (SELECT x::INT y, (x % 1_000)::INT k, rpad(x::VARCHAR, 20, '.') v, timestamp_sequence(0, 1_000_000) ts"
                + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE rp AS (SELECT * FROM r) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("INSERT INTO rp VALUES (0, 100_000, 'z', '1970-01-02')", context);
        engine.execute("ALTER TABLE rp CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'", context);
        engine.execute("CREATE TABLE wide AS (SELECT x::LONG y, (x % 13)::INT m, rpad(x::VARCHAR, 512, '.')::VARCHAR v FROM long_sequence(14_000))", context);
        final ObjList<RecordCursorFactory> factories = new ObjList<>();
        final long[][] least = new long[shapes.length][4];
        final long[] made = new long[shapes.length];
        try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
            final LongList workers = new LongList();
            for (Thread thread : Thread.getAllStackTraces().keySet()) {
                if (thread.getName().startsWith("batch-parallel")) {
                    workers.add(thread.threadId());
                }
            }
            Assert.assertTrue(workers.size() > 0);
            for (int size = 0; size < 2; size++) {
                if (size == 1) {
                    engine.execute("INSERT INTO l SELECT (x + 20_000)::INT, ((x + 20_000) % 1_000)::INT, timestamp_sequence(2_000_000_000, 100_000)"
                            + " FROM long_sequence(180_000)", context);
                }
                context.getBindVariableService().clear();
                context.getBindVariableService().setInt(0, size == 0 ? 200 : 2_000);
                for (int s = 0; s < shapes.length; s++) {
                    final String sql = shapes[s][2];
                    final long expected = expectedCounts[s][size];
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, Long.parseLong(shapes[s][0]));
                    if (size == 0) {
                        assertPlanLine(compiler, context, sql, shapes[s][1], workerCount);
                        withQueryEngine(QueryEngine.BATCH, context, () ->
                                factories.add(compiler.compile(sql, context).getRecordCursorFactory())
                        );
                    }
                    final int shapeIndex = s;
                    final int sizeIndex = size;
                    try {
                        withQueryEngine(QueryEngine.BATCH, context, () -> {
                            least[shapeIndex][2 * sizeIndex] = least[shapeIndex][2 * sizeIndex + 1] = Long.MAX_VALUE;
                            final BatchMetrics metrics = BatchMetrics.create();
                            for (int execution = 0; execution < 10; execution++) {
                                metrics.attach();
                                final long consumer;
                                final long workerBytes;
                                long rows = 0;
                                try {
                                    final long consumerBefore = scope.getBean().getThreadAllocatedBytes(Thread.currentThread().threadId());
                                    final long workersBefore = zeroGcAllocatedBytes(scope.getBean(), workers);
                                    try (RecordCursor cursor = factories.getQuick(shapeIndex).getCursor(context)) {
                                        while (cursor.hasNext()) {
                                            rows++;
                                        }
                                    }
                                    consumer = scope.getBean().getThreadAllocatedBytes(Thread.currentThread().threadId()) - consumerBefore;
                                    workerBytes = zeroGcAllocatedBytes(scope.getBean(), workers) - workersBefore;
                                } finally {
                                    metrics.detach();
                                }
                                Assert.assertEquals(sql, expected, rows);
                                final long fresh = metrics.get(PlanAnalysis.Metric.FRESH_COLUMNS) + metrics.get(PlanAnalysis.Metric.FRESH_MAPPINGS);
                                Assert.assertEquals(sql, metrics.get(PlanAnalysis.Metric.HELD_PEAK_EXCESS), fresh);
                                Assert.assertEquals(sql, made[shapeIndex], metrics.get(PlanAnalysis.Metric.SPENT_BUFFERS));
                                made[shapeIndex] += fresh;
                                if (execution >= 3) {
                                    least[shapeIndex][2 * sizeIndex] = Math.min(least[shapeIndex][2 * sizeIndex], consumer);
                                    least[shapeIndex][2 * sizeIndex + 1] = Math.min(least[shapeIndex][2 * sizeIndex + 1], workerBytes);
                                }
                            }
                        });
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            }
        } finally {
            Misc.freeObjList(factories);
        }
        for (String table : new String[]{"l", "r", "rp", "wide"}) {
            engine.execute("DROP TABLE " + table, context);
        }
        for (int s = 0; s < shapes.length; s++) {
            final String message = shapes[s][2] + ": consumer " + least[s][0] + " then " + least[s][2] + ", workers " + least[s][1] + " then " + least[s][3];
            Assert.assertTrue(message, least[s][2] < least[s][0] + ZERO_GC_CONSUMER_SLACK);
            Assert.assertTrue(message, least[s][3] < least[s][1] + ZERO_GC_WORKER_SLACK);
        }
    }

    private static void assertSampleByLinearBuckets(CharSequence expected, CharSequence actual) {
        final String[] expLines = sortedBuckets(expected).split("\n", -1);
        final String[] actLines = sortedBuckets(actual).split("\n", -1);
        Assert.assertEquals("line count mismatch", expLines.length, actLines.length);
        TestUtils.assertEquals("header mismatch", expLines[0], actLines[0]);
        for (int i = 1; i < expLines.length - 1; i++) {
            if (expLines[i].equals(actLines[i])) {
                continue;
            }
            final String[] ec = expLines[i].split("\t", -1);
            final String[] ac = actLines[i].split("\t", -1);
            Assert.assertEquals("column count at line " + i, 4, ec.length);
            Assert.assertEquals("column count at line " + i, 4, ac.length);
            TestUtils.assertEquals("ts at line " + i, ec[0], ac[0]);
            TestUtils.assertEquals("a_long at line " + i, ec[1], ac[1]);
            TestUtils.assertEquals("sum(a_int) at line " + i, ec[2], ac[2]);
            if ("null".equals(ec[3]) || "null".equals(ac[3])) {
                TestUtils.assertEquals("avg(a_double) nullity at line " + i, ec[3], ac[3]);
            } else {
                final double ev = Double.parseDouble(ec[3]);
                final double av = Double.parseDouble(ac[3]);
                final double tol = Math.max(1e-9, Math.abs(ev) * 1e-9);
                Assert.assertEquals("avg(a_double) at line " + i + ": " + expLines[i] + " vs " + actLines[i], ev, av, tol);
            }
        }
    }

    private static long batchLookupReadLimit(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String master,
            long limit,
            int drivers
    ) throws Exception {
        if (!isExplicitRead()) {
            return limit;
        }
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final PlanAnalysis evidence = memoryFloorRows(factory, context, 0, new StringSink());
            Assert.assertNotNull(sql, evidence);
            if (evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) == 0) {
                return limit;
            }
            final boolean isParquet;
            try (TableReader reader = context.getCairoEngine().getReader(master)) {
                isParquet = reader.hasParquetPartitions();
            }
            return isParquet ? batchParquetReadLimit(context, master, limit, drivers) : explicitReadLimit(context.getCairoEngine(), master, limit, drivers);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static long batchParquetReadLimit(SqlExecutionContext context, String table, long limit, int rowGroups) throws SqlException {
        if (!isExplicitRead()) {
            return limit;
        }
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = context.getCairoEngine().select("SELECT max(parquetFileSize) FROM table_partitions('" + table + "')", context);
             RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            return limit + 8 * rowGroups * cursor.getRecord().getLong(0) / 5;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String[] computeAllTypesPayloadSortExpected(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String scanSql = "SELECT a_long, a_int, a_symbol, a_varchar, a_string, a_array, a_decimal64, a_decimal256, "
                + "a_uuid, a_long256, a_geoint, a_ipv4, a_char, a_boolean, a_binary, a_float, a_date, a_long128, a_byte FROM all_types";
        final List<String> formattedRows = new ArrayList<>();
        final LongList longs = new LongList();
        final IntList ints = new IntList();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(scanSql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata meta = factory.getMetadata();
            final Record rec = cursor.getRecord();
            final StringSink row = new StringSink();
            final int arrayColType = meta.getColumnType(5);
            while (cursor.hasNext()) {
                row.clear();
                final long l = rec.getLong(0);
                final int iv = rec.getInt(1);
                longs.add(l);
                ints.add(iv);
                // 0: a_long
                row.put(l).put('\t');
                // 1: a_int
                row.put(iv).put('\t');
                // 2: a_symbol::STRING::SYMBOL s
                final CharSequence sym = rec.getSymA(2);
                if (sym != null) {
                    row.put(sym);
                }
                row.put('\t');
                // 3: a_varchar || 'x' v
                final Utf8Sequence vc = rec.getVarcharA(3);
                if (vc != null) {
                    row.put(vc);
                }
                row.put("x\t");
                // 4: a_string || 'y' st
                final CharSequence st = rec.getStrA(4);
                if (st != null) {
                    row.put(st);
                }
                row.put("y\t");
                // 5: a_array
                CursorPrinter.printColumn(rec, meta, 5, row);
                row.put('\t');
                // 6: dim_length(a_array, 1) dl
                final ArrayView arr = rec.getArray(5, arrayColType);
                if (arr.isNull()) {
                    row.put("null");
                } else {
                    row.put(arr.getDimLen(0));
                }
                row.put('\t');
                // 7: a_decimal64 + 1 d
                final long dec64 = rec.getDecimal64(6);
                if (dec64 != Decimals.DECIMAL64_NULL) {
                    row.put(BigDecimal.valueOf(dec64, 4).add(BigDecimal.ONE).toPlainString());
                }
                row.put('\t');
                // 8..13: a_decimal256, a_uuid::STRING u, a_long256, a_geoint, a_ipv4, a_char
                for (int c = 7; c <= 12; c++) {
                    CursorPrinter.printColumn(rec, meta, c, row);
                    row.put('\t');
                }
                // 14: NOT a_boolean b
                row.put(!rec.getBool(13)).put('\t');
                // 15: a_binary
                CursorPrinter.printColumn(rec, meta, 14, row);
                row.put('\t');
                // 16: a_float * 2 f
                final float f = rec.getFloat(15);
                if (Numbers.isFinite(f)) {
                    row.put(f * 2.0f);
                } else {
                    row.put("null");
                }
                row.put('\t');
                // 17: a_date + 1 dt (TIMESTAMP_MICRO via DATE -> TIMESTAMP widening)
                final long dt = rec.getDate(16);
                if (dt != Numbers.LONG_NULL) {
                    MicrosTimestampDriver.INSTANCE.append(row, MicrosTimestampDriver.INSTANCE.fromDate(dt) + 1L);
                }
                row.put('\t');
                // 18: a_long128
                CursorPrinter.printColumn(rec, meta, 17, row);
                row.put('\t');
                // 19: a_byte + 1 by (INT)
                row.put((int) rec.getByte(18) + 1).put('\n');
                formattedRows.add(row.toString());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final int n = formattedRows.size();
        final String header = "a_long\ta_int\ts\tv\tst\ta_array\tdl\td\ta_decimal256\tu\ta_long256\ta_geoint\ta_ipv4\ta_char\tb\ta_binary\tf\tdt\ta_long128\tby\n";
        final String[] result = new String[5];

        // 0: ORDER BY a_long, a_int
        final Integer[] byLongInt = new Integer[n];
        for (int i = 0; i < n; i++) {
            byLongInt[i] = i;
        }
        Arrays.sort(byLongInt, (a, b) -> {
            int cmp = Long.compare(longs.getQuick(a), longs.getQuick(b));
            if (cmp != 0) {
                return cmp;
            }
            cmp = Integer.compare(ints.getQuick(a), ints.getQuick(b));
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put(header);
        for (int idx : byLongInt) {
            sink.put(formattedRows.get(idx));
        }
        result[0] = sink.toString();

        // 1: ORDER BY a_long DESC LIMIT 1, -1
        final long[] longArr = new long[n];
        for (int i = 0; i < n; i++) {
            longArr[i] = longs.getQuick(i);
        }
        final int[] byLongDesc = sortedIndicesByLong(longArr, true);
        sink.clear();
        sink.put(header);
        for (int i = 1; i < n - 1; i++) {
            sink.put(formattedRows.get(byLongDesc[i]));
        }
        result[1] = sink.toString();

        // 2: ORDER BY a_long LIMIT 25
        final int[] byLongAsc = sortedIndicesByLong(longArr, false);
        sink.clear();
        sink.put(header);
        for (int i = 0; i < Math.min(25, n); i++) {
            sink.put(formattedRows.get(byLongAsc[i]));
        }
        result[2] = sink.toString();

        // 3: ORDER BY a_int DESC LIMIT -25
        final Integer[] byIntDesc = new Integer[n];
        for (int i = 0; i < n; i++) {
            byIntDesc[i] = i;
        }
        Arrays.sort(byIntDesc, (a, b) -> {
            final int cmp = Integer.compare(ints.getQuick(b), ints.getQuick(a));
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        sink.clear();
        sink.put(header);
        for (int i = Math.max(0, n - 25); i < n; i++) {
            sink.put(formattedRows.get(byIntDesc[i]));
        }
        result[3] = sink.toString();

        // 4: WHERE a_int > 0 ORDER BY a_long LIMIT 3, 40
        final IntList posIdx = new IntList();
        for (int idx : byLongAsc) {
            final int iv = ints.getQuick(idx);
            if (iv != Numbers.INT_NULL && iv > 0) {
                posIdx.add(idx);
            }
        }
        sink.clear();
        sink.put(header);
        for (int i = 3, hi = Math.min(40, posIdx.size()); i < hi; i++) {
            sink.put(formattedRows.get(posIdx.getQuick(i)));
        }
        result[4] = sink.toString();
        return result;
    }

    private static String computeLatestOnR(
            List<long[]> tsList,
            List<String> symList,
            List<String> valList,
            Set<String> allowedSyms,
            boolean filterV,
            String minVal
    ) {
        final HashMap<String, Integer> latestBySym = new HashMap<>();
        for (int i = 0, n = tsList.size(); i < n; i++) {
            final String sym = symList.get(i);
            if (allowedSyms != null && !allowedSyms.contains(sym)) {
                continue;
            }
            if (filterV) {
                final String val = valList.get(i);
                if (minVal == null || val == null || val.compareTo(minVal) <= 0) {
                    continue;
                }
            }
            latestBySym.put(sym, i);
        }
        final int[] winners = new int[latestBySym.size()];
        int w = 0;
        for (int idx : latestBySym.values()) {
            winners[w++] = idx;
        }
        Arrays.sort(winners);
        final StringSink sink = new StringSink();
        sink.put("ts\ts\tv\n");
        for (int idx : winners) {
            appendTimestamp(sink, tsList.get(idx)[0]);
            sink.put('\t').put(symList.get(idx)).put('\t');
            final String val = valList.get(idx);
            if (val != null) {
                sink.put(val);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String computeUnnestRpadExpected(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink out = new StringSink();
        out.put("id\tp\n");
        final StringSink valSink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT id, arr FROM a", context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final int arrType = factory.getMetadata().getColumnType(1);
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final long id = rec.getLong(0);
                final ArrayView arr = rec.getArray(1, arrType);
                if (!arr.isNull()) {
                    for (int i = 0, n = arr.getDimLen(0); i < n; i++) {
                        final double d = arr.getDouble(i);
                        out.put(id).put('\t');
                        if (Numbers.isFinite(d)) {
                            valSink.clear();
                            valSink.put(d);
                            appendRpad(out, valSink, 256, 'p');
                        }
                        out.put('\n');
                    }
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return sortedRows(out);
    }

    private static String[] expectedAddedColumnsShapes(
            String[][] rows,
            int[] asc,
            int[] desc,
            boolean isNConvertedToVarchar
    ) {
        final String[] expected = new String[3];
        final StringSink s0 = new StringSink();
        s0.put("id\tb\tc\ti\tn\tu\tl\ts\tv\tst\ta\n");
        for (int idx : asc) {
            final String[] r = rows[idx];
            s0.put(r[0]).put('\t')
                    .put(r[2]).put('\t')
                    .put(r[3]).put('\t')
                    .put(r[4]).put('\t')
                    .put(isNConvertedToVarchar && "null".equals(r[5]) ? "" : r[5]).put('\t')
                    .put(r[6]).put('\t')
                    .put(r[7]).put('\t')
                    .put(r[8]).put('\t')
                    .put(r[9]).put('\t')
                    .put(r[10]).put('\t')
                    .put(r[11]).put('\n');
        }
        expected[0] = s0.toString();

        final StringSink s1 = new StringSink();
        s1.put("id\tn\tv\ts\n");
        for (int i = 1; i < asc.length - 1; i++) {
            final String[] r = rows[asc[i]];
            s1.put(r[0]).put('\t')
                    .put(isNConvertedToVarchar && "null".equals(r[5]) ? "" : r[5]).put('\t')
                    .put(r[9]).put('\t')
                    .put(r[8]).put('\n');
        }
        expected[1] = s1.toString();

        final StringSink s2 = new StringSink();
        s2.put("id\ti\tst\n");
        for (int i = 0; i < 25; i++) {
            final String[] r = rows[desc[i]];
            s2.put(r[0]).put('\t').put(r[4]).put('\t').put(r[10]).put('\n');
        }
        expected[2] = s2.toString();
        return expected;
    }

    private static String[] expectedAsofPayloadQueries(TemporalPayloadsModel model, String[] seV) {
        final String[] out = new String[12];
        final int mn = model.mCount;
        final int sn = model.sCount;

        // Build even-then-odd ts-sorted view of s for queries 6, 7, 8
        final Integer[] eoOrder = new Integer[sn];
        int eoPos = 0;
        for (int j = 0; j < sn; j++) {
            if (model.sId[j] % 2 == 0) {
                eoOrder[eoPos++] = j;
            }
        }
        for (int j = 0; j < sn; j++) {
            if (model.sId[j] % 2 != 0) {
                eoOrder[eoPos++] = j;
            }
        }
        Arrays.sort(eoOrder, (a, b) -> Long.compare(model.sTs[a], model.sTs[b]));
        final int[] eoIdx = new int[sn];
        for (int j = 0; j < sn; j++) {
            eoIdx[j] = eoOrder[j];
        }

        // a0: SELECT m.id, s.* FROM m ASOF JOIN s ON (k) WHERE s.id IS NULL OR s.id > 0
        final StringSink sink = new StringSink();
        sink.put("id\tid1\tk\tn\tv\tst\td\tl256\tu\tip\tg\tc\tdc\tdw\ta\tbin\tsy\tts\tlate\n");
        {
            final HashMap<String, Integer> latest = new HashMap<>();
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] <= model.mTs[i]) {
                    latest.put(model.sK[s], s);
                    s++;
                }
                final Integer m = latest.get(model.mK[i]);
                sink.put(model.mId[i]).put('\t').put(m == null ? model.sNullRow : model.sFullRow[m]).put('\n');
            }
        }
        out[0] = sink.toString();

        // a1: SELECT m.id, s.id, s.v, s.u FROM m ASOF JOIN s WHERE s.id IS NULL OR s.id > 0
        sink.clear();
        sink.put("id\tid1\tv\tu\n");
        {
            int s = -1;
            for (int i = 0; i < mn; i++) {
                while (s + 1 < sn && model.sTs[s + 1] <= model.mTs[i]) {
                    s++;
                }
                sink.put(model.mId[i]).put('\t');
                if (s < 0) {
                    sink.put("null\t\t\n");
                } else {
                    sink.put(model.sId[s]).put('\t').put(model.sCells[s][3]).put('\t').put(model.sCells[s][7]).put('\n');
                }
            }
        }
        out[1] = sink.toString();

        // a2: SELECT m.id, s.id, s.v, s.bin FROM m ASOF JOIN s ON (n) TOLERANCE 10s WHERE s.id IS NULL OR s.id > 0
        sink.clear();
        sink.put("id\tid1\tv\tbin\n");
        {
            final int[] latest = new int[2_500];
            Arrays.fill(latest, -1);
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] <= model.mTs[i]) {
                    latest[model.sN[s]] = s;
                    s++;
                }
                int match = latest[model.mN[i]];
                if (match >= 0 && model.mTs[i] - model.sTs[match] > 10_000_000L) {
                    match = -1;
                }
                sink.put(model.mId[i]).put('\t');
                if (match < 0) {
                    sink.put("null\t\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\t').put(model.sCells[match][14]).put('\n');
                }
            }
        }
        out[2] = sink.toString();

        // a3: SELECT m.id, s.id, s.st, s.ip FROM m LT JOIN s ON (n) TOLERANCE 20s WHERE s.id IS NULL OR s.id <> m.id
        sink.clear();
        sink.put("id\tid1\tst\tip\n");
        {
            final int[] latest = new int[2_500];
            Arrays.fill(latest, -1);
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] < model.mTs[i]) {
                    latest[model.sN[s]] = s;
                    s++;
                }
                int match = latest[model.mN[i]];
                if (match >= 0 && model.mTs[i] - model.sTs[match] > 20_000_000L) {
                    match = -1;
                }
                if (match >= 0 && model.sId[match] == model.mId[i]) {
                    continue;
                }
                sink.put(model.mId[i]).put('\t');
                if (match < 0) {
                    sink.put("null\t\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][4]).put('\t').put(model.sCells[match][8]).put('\n');
                }
            }
        }
        out[3] = sink.toString();

        // a4: SELECT m.id, s.id, s.late FROM m ASOF JOIN (s WHERE k <> 'b') s ON (k) TOLERANCE 5s WHERE s.id IS NULL OR s.id > 0
        sink.clear();
        sink.put("id\tid1\tlate\n");
        {
            final HashMap<String, Integer> latest = new HashMap<>();
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] <= model.mTs[i]) {
                    if (!"b".equals(model.sK[s])) {
                        latest.put(model.sK[s], s);
                    }
                    s++;
                }
                Integer match = latest.get(model.mK[i]);
                if (match != null && model.mTs[i] - model.sTs[match] > 5_000_000L) {
                    match = null;
                }
                sink.put(model.mId[i]).put('\t');
                if (match == null) {
                    sink.put("null\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][17]).put('\n');
                }
            }
        }
        out[4] = sink.toString();

        // a5: SELECT m.id, m.k, m.sy, s.id FROM m ASOF JOIN s ON m.k = s.k AND m.sy = s.k WHERE s.id IS NULL OR s.id > 0
        sink.clear();
        sink.put("id\tk\tsy\tid1\n");
        {
            final HashMap<String, Integer> latest = new HashMap<>();
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] <= model.mTs[i]) {
                    latest.put(model.sK[s], s);
                    s++;
                }
                final Integer match = Objects.equals(model.mK[i], model.mSy[i]) ? latest.get(model.mK[i]) : null;
                sink.put(model.mId[i]).put('\t').put(model.mCells[i][1]).put('\t').put(model.mCells[i][15]).put('\t');
                if (match == null) {
                    sink.put("null\n");
                } else {
                    sink.put(model.sId[match]).put('\n');
                }
            }
        }
        out[5] = sink.toString();

        // a6: m ASOF JOIN sEvenOdd ON (k) -> id, id1, v, a
        sink.clear();
        sink.put("id\tid1\tv\ta\n");
        {
            final HashMap<String, Integer> latest = new HashMap<>();
            int p = 0;
            for (int i = 0; i < mn; i++) {
                while (p < sn && model.sTs[eoIdx[p]] <= model.mTs[i]) {
                    final int s = eoIdx[p++];
                    latest.put(model.sK[s], s);
                }
                final Integer match = latest.get(model.mK[i]);
                sink.put(model.mId[i]).put('\t');
                if (match == null) {
                    sink.put("null\t\tnull\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\t').put(model.sCells[match][13]).put('\n');
                }
            }
        }
        out[6] = sink.toString();

        // a7: m ASOF JOIN sEvenOdd (keyless) -> id, id1, v
        sink.clear();
        sink.put("id\tid1\tv\n");
        {
            int p = -1;
            for (int i = 0; i < mn; i++) {
                while (p + 1 < sn && model.sTs[eoIdx[p + 1]] <= model.mTs[i]) {
                    p++;
                }
                sink.put(model.mId[i]).put('\t');
                if (p < 0) {
                    sink.put("null\t\n");
                } else {
                    final int match = eoIdx[p];
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\n');
                }
            }
        }
        out[7] = sink.toString();

        // a8: m ASOF JOIN sEvenOdd ON (n) TOLERANCE 10s -> id, id1, v, g
        sink.clear();
        sink.put("id\tid1\tv\tg\n");
        {
            final int[] latest = new int[2_500];
            Arrays.fill(latest, -1);
            int p = 0;
            for (int i = 0; i < mn; i++) {
                while (p < sn && model.sTs[eoIdx[p]] <= model.mTs[i]) {
                    final int s = eoIdx[p++];
                    latest[model.sN[s]] = s;
                }
                int match = latest[model.mN[i]];
                if (match >= 0 && model.mTs[i] - model.sTs[match] > 10_000_000L) {
                    match = -1;
                }
                sink.put(model.mId[i]).put('\t');
                if (match < 0) {
                    sink.put("null\t\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\t').put(model.sCells[match][9]).put('\n');
                }
            }
        }
        out[8] = sink.toString();

        // a9: m ASOF JOIN (SELECT * FROM s LIMIT 7_000) s ON (k) -> id, id1, v, a
        sink.clear();
        sink.put("id\tid1\tv\ta\n");
        {
            final HashMap<String, Integer> latest = new HashMap<>();
            int s = 0;
            for (int i = 0; i < mn; i++) {
                while (s < sn && model.sTs[s] <= model.mTs[i]) {
                    latest.put(model.sK[s], s);
                    s++;
                }
                final Integer match = latest.get(model.mK[i]);
                sink.put(model.mId[i]).put('\t');
                if (match == null) {
                    sink.put("null\t\tnull\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\t').put(model.sCells[match][13]).put('\n');
                }
            }
        }
        out[9] = sink.toString();

        // a10 & a11: me ASOF JOIN se ON (n) TOLERANCE 10s
        sink.clear();
        sink.put("id\tid1\tv\n");
        for (int x = 1; x <= seV.length; x++) {
            sink.put(x).put('\t');
            if (x <= 5) {
                sink.put("null\t\n");
            } else {
                sink.put(x - 5).put('\t');
                final String v = seV[x - 6];
                if (v != null) {
                    sink.put(v);
                }
                sink.put('\n');
            }
        }
        out[10] = sink.toString();
        out[11] = out[10];
        return out;
    }

    private static BlockJoinExpected expectedBlockJoinBatchesShape(int shapeIdx) {
        final StringSink sink = new StringSink();
        sink.put("x\ty\n");
        long joined = 0;
        long unmatched = 0;
        switch (shapeIdx) {
            case 0, 1, 4, 6 -> {
                for (int x = 1; x <= 1_000; x++) {
                    final int lim = x % 7;
                    if (lim == 0) {
                        sink.put(x).put("\tnull\n");
                        joined++;
                    } else {
                        for (int y = 1; y <= 1_000; y++) {
                            if (y % 100 < lim) {
                                sink.put(x).put('\t').put(y).put('\n');
                                joined++;
                            }
                        }
                    }
                }
            }
            case 2 -> {
                final boolean[] rMatched = new boolean[1_001];
                for (int x = 1; x <= 1_000; x++) {
                    final int lim = x % 7 - 3;
                    if (lim <= 0) {
                        sink.put(x).put("\tnull\n");
                        joined++;
                    } else {
                        for (int y = 1; y <= 1_000; y++) {
                            if (y % 100 < lim) {
                                rMatched[y] = true;
                                sink.put(x).put('\t').put(y).put('\n');
                                joined++;
                            }
                        }
                    }
                }
                for (int y = 1; y <= 1_000; y++) {
                    if (!rMatched[y]) {
                        sink.put("null\t").put(y).put('\n');
                        unmatched++;
                    }
                }
            }
            case 3 -> {
                for (int x = 1; x <= 1_000; x++) {
                    for (int y = 1; y <= 3; y++) {
                        sink.put(x).put('\t').put(y).put('\n');
                        joined++;
                    }
                }
            }
            case 5 -> {
                for (int x = 1; x <= 1_000; x++) {
                    final int lim = x % 3;
                    if (lim == 0) {
                        sink.put(x).put("\tnull\n");
                        joined++;
                    } else {
                        for (int y = 1; y <= 10_000; y++) {
                            if (y % 1_000 < lim) {
                                sink.put(x).put('\t').put(y).put('\n');
                                joined++;
                            }
                        }
                    }
                }
            }
            default -> throw new IllegalArgumentException("shape " + shapeIdx);
        }
        return new BlockJoinExpected(sortedRows(sink), joined, unmatched);
    }

    private static String expectedBlockJoinEachInputShape(int shapeIdx) {
        final StringSink sink = new StringSink();
        sink.put("x\ty\n");
        switch (shapeIdx) {
            case 0, 1, 4 -> {
                return expectedBlockJoinBatchesShape(5).sortedRows;
            }
            case 2 -> {
                final boolean[] wMatched = new boolean[10_001];
                for (int x = 1; x <= 1_000; x++) {
                    final int lim = x % 3 - 1;
                    if (lim <= 0) {
                        sink.put(x).put("\tnull\n");
                    } else {
                        for (int y = 1; y <= 10_000; y++) {
                            if (y % 1_000 < lim) {
                                wMatched[y] = true;
                                sink.put(x).put('\t').put(y).put('\n');
                            }
                        }
                    }
                }
                for (int y = 1; y <= 10_000; y++) {
                    if (!wMatched[y]) {
                        sink.put("null\t").put(y).put('\n');
                    }
                }
            }
            case 3 -> {
                for (int x = 1; x <= 3; x++) {
                    for (int y = 1; y <= 10_000; y++) {
                        sink.put(x).put('\t').put(y).put('\n');
                    }
                }
            }
            case 5 -> {
                return expectedBlockJoinBatchesShape(0).sortedRows;
            }
            case 6 -> {
                for (int x = 1; x <= 1_000; x++) {
                    final int lim = x % 7;
                    sink.put(x).put("\t0\n");
                    if (lim > 0) {
                        for (int y = 1; y <= 1_000; y++) {
                            if (y % 100 < lim) {
                                sink.put(x).put('\t').put(y).put('\n');
                            }
                        }
                    }
                }
            }
            default -> throw new IllegalArgumentException("shape " + shapeIdx);
        }
        return sortedRows(sink);
    }

    private static String expectedBlockJoinWide() {
        final StringSink sink = new StringSink();
        sink.put("x\ty\tv\n");
        for (int x = 1; x <= 20; x++) {
            final int lim = x % 17 - 12;
            if (lim <= 0) {
                sink.put(x).put("\tnull\t\n");
            } else {
                for (int y = 1; y <= 14_000; y++) {
                    if (y % 13 < lim) {
                        sink.put(x).put('\t').put(y).put('\t');
                        appendRpad(sink, Integer.toString(y), 512, '.');
                        sink.put('\n');
                    }
                }
            }
        }
        return sortedRows(sink);
    }

    private static String expectedBufferOwnerShape(int shapeIdx) {
        final int n = 24_000;
        final String[] vByMod = new String[7];
        for (int m = 0; m < 7; m++) {
            vByMod[m] = rpad(Integer.toString(m), 24, '.');
        }
        final StringSink sink = new StringSink();
        switch (shapeIdx) {
            case 0 -> {
                sink.put("x\tv\n");
                for (int x = 1; x <= n; x++) {
                    sink.put(x).put('\t').put(vByMod[x % 7]).put('\n');
                }
            }
            case 1 -> {
                sink.put("x\tv\n");
                for (int x = n; x >= 1; x--) {
                    sink.put(x).put('\t').put(vByMod[x % 7]).put('\n');
                }
            }
            case 2 -> {
                sink.put("x\tv\n");
                for (int m = 0; m < 7; m++) {
                    int x = m == 0 ? 7 : m;
                    for (; x <= n; x += 7) {
                        sink.put(x).put('\t').put(vByMod[m]).put('\n');
                    }
                }
            }
            case 3 -> {
                sink.put("x\tv\n");
                for (int x = n; x > n - 100; x--) {
                    sink.put(x).put('\t').put(vByMod[x % 7]).put('\n');
                }
            }
            case 4 -> {
                sink.put("x\tv\tr\n");
                final long[] cnt = new long[7];
                for (int x = 1; x <= n; x++) {
                    final int m = x % 7;
                    sink.put(x).put('\t').put(vByMod[m]).put('\t').put(++cnt[m]).put('\n');
                }
            }
            case 5 -> {
                sink.put("x\tv\ts\n");
                final double[] sum = new double[7];
                for (int x = 1; x <= n; x++) {
                    sum[x % 7] += x;
                }
                for (int x = 1; x <= n; x++) {
                    final int m = x % 7;
                    sink.put(x).put('\t').put(vByMod[m]).put('\t').put(sum[m]).put('\n');
                }
            }
            case 6 -> {
                sink.put("x\tv\tr\n");
                final long[] total = new long[7];
                for (int x = 1; x <= n; x++) {
                    total[x % 7]++;
                }
                final long[] seen = new long[7];
                for (int x = 1; x <= n; x++) {
                    final int m = x % 7;
                    sink.put(x).put('\t').put(vByMod[m]).put('\t').put(total[m] - seen[m]++).put('\n');
                }
            }
            default -> throw new IllegalArgumentException("shape " + shapeIdx);
        }
        return sink.toString();
    }

    private static String expectedFollowingRows(int rowCount, long factor) throws NumericException {
        final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
        final double[] v = new double[rowCount];
        final long[] l = new long[rowCount];
        final HashMap<String, IntList> parts = new HashMap<>();
        final String[] pNames = new String[rowCount];
        final int[] posInPart = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            final int x = i + 1;
            final String p = x % 1_000 == 0 ? "single" + x : x % 1_400 == 1 ? "few" : "k" + (x % 5);
            pNames[i] = p;
            final IntList list = parts.computeIfAbsent(p, ignored -> new IntList());
            posInPart[i] = list.size();
            list.add(i);
            v[i] = x % 7 == 0 ? Double.NaN : (double) (x % 13 - 6);
            l[i] = x % 11 == 0 ? Numbers.LONG_NULL : (long) (x % 17 - 8);
        }
        final StringSink sink = new StringSink();
        sink.put("ts\ts\tl\tm\n");
        for (int i = 0; i < rowCount; i++) {
            appendTimestamp(sink, baseTs + i * 60_000_000L);
            sink.put('\t');
            final IntList part = parts.get(pNames[i]);
            final int pos = posInPart[i];
            final int lo = Math.max(0, pos - 3);
            final int hi = Math.min(part.size() - 1, pos + 40);
            double sum = 0.0;
            boolean hasSum = false;
            for (int j = lo; j <= hi; j++) {
                final double vj = v[part.getQuick(j)];
                if (Numbers.isFinite(vj)) {
                    sum += vj * factor;
                    hasSum = true;
                }
            }
            appendDouble(sink, hasSum ? sum : Double.NaN);
            sink.put('\t').put(l[part.getQuick(hi)]).put('\t');
            double minV = Double.POSITIVE_INFINITY;
            boolean hasMin = false;
            for (int j = i, end = Math.min(rowCount - 1, i + 50); j <= end; j++) {
                if (Numbers.isFinite(v[j])) {
                    if (!hasMin || v[j] < minV) {
                        minV = v[j];
                        hasMin = true;
                    }
                }
            }
            appendDouble(sink, hasMin ? minV : Double.NaN);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedFullCacheShape(int shapeIdx) {
        final StringSink sink = new StringSink();
        if (shapeIdx == 8) {
            sink.put("offset\tc\ts\n");
            for (int offSec : new int[]{-5, 0}) {
                long c = 0;
                long s = 0;
                for (int x = 1; x <= 10_000; x++) {
                    final int k = fullCacheMasterKey(x);
                    final long match = fullCacheMatch(10L * x - 5 + offSec, k, false, false, -1);
                    if (match > 0) {
                        c++;
                        s += match;
                    }
                }
                sink.put(offSec * 1_000_000L).put('\t').put(c).put('\t').put(s).put('\n');
            }
            return sink.toString();
        }
        if (shapeIdx == 7 || shapeIdx == 9) {
            sink.put("id\toffset\tid1\n");
            final int[] offs = shapeIdx == 7 ? new int[]{-5, 0, 5} : new int[]{0, 5};
            final boolean filterMod3 = shapeIdx == 9;
            for (int x = 1; x <= 10_000; x++) {
                final int k = fullCacheMasterKey(x);
                for (int offSec : offs) {
                    final long match = fullCacheMatch(10L * x - 5 + offSec, k, false, filterMod3, -1);
                    sink.put(x).put('\t').put(offSec * 1_000_000L).put('\t');
                    if (match > 0) {
                        sink.put(match);
                    } else {
                        sink.put("null");
                    }
                    sink.put('\n');
                }
            }
            return sink.toString();
        }
        sink.put("id\tid1\n");
        final boolean isLt = shapeIdx == 1 || shapeIdx == 3;
        final boolean filterMod3 = shapeIdx == 5;
        final long tolSec = shapeIdx == 2 ? 1_800L : -1L;
        for (int x = 1; x <= 10_000; x++) {
            final long targetSec = 10L * x - 5;
            final long match;
            if (shapeIdx == 6) {
                match = Math.min(100_000L, targetSec + 1);
            } else {
                match = fullCacheMatch(targetSec, fullCacheMasterKey(x), isLt, filterMod3, tolSec);
            }
            sink.put(x).put('\t');
            if (match > 0) {
                sink.put(match);
            } else {
                sink.put("null");
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String[] expectedHorizonPayloadQueries(TemporalPayloadsModel model) {
        final String[] out = new String[8];
        final int mn = model.mCount;
        final int sn = model.sCount;
        final StringSink sink = new StringSink();

        // Precompute binary-search helper over sTs (sTs is sorted ascending)
        // h0: SELECT m.id, h.offset, s.* FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) LIST (-20s, 0s, 15s) AS h
        sink.put("id\toffset\tid1\tk\tn\tv\tst\td\tl256\tu\tip\tg\tc\tdc\tdw\ta\tbin\tsy\tts\tlate\n");
        final long[] off0 = {-20_000_000L, 0L, 15_000_000L};
        for (int i = 0; i < mn; i++) {
            for (long off : off0) {
                final int match = horizonFindByK(model, model.mTs[i] + off, model.mK[i]);
                sink.put(model.mId[i]).put('\t').put(off).put('\t')
                        .put(match < 0 ? model.sNullRow : model.sFullRow[match]).put('\n');
            }
        }
        out[0] = sink.toString();

        // h1: SELECT m.id, h.offset, s.id, s.v, s.a, s.late FROM (m WHERE id > 0) m HORIZON JOIN s RANGE FROM -30s TO 30s STEP 10s AS h
        sink.clear();
        sink.put("id\toffset\tid1\tv\ta\tlate\n");
        for (int i = 0; i < mn; i++) {
            for (int step = -30; step <= 30; step += 10) {
                final long off = step * 1_000_000L;
                final int match = upperBound(model.sTs, model.mTs[i] + off) - 1;
                sink.put(model.mId[i]).put('\t').put(off).put('\t');
                if (match < 0) {
                    sink.put("null\t\tnull\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t')
                            .put(model.sCells[match][3]).put('\t')
                            .put(model.sCells[match][13]).put('\t')
                            .put(model.sCells[match][17]).put('\n');
                }
            }
        }
        out[1] = sink.toString();

        // h2: SELECT m.id, h.offset, s.id, s.v FROM (m WHERE id > 0) m HORIZON JOIN s ON (n) LIST (-1m, 0s) AS h
        sink.clear();
        sink.put("id\toffset\tid1\tv\n");
        final long[] off2 = {-60_000_000L, 0L};
        for (int i = 0; i < mn; i++) {
            for (long off : off2) {
                final int match = horizonFindByN(model, model.mTs[i] + off, model.mN[i], false);
                sink.put(model.mId[i]).put('\t').put(off).put('\t');
                if (match < 0) {
                    sink.put("null\t\n");
                } else {
                    sink.put(model.sId[match]).put('\t').put(model.sCells[match][3]).put('\n');
                }
            }
        }
        out[2] = sink.toString();

        // h3: two slaves: s ON (k), f=(s WHERE id % 3 = 0) ON (n), LIST (-15s, 0s, 45s)
        sink.clear();
        sink.put("id\toffset\tv\tv1\tid1\n");
        final long[] off3 = {-15_000_000L, 0L, 45_000_000L};
        for (int i = 0; i < mn; i++) {
            for (long off : off3) {
                final long target = model.mTs[i] + off;
                final int ms = horizonFindByK(model, target, model.mK[i]);
                final int mf = horizonFindByN(model, target, model.mN[i], true);
                sink.put(model.mId[i]).put('\t').put(off).put('\t')
                        .put(ms < 0 ? "" : model.sCells[ms][3]).put('\t')
                        .put(mf < 0 ? "" : model.sCells[mf][3]).put('\t');
                if (mf < 0) {
                    sink.put("null\n");
                } else {
                    sink.put(model.sId[mf]).put('\n');
                }
            }
        }
        out[3] = sink.toString();

        // h4: GROUP BY h.offset ORDER BY h.offset
        sink.clear();
        sink.put("offset\tc\td\ti\n");
        final long[] off4 = {-5_000_000L, 5_000_000L};
        for (long off : off4) {
            long c = 0;
            double maxD = Double.NEGATIVE_INFINITY;
            boolean hasD = false;
            int minId = Integer.MAX_VALUE;
            boolean hasId = false;
            for (int i = 0; i < mn; i++) {
                final int ms = horizonFindByK(model, model.mTs[i] + off, model.mK[i]);
                c++;
                if (ms >= 0) {
                    if (Numbers.isFinite(model.sD[ms]) && (!hasD || model.sD[ms] > maxD)) {
                        maxD = model.sD[ms];
                        hasD = true;
                    }
                    if (!hasId || model.sId[ms] < minId) {
                        minId = model.sId[ms];
                        hasId = true;
                    }
                }
            }
            sink.put(off).put('\t').put(c).put('\t');
            appendDouble(sink, hasD ? maxD : Double.NaN);
            sink.put('\t').put(hasId ? minId : Numbers.INT_NULL).put('\n');
        }
        out[4] = sink.toString();

        // h5: GROUP BY m.k, h.offset ORDER BY m.k, h.offset
        sink.clear();
        sink.put("k\toffset\tc\td\ti\n");
        final String[] keyOrder = {null, "a", "b", "c"};
        for (String key : keyOrder) {
            for (long off : off4) {
                long c = 0;
                double maxD = Double.NEGATIVE_INFINITY;
                boolean hasD = false;
                int minId = Integer.MAX_VALUE;
                boolean hasId = false;
                for (int i = 0; i < mn; i++) {
                    if (!Objects.equals(model.mK[i], key)) {
                        continue;
                    }
                    final int ms = horizonFindByK(model, model.mTs[i] + off, key);
                    c++;
                    if (ms >= 0) {
                        if (Numbers.isFinite(model.sD[ms]) && (!hasD || model.sD[ms] > maxD)) {
                            maxD = model.sD[ms];
                            hasD = true;
                        }
                        if (!hasId || model.sId[ms] < minId) {
                            minId = model.sId[ms];
                            hasId = true;
                        }
                    }
                }
                if (c > 0) {
                    if (key != null) {
                        sink.put(key);
                    }
                    sink.put('\t').put(off).put('\t').put(c).put('\t');
                    appendDouble(sink, hasD ? maxD : Double.NaN);
                    sink.put('\t').put(hasId ? minId : Numbers.INT_NULL).put('\n');
                }
            }
        }
        out[5] = sink.toString();

        // h6: ON m.k = s.k AND m.sy = s.k LIST (0s, 2s)
        sink.clear();
        sink.put("id\tk\tsy\toffset\tid1\n");
        final long[] off6 = {0L, 2_000_000L};
        for (int i = 0; i < mn; i++) {
            final boolean keysEqual = Objects.equals(model.mK[i], model.mSy[i]);
            for (long off : off6) {
                final int ms = keysEqual ? horizonFindByK(model, model.mTs[i] + off, model.mK[i]) : -1;
                sink.put(model.mId[i]).put('\t').put(model.mCells[i][1]).put('\t').put(model.mCells[i][15]).put('\t').put(off).put('\t');
                if (ms < 0) {
                    sink.put("null\n");
                } else {
                    sink.put(model.sId[ms]).put('\n');
                }
            }
        }
        out[6] = sink.toString();

        // h7: RANGE FROM -30m TO 30m STEP 10m
        sink.clear();
        sink.put("id\toffset\tid1\tv\n");
        for (int i = 0; i < mn; i++) {
            for (int min = -30; min <= 30; min += 10) {
                final long off = min * 60_000_000L;
                final int ms = horizonFindByK(model, model.mTs[i] + off, model.mK[i]);
                sink.put(model.mId[i]).put('\t').put(off).put('\t');
                if (ms < 0) {
                    sink.put("null\t\n");
                } else {
                    sink.put(model.sId[ms]).put('\t').put(model.sCells[ms][3]).put('\n');
                }
            }
        }
        out[7] = sink.toString();
        return out;
    }

    private static String expectedLookupAsof(boolean withTolerance1d, boolean descById) {
        final StringSink sink = new StringSink();
        sink.put("id\ts\n");
        final int start = descById ? 20_000 : 1;
        final int step = descById ? -1 : 1;
        for (int i = 0, x = start; i < 20_000; i++, x += step) {
            final int k = lookupLeftKey(x);
            sink.put(x).put('\t');
            if (k >= 1 && (!withTolerance1d || x <= k)) {
                appendRpad(sink, Integer.toString(k), 100 + k % 100, 's');
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String[] expectedLookupHorizonShapes() {
        final StringSink s0 = new StringSink();
        s0.put("id\toffset\ts\n");
        final StringSink s1 = new StringSink();
        s1.put("id\toffset\ts\n");
        final StringSink val = new StringSink();
        for (int x = 1; x <= 20_000; x++) {
            final int k = lookupLeftKey(x);
            val.clear();
            if (k >= 1) {
                appendRpad(val, Integer.toString(k), 100 + k % 100, 's');
            }
            s0.put(x).put("\t-1000000\t").put(val).put('\n');
            s0.put(x).put("\t1000000\t").put(val).put('\n');
            s1.put(x).put("\t0\t").put(val).put('\n');
        }
        return new String[]{s0.toString(), s1.toString()};
    }

    private static String[] expectedParquetPageShapes(long[] rValues) {
        final String[] out = new String[3];
        out[0] = formatSequentialIdAndRpad(rValues.length, 1024, 'p');
        final StringSink s1 = new StringSink();
        s1.put("id\tp\n");
        final StringSink s2 = new StringSink();
        s2.put("id\ts\n");
        for (int i = 0; i < rValues.length; i++) {
            if (rValues[i] > 0) {
                final String idStr = Integer.toString(i + 1);
                s1.put(idStr).put('\t');
                appendRpad(s1, idStr, 1024, 'p');
                s1.put('\n');
                s2.put(idStr).put('\t');
                appendRpad(s2, idStr, 64, 's');
                s2.put('\n');
            }
        }
        out[1] = s1.toString();
        out[2] = s2.toString();
        return out;
    }

    private static String[] expectedPendingTimeJoinQueries(String[] mk, String[] mv, String[] sk, String[] sv) {
        final int mn = mk.length;
        final int sn = sk.length;
        // m.ts = mBase + i * 1_000_000L; s.ts = mBase - 300_000_000L + j * 100_000L
        // Query 0: keyless SPLICE JOIN
        final StringSink s0 = new StringSink();
        s0.put("id\tv\tid1\tv1\n");
        {
            int lastM = -1;
            int lastS = -1;
            int mi = 0;
            int si = 0;
            while (mi < mn || si < sn) {
                final long mRel = mi < mn ? mi * 1_000_000L : Long.MAX_VALUE;
                final long sRel = si < sn ? -300_000_000L + si * 100_000L : Long.MAX_VALUE;
                if (mRel < sRel) {
                    lastM = mi++;
                    s0.put(lastM + 1).put('\t').put(mv[lastM] == null ? "" : mv[lastM]).put('\t');
                    if (lastS < 0) {
                        s0.put("null\t\n");
                    } else {
                        s0.put(lastS + 1).put('\t').put(sv[lastS] == null ? "" : sv[lastS]).put('\n');
                    }
                } else if (sRel < mRel) {
                    lastS = si++;
                    if (lastM < 0) {
                        s0.put("null\t\t");
                    } else {
                        s0.put(lastM + 1).put('\t').put(mv[lastM] == null ? "" : mv[lastM]).put('\t');
                    }
                    s0.put(lastS + 1).put('\t').put(sv[lastS] == null ? "" : sv[lastS]).put('\n');
                } else {
                    lastM = mi++;
                    lastS = si++;
                    s0.put(lastM + 1).put('\t').put(mv[lastM] == null ? "" : mv[lastM]).put('\t')
                            .put(lastS + 1).put('\t').put(sv[lastS] == null ? "" : sv[lastS]).put('\n');
                }
            }
        }
        // Precompute last seen index per key ('a'=0, 'b'=1, 'c'=2) in s
        final int[][] lastSByKey = new int[3][sn];
        final int[] cur = {-1, -1, -1};
        for (int j = 0; j < sn; j++) {
            cur[sk[j].charAt(0) - 'a'] = j;
            lastSByKey[0][j] = cur[0];
            lastSByKey[1][j] = cur[1];
            lastSByKey[2][j] = cur[2];
        }
        // Query 1: HORIZON JOIN ON (k) RANGE FROM -5m TO 5m STEP 1m
        final StringSink s1 = new StringSink();
        s1.put("id\toffset\tid1\tv\n");
        for (int i = 0; i < mn; i++) {
            final int key = mk[i].charAt(0) - 'a';
            final long mRel = i * 1_000_000L;
            for (int min = -5; min <= 5; min++) {
                final long off = min * 60_000_000L;
                final long targetFromS0 = mRel + off + 300_000_000L;
                final int match = targetFromS0 < 0 ? -1 : lastSByKey[key][(int) Math.min(sn - 1L, targetFromS0 / 100_000L)];
                s1.put(i + 1).put('\t').put(off).put('\t');
                if (match < 0) {
                    s1.put("null\t\n");
                } else {
                    s1.put(match + 1).put('\t').put(sv[match] == null ? "" : sv[match]).put('\n');
                }
            }
        }
        // Query 2: ASOF JOIN ON (k)
        final StringSink s2 = new StringSink();
        s2.put("id\tid1\tv\n");
        for (int i = 0; i < mn; i++) {
            final int key = mk[i].charAt(0) - 'a';
            final long targetFromS0 = i * 1_000_000L + 300_000_000L;
            final int match = lastSByKey[key][(int) Math.min(sn - 1L, targetFromS0 / 100_000L)];
            s2.put(i + 1).put('\t');
            if (match < 0) {
                s2.put("null\t\n");
            } else {
                s2.put(match + 1).put('\t').put(sv[match] == null ? "" : sv[match]).put('\n');
            }
        }
        return new String[]{s0.toString(), s1.toString(), s2.toString()};
    }

    private static String expectedQueryBudgetSortedRows(int queryIndex) {
        final int n = 300_000;
        final StringSink sink = new StringSink();
        switch (queryIndex) {
            case 0 -> {
                sink.put("id\tp\n");
                for (int id = 1; id <= n; id++) {
                    if (id % 3 != 0) {
                        sink.put(id).put('\t');
                        appendRpad(sink, Integer.toString(id), 64, 'p');
                        sink.put('\n');
                    }
                }
            }
            case 1 -> {
                final long[] sumId = new long[50_000];
                final int[] cnt = new int[50_000];
                for (int id = 1; id <= n; id++) {
                    final int k = (int) ((id * 7L) % 50_000L);
                    sumId[k] += id;
                    cnt[k]++;
                }
                sink.put("k\ts\tc\n");
                for (int k = 0; k < 50_000; k++) {
                    sink.put(k).put('\t').put(sumId[k]).put('\t').put(cnt[k]).put('\n');
                }
            }
            case 2 -> {
                sink.put("id\tk\n");
                for (int id = 1; id <= n; id++) {
                    sink.put(id).put('\t').put((int) ((id * 7L) % 50_000L)).put('\n');
                }
            }
            case 3, 5 -> {
                sink.put("id\tid1\n");
                for (int id = 1; id <= n; id++) {
                    sink.put(id).put('\t').put(id).put('\n');
                }
            }
            case 4 -> {
                final int[] seen = new int[50_000];
                sink.put("id\tn\n");
                for (int id = 1; id <= n; id++) {
                    final int k = (int) ((id * 7L) % 50_000L);
                    sink.put(id).put('\t').put(++seen[k]).put('\n');
                }
            }
            default -> throw new IllegalArgumentException("query " + queryIndex);
        }
        return sortedRows(sink);
    }

    private static String expectedSortMemoryShape(String sql, long[] r, int kMod) {
        final int n = r.length;
        final StringSink sink = new StringSink();
        if (sql.equals("SELECT id, k, s || 'q' p FROM t WHERE k > 2 ORDER BY r LIMIT 20")) {
            final int[] asc = sortedIndicesByLong(r, false);
            sink.put("id\tk\tp\n");
            int emitted = 0;
            for (int idx : asc) {
                final int id = idx + 1;
                final int k = id % kMod;
                if (k > 2) {
                    sink.put(id).put('\t').put(k).put('\t');
                    appendRpad(sink, Integer.toString(id), 1024, 'p');
                    sink.put("q\n");
                    if (++emitted == 20) {
                        break;
                    }
                }
            }
            return sink.toString();
        }
        if (sql.equals("SELECT id, r, k FROM t ORDER BY k, r")) {
            final Integer[] order = new Integer[n];
            for (int i = 0; i < n; i++) {
                order[i] = i;
            }
            Arrays.sort(order, (a, b) -> {
                int cmp = Integer.compare((a + 1) % kMod, (b + 1) % kMod);
                if (cmp != 0) {
                    return cmp;
                }
                cmp = Long.compare(r[a], r[b]);
                return cmp != 0 ? cmp : Integer.compare(a, b);
            });
            sink.put("id\tr\tk\n");
            for (int idx : order) {
                final int id = idx + 1;
                sink.put(id).put('\t').put(r[idx]).put('\t').put(id % kMod).put('\n');
            }
            return sink.toString();
        }
        if (sql.equals("SELECT id, k FROM t ORDER BY k LIMIT 3_000")) {
            sink.put("id\tk\n");
            int emitted = 0;
            for (int k = 0; k < kMod && emitted < 3_000; k++) {
                int id = k == 0 ? kMod : k;
                for (; id <= n && emitted < 3_000; id += kMod) {
                    sink.put(id).put('\t').put(k).put('\n');
                    emitted++;
                }
            }
            return sink.toString();
        }
        final boolean isDesc = sql.contains("ORDER BY r DESC");
        final int[] order = sortedIndicesByLong(r, isDesc);
        int lo = 0;
        int hi = n;
        if (sql.endsWith("LIMIT 1, -1")) {
            lo = 1;
            hi = Math.max(1, n - 1);
        } else if (sql.endsWith("LIMIT 10")) {
            hi = Math.min(10, n);
        } else if (sql.endsWith("LIMIT -10")) {
            lo = Math.max(0, n - 10);
        } else if (sql.endsWith("LIMIT -5")) {
            lo = Math.max(0, n - 5);
        } else if (sql.endsWith("LIMIT 50_000")) {
            hi = Math.min(50_000, n);
        } else if (sql.endsWith("LIMIT 1_000, 60_000")) {
            lo = Math.min(1_000, n);
            hi = Math.min(60_000, n);
        } else if (sql.endsWith("LIMIT -60_000, -1_000")) {
            lo = Math.max(0, n - 60_000);
            hi = Math.max(lo, n - 1_000);
        }
        if (sql.contains("rpad(id::VARCHAR, 1024, 'p')")) {
            return formatIdAndRpad1024(order, lo, hi);
        }
        if (sql.contains("concat('v', id)")) {
            sink.put("id\tp\n");
            for (int i = lo; i < hi; i++) {
                final int id = order[i] + 1;
                sink.put(id).put("\tv").put(id).put('\n');
            }
            return sink.toString();
        }
        sink.put("id\tr\n");
        for (int i = lo; i < hi; i++) {
            final int idx = order[i];
            sink.put(idx + 1).put('\t').put(r[idx]).put('\n');
        }
        return sink.toString();
    }

    private static String[] expectedSplicePayloadQueries(TemporalPayloadsModel model) {
        final String[] out = new String[10];
        final String fullHeader = "id\tk\tn\tv\tst\td\tl256\tu\tip\tg\tc\tdc\tdw\ta\tbin\tsy\tts\t"
                + "id1\tk1\tn1\tv1\tst1\td1\tl2561\tu1\tip1\tg1\tc1\tdc1\tdw1\ta1\tbin1\tsy1\tts1\tlate\n";
        final StringSink sink = new StringSink();

        final int[][] keyless = splicePairs(model.mTs, null, model.sTs, null, model.mCount, model.sCount);
        final int[][] keyed = splicePairs(model.mTs, model.mK, model.sTs, model.sK, model.mCount, model.sCount);

        // q0: SELECT m.*, s.* FROM m SPLICE JOIN s
        sink.put(fullHeader);
        for (int i = 0; i < keyless[0].length; i++) {
            final int mi = keyless[0][i];
            final int si = keyless[1][i];
            sink.put(mi < 0 ? model.mNullRow : model.mFullRow[mi]).put('\t')
                    .put(si < 0 ? model.sNullRow : model.sFullRow[si]).put('\n');
        }
        out[0] = sink.toString();

        // q1: SELECT m.*, s.* FROM m SPLICE JOIN s ON (k)
        sink.clear();
        sink.put(fullHeader);
        for (int i = 0; i < keyed[0].length; i++) {
            final int mi = keyed[0][i];
            final int si = keyed[1][i];
            sink.put(mi < 0 ? model.mNullRow : model.mFullRow[mi]).put('\t')
                    .put(si < 0 ? model.sNullRow : model.sFullRow[si]).put('\n');
        }
        out[1] = sink.toString();

        // q2: SELECT m.*, s.* FROM (m WHERE k = 'a') m SPLICE JOIN (s WHERE k = 'a') s ON (k)
        final IntList mA = new IntList();
        for (int i = 0; i < model.mCount; i++) {
            if ("a".equals(model.mK[i])) {
                mA.add(i);
            }
        }
        final IntList sA = new IntList();
        for (int j = 0; j < model.sCount; j++) {
            if ("a".equals(model.sK[j])) {
                sA.add(j);
            }
        }
        final long[] mATs = new long[mA.size()];
        for (int i = 0; i < mATs.length; i++) {
            mATs[i] = model.mTs[mA.getQuick(i)];
        }
        final long[] sATs = new long[sA.size()];
        for (int j = 0; j < sATs.length; j++) {
            sATs[j] = model.sTs[sA.getQuick(j)];
        }
        final int[][] pairsA = splicePairs(mATs, null, sATs, null, mATs.length, sATs.length);
        sink.clear();
        sink.put(fullHeader);
        for (int i = 0; i < pairsA[0].length; i++) {
            final int mi = pairsA[0][i] < 0 ? -1 : mA.getQuick(pairsA[0][i]);
            final int si = pairsA[1][i] < 0 ? -1 : sA.getQuick(pairsA[1][i]);
            sink.put(mi < 0 ? model.mNullRow : model.mFullRow[mi]).put('\t')
                    .put(si < 0 ? model.sNullRow : model.sFullRow[si]).put('\n');
        }
        out[2] = sink.toString();

        // q3: SELECT m.id, m.v, s.id, s.v, s.late FROM m SPLICE JOIN s WHERE s.late IS NOT NULL OR m.id % 7 = 0
        sink.clear();
        sink.put("id\tv\tid1\tv1\tlate\n");
        for (int i = 0; i < keyless[0].length; i++) {
            final int mi = keyless[0][i];
            final int si = keyless[1][i];
            if ((si >= 0 && model.sLateNonNull[si]) || (mi >= 0 && model.mId[mi] % 7 == 0)) {
                sink.put(mi < 0 ? "null" : Integer.toString(model.mId[mi])).put('\t')
                        .put(mi < 0 ? "" : model.mCells[mi][3]).put('\t')
                        .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                        .put(si < 0 ? "" : model.sCells[si][3]).put('\t')
                        .put(si < 0 ? "" : model.sCells[si][17]).put('\n');
            }
        }
        out[3] = sink.toString();

        // q4: SELECT m.id, m.a, s.id, s.v FROM m SPLICE JOIN (SELECT id, v || '' v, ts FROM s) s
        sink.clear();
        sink.put("id\ta\tid1\tv\n");
        for (int i = 0; i < keyless[0].length; i++) {
            final int mi = keyless[0][i];
            final int si = keyless[1][i];
            sink.put(mi < 0 ? "null" : Integer.toString(model.mId[mi])).put('\t')
                    .put(mi < 0 ? "null" : model.mCells[mi][13]).put('\t')
                    .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][3]).put('\n');
        }
        out[4] = sink.toString();

        // q5: SELECT m.id, m.v, s.id, s.a FROM (SELECT id, k, v || '' v, ts FROM m) m SPLICE JOIN s
        sink.clear();
        sink.put("id\tv\tid1\ta\n");
        for (int i = 0; i < keyless[0].length; i++) {
            final int mi = keyless[0][i];
            final int si = keyless[1][i];
            sink.put(mi < 0 ? "null" : Integer.toString(model.mId[mi])).put('\t')
                    .put(mi < 0 ? "" : model.mCells[mi][3]).put('\t')
                    .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                    .put(si < 0 ? "null" : model.sCells[si][13]).put('\n');
        }
        out[5] = sink.toString();

        // q6: SELECT m.id, m.v, s.id, s.v, s.bin FROM m SPLICE JOIN (SELECT * FROM s LIMIT 6_000) s
        final int[][] pairs6k = splicePairs(model.mTs, null, model.sTs, null, model.mCount, 6_000);
        sink.clear();
        sink.put("id\tv\tid1\tv1\tbin\n");
        for (int i = 0; i < pairs6k[0].length; i++) {
            final int mi = pairs6k[0][i];
            final int si = pairs6k[1][i];
            sink.put(mi < 0 ? "null" : Integer.toString(model.mId[mi])).put('\t')
                    .put(mi < 0 ? "" : model.mCells[mi][3]).put('\t')
                    .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][3]).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][14]).put('\n');
        }
        out[6] = sink.toString();

        // q7: SELECT m.ts, s.id, s.v FROM (SELECT ts FROM m LIMIT 2_500) m SPLICE JOIN s
        final int[][] pairs2500 = splicePairs(model.mTs, null, model.sTs, null, 2_500, model.sCount);
        sink.clear();
        sink.put("ts\tid\tv\n");
        for (int i = 0; i < pairs2500[0].length; i++) {
            final int mi = pairs2500[0][i];
            final int si = pairs2500[1][i];
            sink.put(mi < 0 ? "" : model.mCells[mi][16]).put('\t')
                    .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][3]).put('\n');
        }
        out[7] = sink.toString();

        // q8: SELECT s.sy, count() c, count(m.id) cm, max(m.d) d, min(s.id) i FROM m SPLICE JOIN s GROUP BY s.sy ORDER BY s.sy
        sink.clear();
        sink.put("sy\tc\tcm\td\ti\n");
        final String[] syOrder = {null, "x", "y"};
        for (String sy : syOrder) {
            long c = 0;
            long cm = 0;
            double maxD = Double.NEGATIVE_INFINITY;
            boolean hasD = false;
            int minId = Integer.MAX_VALUE;
            boolean hasId = false;
            for (int i = 0; i < keyless[0].length; i++) {
                final int mi = keyless[0][i];
                final int si = keyless[1][i];
                final String rowSy = si < 0 ? null : model.sSy[si];
                if (!Objects.equals(rowSy, sy)) {
                    continue;
                }
                c++;
                if (mi >= 0) {
                    cm++;
                    if (Numbers.isFinite(model.mD[mi]) && (!hasD || model.mD[mi] > maxD)) {
                        maxD = model.mD[mi];
                        hasD = true;
                    }
                }
                if (si >= 0 && (!hasId || model.sId[si] < minId)) {
                    minId = model.sId[si];
                    hasId = true;
                }
            }
            if (c > 0) {
                if (sy != null) {
                    sink.put(sy);
                }
                sink.put('\t').put(c).put('\t').put(cm).put('\t');
                appendDouble(sink, hasD ? maxD : Double.NaN);
                sink.put('\t').put(hasId ? minId : Numbers.INT_NULL).put('\n');
            }
        }
        out[8] = sink.toString();

        // q9: SELECT m.id, m.ts, s.id, s.ts, s.v FROM m SPLICE JOIN s ORDER BY m.ts DESC, s.ts DESC LIMIT 11
        final int pn = keyless[0].length;
        final Integer[] order9 = new Integer[pn];
        for (int i = 0; i < pn; i++) {
            order9[i] = i;
        }
        Arrays.sort(order9, (a, b) -> {
            final long maTs = keyless[0][a] < 0 ? Numbers.LONG_NULL : model.mTs[keyless[0][a]];
            final long mbTs = keyless[0][b] < 0 ? Numbers.LONG_NULL : model.mTs[keyless[0][b]];
            int cmp = Long.compare(mbTs, maTs);
            if (cmp != 0) {
                return cmp;
            }
            final long saTs = keyless[1][a] < 0 ? Numbers.LONG_NULL : model.sTs[keyless[1][a]];
            final long sbTs = keyless[1][b] < 0 ? Numbers.LONG_NULL : model.sTs[keyless[1][b]];
            cmp = Long.compare(sbTs, saTs);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        sink.clear();
        sink.put("id\tts\tid1\tts1\tv\n");
        for (int k = 0; k < Math.min(11, pn); k++) {
            final int i = order9[k];
            final int mi = keyless[0][i];
            final int si = keyless[1][i];
            sink.put(mi < 0 ? "null" : Integer.toString(model.mId[mi])).put('\t')
                    .put(mi < 0 ? "" : model.mCells[mi][16]).put('\t')
                    .put(si < 0 ? "null" : Integer.toString(model.sId[si])).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][16]).put('\t')
                    .put(si < 0 ? "" : model.sCells[si][3]).put('\n');
        }
        out[9] = sink.toString();
        return out;
    }

    private static String expectedSpliceSteadyState(int mCount, int sCount) {
        final int[] lastM = new int[500];
        final int[] lastS = new int[500];
        long c = 0;
        long sm = 0;
        long ss = 0;
        for (int sId = 1; sId <= sCount; sId++) {
            final int sk = sId % 500;
            if (sId % 10 == 0 && sId / 10 <= mCount) {
                final int mId = sId / 10;
                final int mk = mId % 500;
                if (mk == sk) {
                    lastM[mk] = mId;
                    lastS[sk] = sId;
                    c++;
                    sm += mId;
                    ss += sId;
                } else {
                    lastM[mk] = mId;
                    final int mPartnerForS = lastM[sk];
                    lastS[sk] = sId;
                    c++;
                    sm += mPartnerForS;
                    ss += sId;
                    final int sPartnerForM = lastS[mk];
                    c++;
                    sm += mId;
                    ss += sPartnerForM;
                }
            } else {
                final int mPartnerForS = lastM[sk];
                lastS[sk] = sId;
                c++;
                sm += mPartnerForS;
                ss += sId;
            }
        }
        return "c\tsm\tss\n" + c + '\t' + sm + '\t' + ss + '\n';
    }

    private static long[][] expectedZeroGcBlockJoinCounts() {
        final long[][] counts = new long[7][2];
        final int[] wideM = new int[13];
        for (int y = 1; y <= 14_000; y++) {
            wideM[y % 13]++;
        }
        for (int size = 0; size < 2; size++) {
            final int lRows = size == 0 ? 20_000 : 200_000;
            final int limitL = size == 0 ? 200 : 2_000;
            long leftR = 0;
            long matchesR = 0;
            for (int x = 1; x <= lRows; x++) {
                final int lim = x % 17 - 12;
                if (lim > 0) {
                    leftR += lim;
                    matchesR += lim;
                } else {
                    leftR++;
                }
            }
            long leftWide = 0;
            for (int x = 1; x <= limitL; x++) {
                final int lim = x % 17 - 12;
                if (lim > 0) {
                    for (int m = 0; m < lim; m++) {
                        leftWide += wideM[m];
                    }
                } else {
                    leftWide++;
                }
            }
            counts[0][size] = leftR;
            counts[1][size] = matchesR + 996L;
            counts[2][size] = leftR + 996L;
            counts[3][size] = 3L * lRows;
            counts[4][size] = leftR;
            counts[5][size] = leftWide;
            counts[6][size] = leftR;
        }
        return counts;
    }

    private static String formatIdAndRpad1024(int[] order, int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("id\tp\n");
        for (int i = from; i < to; i++) {
            final int id = order[i] + 1;
            sink.put(id).put('\t');
            appendRpad(sink, Integer.toString(id), 1024, 'p');
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatIdAndS1024(int[] order, int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("id\ts\n");
        for (int i = from; i < to; i++) {
            final int id = order[i] + 1;
            sink.put(id).put('\t');
            appendRpad(sink, Integer.toString(id), 1024, 'p');
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatLocatorTopKRows(long[] r, int[] order, int from, int to) {
        final StringSink sink = new StringSink();
        sink.put("id\tr\tk\tp\n");
        for (int i = from; i < to; i++) {
            final int idx = order[i];
            final int id = idx + 1;
            sink.put(id).put('\t').put(r[idx]).put('\t').put(id % 11).put('\t');
            appendRpad(sink, Integer.toString(id), 1024, 'p');
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatNarrowSortRows(long[] rCol, double[] v, int[] order, int limit, boolean withNullZ) {
        final StringSink sink = new StringSink();
        sink.put(withNullZ ? "id\tr2\tk\tv\tz\n" : "id\tr\tk\tv\n");
        for (int i = 0; i < limit; i++) {
            final int idx = order[i];
            final int id = idx + 1;
            sink.put(id).put('\t').put(rCol[idx]).put('\t').put(id % 100).put('\t');
            appendDouble(sink, v[idx]);
            if (withNullZ) {
                sink.put("\tnull");
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatNarrowSortSubset(long[] rCol, double[] v, IntList order, int limit) {
        final StringSink sink = new StringSink();
        sink.put("id\tr2\tk\tv\n");
        for (int i = 0; i < limit; i++) {
            final int idx = order.getQuick(i);
            final int id = idx + 1;
            sink.put(id).put('\t').put(rCol[idx]).put('\t').put(id % 100).put('\t');
            appendDouble(sink, v[idx]);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatSequentialIdAndRpad(int count, int len, char fill) {
        final StringSink sink = new StringSink();
        sink.put("id\tp\n");
        for (int id = 1; id <= count; id++) {
            sink.put(id).put('\t');
            appendRpad(sink, Integer.toString(id), len, fill);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatSlicedTextRow(double sumD, long cnt, long sumN) {
        final StringSink sink = new StringSink();
        sink.put("k\tsum\tcount\tsum1\n0\t");
        appendDouble(sink, sumD);
        sink.put('\t').put(cnt).put('\t').put(sumN).put('\n');
        return sink.toString();
    }

    private static int fullCacheMasterKey(int x) {
        return (x * 7) % 5_000 + (x % 50 == 0 ? 10_000 : 0);
    }

    private static long fullCacheMatch(long targetSec, int k, boolean isLt, boolean filterMod3, long tolSec) {
        if (k >= 5_000) {
            return -1;
        }
        final long maxY = Math.min(100_000L, isLt ? targetSec : targetSec + 1L);
        if (maxY < 1) {
            return -1;
        }
        final long rem = ((maxY - k) % 5_000L + 5_000L) % 5_000L;
        long y = maxY - rem;
        if (filterMod3) {
            while (y >= 1 && y % 3 == 0) {
                y -= 5_000L;
            }
        }
        if (y < 1) {
            return -1;
        }
        if (tolSec >= 0 && targetSec - (y - 1L) > tolSec) {
            return -1;
        }
        return y;
    }

    private static int horizonFindByK(TemporalPayloadsModel model, long targetTs, String key) {
        final IntList rows = model.sIdxByK.get(key);
        if (rows == null || rows.size() == 0) {
            return -1;
        }
        int lo = 0;
        int hi = rows.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (model.sTs[rows.getQuick(mid)] <= targetTs) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo == 0 ? -1 : rows.getQuick(lo - 1);
    }

    private static int horizonFindByN(TemporalPayloadsModel model, long targetTs, int n, boolean onlyMod3) {
        final IntList rows = onlyMod3 ? model.sMod3IdxByN[n] : model.sIdxByN[n];
        if (rows == null || rows.size() == 0) {
            return -1;
        }
        int lo = 0;
        int hi = rows.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (model.sTs[rows.getQuick(mid)] <= targetTs) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo == 0 ? -1 : rows.getQuick(lo - 1);
    }

    private static double interpDouble(double y1, double y2, long x1, long x2, long x) {
        if (!Numbers.isFinite(y1) || !Numbers.isFinite(y2)) {
            return Double.NaN;
        }
        if (x1 == x2) {
            return y2;
        }
        final double sign = x2 < x1 ? -1.0 : 1.0;
        final double w0 = (double) (x2 - x) * sign;
        final double w1 = (double) (x - x1) * sign;
        final double w2 = (double) (x2 - x1) * sign;
        final double v = (y1 * w0 + y2 * w1) / w2;
        return Double.isFinite(v) ? v : y1 * (w0 / w2) + y2 * (w1 / w2);
    }

    private static long interpLong(long y1, long y2, long x1, long x2, long x) {
        if (y1 == Numbers.LONG_NULL || y2 == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (x1 == x2) {
            return y2;
        }
        final double sign = x2 < x1 ? -1.0 : 1.0;
        final double w0 = (double) (x2 - x) * sign;
        final double w1 = (double) (x - x1) * sign;
        final double w2 = (double) (x2 - x1) * sign;
        final double f = (double) y1;
        final double t = (double) y2;
        double v = (f * w0 + t * w1) / w2;
        if (!Double.isFinite(v)) {
            v = f * (w0 / w2) + t * (w1 / w2);
        }
        return (long) v;
    }

    private static TemporalPayloadsModel loadTemporalPayloads(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final List<String[]> mCellList = new ArrayList<>();
        final List<String> mRowList = new ArrayList<>();
        final LongList mTsList = new LongList();
        final IntList mIdList = new IntList();
        final IntList mNList = new IntList();
        final List<Double> mDList = new ArrayList<>();
        final List<String> mKList = new ArrayList<>();
        final List<String> mSyList = new ArrayList<>();

        final List<String[]> sCellList = new ArrayList<>();
        final List<String> sRowList = new ArrayList<>();
        final LongList sTsList = new LongList();
        final IntList sIdList = new IntList();
        final IntList sNList = new IntList();
        final List<Double> sDList = new ArrayList<>();
        final List<String> sKList = new ArrayList<>();
        final List<String> sSyList = new ArrayList<>();
        final List<Boolean> sLateNonNullList = new ArrayList<>();

        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink cellSink = new StringSink();
            final StringSink rowSink = new StringSink();
            try (RecordCursorFactory factory = compiler.compile("SELECT * FROM m", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata meta = factory.getMetadata();
                final Record rec = cursor.getRecord();
                final int cols = meta.getColumnCount();
                while (cursor.hasNext()) {
                    mIdList.add(rec.getInt(0));
                    final CharSequence k = rec.getSymA(1);
                    mKList.add(k == null ? null : k.toString());
                    mNList.add(rec.getInt(2));
                    mDList.add(rec.getDouble(5));
                    final CharSequence sy = rec.getSymA(15);
                    mSyList.add(sy == null ? null : sy.toString());
                    mTsList.add(rec.getTimestamp(16));
                    final String[] cells = new String[cols];
                    rowSink.clear();
                    for (int c = 0; c < cols; c++) {
                        cellSink.clear();
                        CursorPrinter.printColumn(rec, meta, c, cellSink);
                        cells[c] = cellSink.toString();
                        if (c > 0) {
                            rowSink.put('\t');
                        }
                        rowSink.put(cells[c]);
                    }
                    mCellList.add(cells);
                    mRowList.add(rowSink.toString());
                }
            }
            try (RecordCursorFactory factory = compiler.compile("SELECT * FROM s", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata meta = factory.getMetadata();
                final Record rec = cursor.getRecord();
                final int cols = meta.getColumnCount();
                while (cursor.hasNext()) {
                    sIdList.add(rec.getInt(0));
                    final CharSequence k = rec.getSymA(1);
                    sKList.add(k == null ? null : k.toString());
                    sNList.add(rec.getInt(2));
                    sDList.add(rec.getDouble(5));
                    final CharSequence sy = rec.getSymA(15);
                    sSyList.add(sy == null ? null : sy.toString());
                    sTsList.add(rec.getTimestamp(16));
                    sLateNonNullList.add(rec.getVarcharA(17) != null);
                    final String[] cells = new String[cols];
                    rowSink.clear();
                    for (int c = 0; c < cols; c++) {
                        cellSink.clear();
                        CursorPrinter.printColumn(rec, meta, c, cellSink);
                        cells[c] = cellSink.toString();
                        if (c > 0) {
                            rowSink.put('\t');
                        }
                        rowSink.put(cells[c]);
                    }
                    sCellList.add(cells);
                    sRowList.add(rowSink.toString());
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return new TemporalPayloadsModel(
                mTsList, mIdList, mNList, mDList, mKList, mSyList, mCellList, mRowList,
                sTsList, sIdList, sNList, sDList, sKList, sSyList, sLateNonNullList, sCellList, sRowList
        );
    }

    private static int lookupLeftKey(int x) {
        return x % 500 == 1 ? 1 : x % 500 == 251 ? -1 : 20_000 - x % 100;
    }

    private static long mixPairHash(long a, long b) {
        long h = a * 0x9E3779B97F4A7C15L ^ (b + 0xBF58476D1CE4E5B9L);
        h ^= h >>> 30;
        h *= 0xBF58476D1CE4E5B9L;
        h ^= h >>> 27;
        h *= 0x94D049BB133111EBL;
        return h ^ (h >>> 31);
    }

    private static long powLong(long base, int exp) {
        long result = 1L;
        long b = base;
        int e = exp;
        while (e > 0) {
            if ((e & 1) != 0) {
                result *= b;
            }
            b *= b;
            e >>>= 1;
        }
        return result;
    }

    private static String[][] readAddedColumnRows(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final List<String[]> rows = new ArrayList<>();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT id, r, b, c, i, n, u, l, s, v, st, a FROM t", context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata meta = factory.getMetadata();
            final Record rec = cursor.getRecord();
            final StringSink cellSink = new StringSink();
            while (cursor.hasNext()) {
                final String[] cells = new String[12];
                for (int c = 0; c < 12; c++) {
                    cellSink.clear();
                    CursorPrinter.printColumn(rec, meta, c, cellSink);
                    cells[c] = cellSink.toString();
                }
                rows.add(cells);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return rows.toArray(new String[0][]);
    }

    private static double[] readDoubleColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final List<Double> values = new ArrayList<>();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                values.add(rec.getDouble(0));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final double[] out = new double[values.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = values.get(i);
        }
        return out;
    }

    private static int[] readIntColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final IntList values = new IntList();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                values.add(rec.getInt(0));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final int[] out = new int[values.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = values.getQuick(i);
        }
        return out;
    }

    private static long[] readLongColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final LongList values = new LongList();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                values.add(rec.getLong(0));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final long[] out = new long[values.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = values.getQuick(i);
        }
        return out;
    }

    private static String[] readStrColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final List<String> values = new ArrayList<>();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final CharSequence cs = rec.getStrA(0);
                values.add(cs == null ? null : cs.toString());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return values.toArray(new String[0]);
    }

    private static String[] readSymColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final List<String> values = new ArrayList<>();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final CharSequence cs = rec.getSymA(0);
                values.add(cs == null ? null : cs.toString());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return values.toArray(new String[0]);
    }

    private static String[] readVarcharColumn(SqlCompiler compiler, SqlExecutionContext context, String table, String col) throws Exception {
        final List<String> values = new ArrayList<>();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT " + col + " FROM " + table, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final Utf8Sequence seq = rec.getVarcharA(0);
                values.add(seq == null ? null : seq.toString());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return values.toArray(new String[0]);
    }

    private static String rpad(CharSequence s, int len, char fill) {
        final StringSink sink = new StringSink();
        appendRpad(sink, s, len, fill);
        return sink.toString();
    }

    private static String sliceFormattedRows(String[] rows, int fromZeroBased, int toZeroBased) {
        final StringSink sink = new StringSink();
        sink.put(rows[0]);
        for (int i = fromZeroBased; i < toZeroBased; i++) {
            sink.put(rows[i + 1]);
        }
        return sink.toString();
    }

    private static int[] sortedIndicesByLong(long[] keys, boolean desc) {
        final Integer[] order = new Integer[keys.length];
        for (int i = 0; i < keys.length; i++) {
            order[i] = i;
        }
        Arrays.sort(order, (a, b) -> {
            final int cmp = desc ? Long.compare(keys[b], keys[a]) : Long.compare(keys[a], keys[b]);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final int[] out = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            out[i] = order[i];
        }
        return out;
    }

    private static int[] sortedIndicesByUtf8(String[] values) {
        final byte[][] utf8 = new byte[values.length][];
        final Integer[] order = new Integer[values.length];
        for (int i = 0; i < values.length; i++) {
            utf8[i] = values[i] == null ? null : values[i].getBytes(StandardCharsets.UTF_8);
            order[i] = i;
        }
        Arrays.sort(order, (a, b) -> {
            final byte[] ba = utf8[a];
            final byte[] bb = utf8[b];
            if (ba == null) {
                return bb == null ? Integer.compare(a, b) : -1;
            }
            if (bb == null) {
                return 1;
            }
            final int cmp = Arrays.compareUnsigned(ba, bb);
            return cmp != 0 ? cmp : Integer.compare(a, b);
        });
        final int[] out = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = order[i];
        }
        return out;
    }

    private static int[][] splicePairs(long[] mTs, String[] mKeys, long[] sTs, String[] sKeys, int mLen, int sLen) {
        final IntList outM = new IntList();
        final IntList outS = new IntList();
        final HashMap<String, Integer> masterLatest = new HashMap<>();
        final HashMap<String, Integer> slaveLatest = new HashMap<>();
        final ObjList<String> pendingKeys = new ObjList<>();
        final IntList pendingMasterIdx = new IntList();
        int m = 0;
        int s = 0;
        while (m < mLen || s < sLen) {
            final int order = s == sLen ? -1 : m == mLen ? 1 : Long.compare(mTs[m], sTs[s]);
            if (order < 0) {
                final String mk = mKeys == null ? null : mKeys[m];
                final Integer partner = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                outM.add(m++);
                outS.add(partner != null ? partner : -1);
                continue;
            }
            if (order > 0) {
                final String sk = sKeys == null ? null : sKeys[s];
                final Integer partner = masterLatest.get(sk);
                slaveLatest.put(sk, s);
                outM.add(partner != null ? partner : -1);
                outS.add(s++);
                continue;
            }
            final long groupTs = mTs[m];
            pendingKeys.clear();
            pendingMasterIdx.clear();
            while (m < mLen && mTs[m] == groupTs && s < sLen && sTs[s] == groupTs) {
                final String sk = sKeys == null ? null : sKeys[s];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                    if (pendingMasterIdx.getQuick(p) >= 0 && Objects.equals(pendingKeys.getQuick(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                if (matchedPending >= 0) {
                    final int mIdx = pendingMasterIdx.getQuick(matchedPending);
                    pendingMasterIdx.setQuick(matchedPending, -1);
                    slaveLatest.put(sk, s);
                    outM.add(mIdx);
                    outS.add(s++);
                    continue;
                }
                final String mk = mKeys == null ? null : mKeys[m];
                final int mIdx = m++;
                masterLatest.put(mk, mIdx);
                if (Objects.equals(mk, sk)) {
                    slaveLatest.put(sk, s);
                    outM.add(mIdx);
                    outS.add(s++);
                } else {
                    pendingKeys.add(mk);
                    pendingMasterIdx.add(mIdx);
                }
            }
            while (s < sLen && sTs[s] == groupTs) {
                final String sk = sKeys == null ? null : sKeys[s];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                    if (pendingMasterIdx.getQuick(p) >= 0 && Objects.equals(pendingKeys.getQuick(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                final int partner;
                if (matchedPending >= 0) {
                    partner = pendingMasterIdx.getQuick(matchedPending);
                    pendingMasterIdx.setQuick(matchedPending, -1);
                } else {
                    final Integer lp = masterLatest.get(sk);
                    partner = lp != null ? lp : -1;
                }
                slaveLatest.put(sk, s);
                outM.add(partner);
                outS.add(s++);
            }
            for (int p = 0, pn = pendingMasterIdx.size(); p < pn; p++) {
                final int mIdx = pendingMasterIdx.getQuick(p);
                if (mIdx >= 0) {
                    final Integer lp = slaveLatest.get(pendingKeys.getQuick(p));
                    outM.add(mIdx);
                    outS.add(lp != null ? lp : -1);
                }
            }
            while (m < mLen && mTs[m] == groupTs) {
                final String mk = mKeys == null ? null : mKeys[m];
                final Integer lp = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                outM.add(m++);
                outS.add(lp != null ? lp : -1);
            }
        }
        final int n = outM.size();
        final int[] mArr = new int[n];
        final int[] sArr = new int[n];
        for (int i = 0; i < n; i++) {
            mArr[i] = outM.getQuick(i);
            sArr[i] = outS.getQuick(i);
        }
        return new int[][]{mArr, sArr};
    }

    private static int upperBound(long[] arr, long target) {
        int lo = 0;
        int hi = arr.length;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (arr[mid] <= target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private void assertBatchFails(String sql, String expectedFailure) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertEquals(expectedFailure, failure(sql)));
    }

    private void assertBatchLinearMemoryLimitCharged(String sql, String baseline, long limit, CharSequence expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursorFactory base = select(baseline)) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            Assert.assertTrue(count(base, sqlExecutionContext) > 0);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    cursor.getRecord();
                }
                Assert.fail("expected the memory limit");
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            }
            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            assertSampleByLinearBuckets(expected, print(factory));
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchMemoryLimitCharged(
            String sql,
            String baseline,
            long limit,
            CharSequence expected,
            boolean isSortedBuckets
    ) throws Exception {
        assertBatchMemoryLimitCharged(sql, baseline, limit, limit, expected, isSortedBuckets);
    }

    private void assertBatchMemoryLimitCharged(
            String sql,
            String baseline,
            long baselineLimit,
            long limit,
            CharSequence expected,
            boolean isSortedBuckets
    ) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursorFactory base = select(baseline)) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, baselineLimit);
            Assert.assertTrue(count(base, sqlExecutionContext) > 0);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    cursor.getRecord();
                }
                Assert.fail("expected the memory limit");
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            }
            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            final String actual = print(factory);
            if (isSortedBuckets) {
                TestUtils.assertEquals(sortedBuckets(expected), sortedBuckets(actual));
            } else {
                TestUtils.assertEquals(expected, actual);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchPending(String sql, CharSequence expected, int period) throws Exception {
        final LongHashSet paused = new LongHashSet();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                Assert.assertTrue("the first input column of " + sql + " is no LONG", BatchTestHooks.isLongWide(rec, 0));
                final long id = rec.getLong(0);
                if (id % period == 0 && TaskWait.current() != null) {
                    synchronized (paused) {
                        if (!paused.add(id)) {
                            return true;
                        }
                    }
                    throw deferredWait(wakes);
                }
                return true;
            }
        });
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
        });
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            final RecordMetadata metadata = factory.getMetadata();
            final StringSink actual = new StringSink();
            CursorPrinter.println(metadata, actual);
            ResultBatch.Status status;
            while ((status = result.poll()) != ResultBatch.Status.END) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), metadata, actual);
                }
            }
            TestUtils.assertEquals(expected, actual);
            synchronized (paused) {
                Assert.assertTrue(paused.size() > 0);
            }
        } finally {
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        assertInjectedPendingMatches(sql);
    }

    private void assertBatchSplicePayloads(
            long[] masterTimestamps,
            String[] masterKeys,
            long[] slaveTimestamps,
            String[] slaveKeys,
            boolean isParquet
    ) throws Exception {
        for (String table : new String[]{"m0", "s0", "m", "s"}) {
            execute("DROP TABLE IF EXISTS " + table);
        }
        execute("CREATE TABLE m0 (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s0 (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertSpliceRows("m0", masterTimestamps, masterKeys);
        insertSpliceRows("s0", slaveTimestamps, slaveKeys);
        execute("CREATE TABLE m AS (SELECT v, k, rpad('p' || v, 1 + v % 37, 'p')::VARCHAR p, v * 1_000_000_007L l, ts FROM m0) TIMESTAMP(ts) PARTITION BY HOUR");
        execute("CREATE TABLE s AS (SELECT v, k, ('q' || v)::VARCHAR q, ARRAY[v::DOUBLE, -v] a, ts FROM s0) TIMESTAMP(ts) PARTITION BY HOUR");
        if (isParquet) {
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'");
        }
        final String model = spliceJoinModel(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys);
        final String[] lines = model.split("\n");
        final StringSink expected = new StringSink();
        expected.put("mv\tsv\tp\tl\tq\ta\n");
        for (int i = 1; i < lines.length; i++) {
            final String[] pair = lines[i].split("\t");
            final boolean hasM = !"null".equals(pair[0]);
            final boolean hasS = !"null".equals(pair[1]);
            expected.put(pair[0]).put('\t').put(pair[1]).put('\t');
            if (hasM) {
                final int mv = Integer.parseInt(pair[0]);
                appendRpad(expected, "p" + mv, 1 + mv % 37, 'p');
                expected.put('\t').put(mv * 1_000_000_007L).put('\t');
            } else {
                expected.put("\tnull\t");
            }
            if (hasS) {
                final int sv = Integer.parseInt(pair[1]);
                expected.put('q').put(sv).put("\t[");
                appendDouble(expected, (double) sv);
                expected.put(',');
                appendDouble(expected, (double) -sv);
                expected.put("]\n");
            } else {
                expected.put("\tnull\n");
            }
        }
        assertBatch("SELECT m.v mv, s.v sv, m.p, m.l, s.q, s.a FROM m SPLICE JOIN s ON (k)", expected.toString(), null);
    }

    private String computeAggregateMemoryLimitExpected() throws Exception {
        final String[] varchars = readVarcharColumn("all_types", "a_varchar");
        final long[] longs = readLongColumn("all_types", "a_long");
        final String[] strings = readStrColumn("all_types", "a_string");
        final LinkedHashMap<String, long[]> counts = new LinkedHashMap<>();
        final HashMap<String, StringBuilder> aggs = new HashMap<>();
        for (int i = 0; i < longs.length; i++) {
            final String vKey = varchars[i] == null ? "\0" : varchars[i];
            final String groupKey = vKey + "\1" + longs[i];
            counts.computeIfAbsent(groupKey, ignored -> new long[1])[0]++;
            if (strings[i] != null) {
                final StringBuilder sb = aggs.computeIfAbsent(groupKey, ignored -> new StringBuilder());
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(strings[i]);
            }
        }
        final StringSink expected = new StringSink();
        expected.put("a_varchar\ta_long\tc\ts\n");
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            final String gk = e.getKey();
            final int sep = gk.indexOf('\1');
            final String vPart = gk.substring(0, sep);
            final long lVal = Long.parseLong(gk.substring(sep + 1));
            final StringBuilder sb = aggs.get(gk);
            expected.put("\0".equals(vPart) ? "" : vPart).put(":VARCHAR\t")
                    .put(lVal).put(":LONG\t")
                    .put(e.getValue()[0]).put(":LONG\t")
                    .put(sb == null ? "" : sb.toString()).put(":STRING\n");
        }
        return sortedRows(expected);
    }

    private String computeCubeMemoryLimitExpected() throws Exception {
        final String[] varchars = readVarcharColumn("all_types", "a_varchar");
        final long[] longs = readLongColumn("all_types", "a_long");
        final String[] strings = readStrColumn("all_types", "a_string");
        final StringSink expected = new StringSink();
        expected.put("a_varchar\ta_long\tc\ts\n");
        // 4 grouping sets of CUBE(a_varchar, a_long): (v, l), (v, NULL), (NULL, l), (NULL, NULL)
        for (int mask = 0; mask < 4; mask++) {
            final boolean hasV = (mask & 1) != 0;
            final boolean hasL = (mask & 2) != 0;
            final LinkedHashMap<String, long[]> counts = new LinkedHashMap<>();
            final HashMap<String, StringBuilder> aggs = new HashMap<>();
            for (int i = 0; i < longs.length; i++) {
                final String vPart = hasV && varchars[i] != null ? varchars[i] : "\0";
                final long lVal = hasL ? longs[i] : Numbers.LONG_NULL;
                final String gk = vPart + "\1" + lVal;
                counts.computeIfAbsent(gk, ignored -> new long[1])[0]++;
                if (strings[i] != null) {
                    final StringBuilder sb = aggs.computeIfAbsent(gk, ignored -> new StringBuilder());
                    if (sb.length() > 0) {
                        sb.append(',');
                    }
                    sb.append(strings[i]);
                }
            }
            for (Map.Entry<String, long[]> e : counts.entrySet()) {
                final String gk = e.getKey();
                final int sep = gk.indexOf('\1');
                final String vPart = gk.substring(0, sep);
                final long lVal = Long.parseLong(gk.substring(sep + 1));
                final StringBuilder sb = aggs.get(gk);
                expected.put("\0".equals(vPart) ? "" : vPart).put(":VARCHAR\t")
                        .put(lVal).put(":LONG\t")
                        .put(e.getValue()[0]).put(":LONG\t")
                        .put(sb == null ? "" : sb.toString()).put(":STRING\n");
            }
        }
        return sortedRows(expected);
    }

    private String computeLatestOnAllTypesByDouble() throws Exception {
        final String[] rows = readAllFormattedRows("all_types");
        final int[] ints = readIntColumn("all_types", "a_int");
        final double[] doubles = readDoubleColumn("all_types", "a_double");
        // Light LATEST ON emits winners in key-insertion order (first seen order of each distinct key)
        final LinkedHashMap<Long, Integer> latestByDouble = new LinkedHashMap<>();
        for (int i = 0; i < ints.length; i++) {
            if (ints[i] != Numbers.INT_NULL && ints[i] > -2_000) {
                final double d = doubles[i];
                final long key = Double.isNaN(d)
                        ? Double.doubleToRawLongBits(Double.NaN)
                        : Double.doubleToRawLongBits(d == 0.0 ? 0.0 : d);
                latestByDouble.put(key, i);
            }
        }
        final StringSink expected = new StringSink();
        expected.put(rows[0]);
        for (int idx : latestByDouble.values()) {
            expected.put(rows[idx + 1]);
        }
        return expected.toString();
    }

    private SampleByFillModel computeSampleByFillModel() throws Exception {
        final LongList tsList = new LongList();
        final LongList keyList = new LongList();
        final IntList intList = new IntList();
        final List<String> vcList = new ArrayList<>();
        final List<Double> dblList = new ArrayList<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT ts, a_long, a_int, a_varchar, a_double FROM all_types");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                tsList.add(rec.getTimestamp(0));
                keyList.add(rec.getLong(1));
                intList.add(rec.getInt(2));
                final Utf8Sequence vc = rec.getVarcharA(3);
                vcList.add(vc == null ? null : vc.toString());
                dblList.add(rec.getDouble(4));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        final long step = 3_600_000_000L;
        final long firstBucket = Math.floorDiv(tsList.getQuick(0), step) * step;
        final long lastBucket = Math.floorDiv(tsList.getQuick(tsList.size() - 1), step) * step;
        final int bucketCount = (int) ((lastBucket - firstBucket) / step) + 1;

        final LinkedHashSet<Long> distinctKeys = new LinkedHashSet<>();
        for (int i = 0, n = keyList.size(); i < n; i++) {
            distinctKeys.add(keyList.getQuick(i));
        }
        final long[] keys = new long[distinctKeys.size()];
        final HashMap<Long, Integer> keyToIdx = new HashMap<>(distinctKeys.size() * 2);
        int kPos = 0;
        for (long k : distinctKeys) {
            keys[kPos] = k;
            keyToIdx.put(k, kPos++);
        }
        final int kCount = keys.length;

        // Per-key observed bucket lists
        @SuppressWarnings("unchecked") final List<long[]>[] obsBuckets = new List[kCount]; // [bucketIdx, sumInt (or LONG_NULL)]
        @SuppressWarnings("unchecked") final List<Double>[] obsAvgs = new List[kCount];
        @SuppressWarnings("unchecked") final List<String>[] obsLasts = new List[kCount];
        for (int k = 0; k < kCount; k++) {
            obsBuckets[k] = new ArrayList<>();
            obsAvgs[k] = new ArrayList<>();
            obsLasts[k] = new ArrayList<>();
        }

        // Aggregate per bucket (input is sorted by ts ascending)
        final long[] bSum = new long[kCount];
        final boolean[] bHasSum = new boolean[kCount];
        final double[] bDblSum = new double[kCount];
        final int[] bDblCnt = new int[kCount];
        final String[] bLast = new String[kCount];
        final boolean[] bSeen = new boolean[kCount];
        final IntList touched = new IntList();
        int row = 0;
        final int totalRows = tsList.size();
        for (int b = 0; b < bucketCount; b++) {
            final long bEnd = firstBucket + (b + 1L) * step;
            touched.clear();
            while (row < totalRows && tsList.getQuick(row) < bEnd) {
                final int ki = keyToIdx.get(keyList.getQuick(row));
                if (!bSeen[ki]) {
                    bSeen[ki] = true;
                    bSum[ki] = 0;
                    bHasSum[ki] = false;
                    bDblSum[ki] = 0.0;
                    bDblCnt[ki] = 0;
                    bLast[ki] = null;
                    touched.add(ki);
                }
                final int iv = intList.getQuick(row);
                if (iv != Numbers.INT_NULL) {
                    bSum[ki] += iv;
                    bHasSum[ki] = true;
                }
                final double dv = dblList.get(row);
                if (Numbers.isFinite(dv)) {
                    bDblSum[ki] += dv;
                    bDblCnt[ki]++;
                }
                bLast[ki] = vcList.get(row);
                row++;
            }
            for (int ti = 0, tn = touched.size(); ti < tn; ti++) {
                final int ki = touched.getQuick(ti);
                bSeen[ki] = false;
                obsBuckets[ki].add(new long[]{b, bHasSum[ki] ? bSum[ki] : Numbers.LONG_NULL});
                obsAvgs[ki].add(bDblCnt[ki] > 0 ? bDblSum[ki] / bDblCnt[ki] : Double.NaN);
                obsLasts[ki].add(bLast[ki]);
            }
        }

        // Emit FILL(PREV) and FILL(LINEAR)
        final StringSink prevSink = new StringSink();
        prevSink.put("ts\ta_long\ts\tl\n");
        final StringSink linearSink = new StringSink();
        linearSink.put("ts\ta_long\ts\td\n");
        final int[] obsPtr = new int[kCount];
        final long[] prevSum = new long[kCount];
        Arrays.fill(prevSum, Numbers.LONG_NULL);
        final String[] prevLast = new String[kCount];
        for (int b = 0; b < bucketCount; b++) {
            final long bucketTs = firstBucket + b * step;
            for (int ki = 0; ki < kCount; ki++) {
                final List<long[]> obs = obsBuckets[ki];
                final List<Double> avgs = obsAvgs[ki];
                final List<String> lasts = obsLasts[ki];
                final int m = obs.size();
                int ptr = obsPtr[ki];
                final boolean isObserved = ptr < m && obs.get(ptr)[0] == b;
                final long sPrev;
                final String lPrev;
                final long sLin;
                final double dLin;
                if (isObserved) {
                    sPrev = obs.get(ptr)[1];
                    lPrev = lasts.get(ptr);
                    prevSum[ki] = sPrev;
                    prevLast[ki] = lPrev;
                    sLin = sPrev;
                    dLin = avgs.get(ptr);
                    obsPtr[ki] = ptr + 1;
                } else {
                    sPrev = prevSum[ki];
                    lPrev = prevLast[ki];
                    if (m < 2) {
                        sLin = Numbers.LONG_NULL;
                        dLin = Double.NaN;
                    } else if (ptr == 0) {
                        final long x1 = firstBucket + obs.get(0)[0] * step;
                        final long x2 = firstBucket + obs.get(1)[0] * step;
                        sLin = interpLong(obs.get(0)[1], obs.get(1)[1], x1, x2, bucketTs);
                        dLin = interpDouble(avgs.get(0), avgs.get(1), x1, x2, bucketTs);
                    } else if (ptr < m) {
                        final long x1 = firstBucket + obs.get(ptr - 1)[0] * step;
                        final long x2 = firstBucket + obs.get(ptr)[0] * step;
                        sLin = interpLong(obs.get(ptr - 1)[1], obs.get(ptr)[1], x1, x2, bucketTs);
                        dLin = interpDouble(avgs.get(ptr - 1), avgs.get(ptr), x1, x2, bucketTs);
                    } else {
                        final long x1 = firstBucket + obs.get(m - 2)[0] * step;
                        final long x2 = firstBucket + obs.get(m - 1)[0] * step;
                        final long near = x2 - step;
                        final long y1L = obs.get(m - 2)[1];
                        final long y2L = obs.get(m - 1)[1];
                        final double y1D = avgs.get(m - 2);
                        final double y2D = avgs.get(m - 1);
                        if (near <= x1) {
                            sLin = interpLong(y2L, y1L, x2, x1, bucketTs);
                            dLin = interpDouble(y2D, y1D, x2, x1, bucketTs);
                        } else {
                            final long nearL = interpLong(y1L, y2L, x1, x2, near);
                            final double nearD = interpDouble(y1D, y2D, x1, x2, near);
                            sLin = interpLong(y2L, nearL, x2, near, bucketTs);
                            dLin = interpDouble(y2D, nearD, x2, near, bucketTs);
                        }
                    }
                }
                appendTimestamp(prevSink, bucketTs);
                prevSink.put('\t').put(keys[ki]).put('\t').put(sPrev).put('\t');
                if (lPrev != null) {
                    prevSink.put(lPrev);
                }
                prevSink.put('\n');

                appendTimestamp(linearSink, bucketTs);
                linearSink.put('\t').put(keys[ki]).put('\t').put(sLin).put('\t');
                appendDouble(linearSink, dLin);
                linearSink.put('\n');
            }
        }
        return new SampleByFillModel(kCount, prevSink.toString(), linearSink.toString());
    }

    private String computeSelfLeftJoinDigest() throws Exception {
        final LongList keys = new LongList();
        final LongList prefixHashes = new LongList();
        final LongList suffixHashes = new LongList();
        final LongList powBases = new LongList();
        final HashMap<Long, IntList> bByKey = new HashMap<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT * FROM all_types");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final RecordMetadata meta = factory.getMetadata();
            final Record rec = cursor.getRecord();
            final int aLongCol = meta.getColumnIndex("a_long");
            final int aVarcharCol = meta.getColumnIndex("a_varchar");
            final StringSink prefixSink = new StringSink();
            final StringSink suffixSink = new StringSink();
            int idx = 0;
            while (cursor.hasNext()) {
                final long k = rec.getLong(aLongCol);
                keys.add(k);
                bByKey.computeIfAbsent(k, ignored -> new IntList()).add(idx++);
                prefixSink.clear();
                CursorPrinter.printColumn(rec, meta, aVarcharCol, prefixSink, false, true);
                prefixSink.put('\t');
                long ph = 0;
                for (int i = 0, n = prefixSink.length(); i < n; i++) {
                    ph = 1_000_003L * ph + prefixSink.charAt(i);
                }
                prefixHashes.add(ph);
                suffixSink.clear();
                CursorPrinter.println(rec, meta, suffixSink, true);
                long sh = 0;
                for (int i = 0, n = suffixSink.length(); i < n; i++) {
                    sh = 1_000_003L * sh + suffixSink.charAt(i);
                }
                suffixHashes.add(sh);
                powBases.add(powLong(1_000_003L, suffixSink.length()));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        long count = 0;
        long sum = 0;
        long squares = 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final IntList matches = bByKey.get(keys.getQuick(i));
            final long ph = prefixHashes.getQuick(i);
            for (int m = 0, mn = matches.size(); m < mn; m++) {
                final int j = matches.getQuick(m);
                final long h = ph * powBases.getQuick(j) + suffixHashes.getQuick(j);
                count++;
                sum += h;
                squares += h * h;
            }
        }
        return count + " rows, " + sum + ", " + squares;
    }

    private String[] computeSetOperationMemoryLimitExpected() throws Exception {
        final List<String> vcList = new ArrayList<>();
        final List<String> strList = new ArrayList<>();
        final LongList longList = new LongList();
        final IntList intList = new IntList();
        final List<Boolean> boolList = new ArrayList<>();
        final List<String> symList = new ArrayList<>();
        final LongList tsList = new LongList();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT a_varchar, a_string, a_long, a_int, a_boolean, a_symbol, ts FROM all_types");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final Utf8Sequence vc = rec.getVarcharA(0);
                vcList.add(vc == null ? null : vc.toString());
                final CharSequence st = rec.getStrA(1);
                strList.add(st == null ? null : st.toString());
                longList.add(rec.getLong(2));
                intList.add(rec.getInt(3));
                boolList.add(rec.getBool(4));
                final CharSequence sym = rec.getSymA(5);
                symList.add(sym == null ? null : sym.toString());
                tsList.add(rec.getTimestamp(6));
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        final int n = longList.size();
        final String[] out = new String[5];
        final StringSink sink = new StringSink();

        // 0: UNION (distinct)
        final LinkedHashSet<String> unionSeen = new LinkedHashSet<>();
        sink.put("a_varchar\ta_long\n");
        for (int i = 0; i < n; i++) {
            final String v = vcList.get(i);
            final long l = longList.getQuick(i);
            final String key = (v == null ? "\0" : v) + "\1" + l;
            if (unionSeen.add(key)) {
                sink.put(v == null ? "" : v).put('\t').put(l).put('\n');
            }
        }
        out[0] = sink.toString();

        // Build right set for EXCEPT & INTERSECT ALL: (a_string, a_long) WHERE a_boolean
        final HashSet<String> rightSet = new HashSet<>();
        for (int i = 0; i < n; i++) {
            if (boolList.get(i)) {
                final String st = strList.get(i);
                rightSet.add((st == null ? "\0" : st) + "\1" + longList.getQuick(i));
            }
        }

        // 1: EXCEPT (distinct left rows not in right)
        final LinkedHashSet<String> exceptSeen = new LinkedHashSet<>();
        sink.clear();
        sink.put("a_string\ta_long\n");
        for (int i = 0; i < n; i++) {
            final String st = strList.get(i);
            final long l = longList.getQuick(i);
            final String key = (st == null ? "\0" : st) + "\1" + l;
            if (!rightSet.contains(key) && exceptSeen.add(key)) {
                sink.put(st == null ? "" : st).put('\t').put(l).put('\n');
            }
        }
        out[1] = sink.toString();

        // 2: INTERSECT ALL (semi-join: every left row whose widened (a_string, a_int::LONG) exists in rightSet)
        sink.clear();
        sink.put("a_string\ta_int\n");
        for (int i = 0; i < n; i++) {
            final String st = strList.get(i);
            final int iv = intList.getQuick(i);
            final long widened = iv == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) iv;
            final String key = (st == null ? "\0" : st) + "\1" + widened;
            if (rightSet.contains(key)) {
                sink.put(st == null ? "" : st).put('\t').put(widened).put('\n');
            }
        }
        out[2] = sink.toString();

        // 3: UNION ALL ... ORDER BY ts (each row appears twice consecutively in ts order)
        sink.clear();
        sink.put("a_varchar\tts\n");
        for (int i = 0; i < n; i++) {
            final String v = vcList.get(i);
            final long ts = tsList.getQuick(i);
            for (int copy = 0; copy < 2; copy++) {
                sink.put(v == null ? "" : v).put('\t');
                appendTimestamp(sink, ts);
                sink.put('\n');
            }
        }
        out[3] = sink.toString();

        // 4: a_varchar::SYMBOL a_symbol, a_long UNION ALL a_symbol, a_long
        sink.clear();
        sink.put("a_symbol\ta_long\n");
        for (int i = 0; i < n; i++) {
            final String v = vcList.get(i);
            sink.put(v == null ? "" : v).put('\t').put(longList.getQuick(i)).put('\n');
        }
        for (int i = 0; i < n; i++) {
            final String sym = symList.get(i);
            sink.put(sym == null ? "" : sym).put('\t').put(longList.getQuick(i)).put('\n');
        }
        out[4] = sink.toString();
        return out;
    }

    private String[] readAllFormattedRows(String table) throws Exception {
        final List<String> rows = new ArrayList<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT * FROM " + table);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final RecordMetadata meta = factory.getMetadata();
            final StringSink line = new StringSink();
            CursorPrinter.println(meta, line);
            rows.add(line.toString());
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                line.clear();
                CursorPrinter.println(rec, meta, line);
                rows.add(line.toString());
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        return rows.toArray(new String[0]);
    }

    private double[] readDoubleColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readDoubleColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private int[] readIntColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readIntColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private long[] readLongColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readLongColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private String[] readStrColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readStrColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private String[] readSymColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readSymColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private String[] readVarcharColumn(String table, String col) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readVarcharColumn(compiler, sqlExecutionContext, table, col);
        }
    }

    private static final class BlockJoinExpected {
        final long joined;
        final String sortedRows;
        final long unmatched;

        BlockJoinExpected(String sortedRows, long joined, long unmatched) {
            this.sortedRows = sortedRows;
            this.joined = joined;
            this.unmatched = unmatched;
        }
    }

    private static final class SampleByFillModel {
        final String expectedLinear;
        final String expectedPrev;
        final int keyCount;

        SampleByFillModel(int keyCount, String expectedPrev, String expectedLinear) {
            this.keyCount = keyCount;
            this.expectedPrev = expectedPrev;
            this.expectedLinear = expectedLinear;
        }
    }

    private static final class TemporalPayloadsModel {
        final String[][] mCells;
        final int mCount;
        final double[] mD;
        final String[] mFullRow;
        final int[] mId;
        final String[] mK;
        final int[] mN;
        final String mNullRow = "null\t\tnull\t\t\tnull\t\t\t\t\t\t\t\tnull\t\t\t";
        final String[] mSy;
        final long[] mTs;
        final String[][] sCells;
        final int sCount;
        final double[] sD;
        final String[] sFullRow;
        final int[] sId;
        final HashMap<String, IntList> sIdxByK;
        final IntList[] sIdxByN;
        final String[] sK;
        final boolean[] sLateNonNull;
        final IntList[] sMod3IdxByN;
        final int[] sN;
        final String sNullRow = "null\t\tnull\t\t\tnull\t\t\t\t\t\t\t\tnull\t\t\t\t";
        final String[] sSy;
        final long[] sTs;

        TemporalPayloadsModel(
                LongList mTsList,
                IntList mIdList,
                IntList mNList,
                List<Double> mDList,
                List<String> mKList,
                List<String> mSyList,
                List<String[]> mCellList,
                List<String> mRowList,
                LongList sTsList,
                IntList sIdList,
                IntList sNList,
                List<Double> sDList,
                List<String> sKList,
                List<String> sSyList,
                List<Boolean> sLateNonNullList,
                List<String[]> sCellList,
                List<String> sRowList
        ) {
            this.mCount = mTsList.size();
            this.mTs = new long[mCount];
            this.mId = new int[mCount];
            this.mN = new int[mCount];
            this.mD = new double[mCount];
            for (int i = 0; i < mCount; i++) {
                this.mTs[i] = mTsList.getQuick(i);
                this.mId[i] = mIdList.getQuick(i);
                this.mN[i] = mNList.getQuick(i);
                this.mD[i] = mDList.get(i);
            }
            this.mK = mKList.toArray(new String[0]);
            this.mSy = mSyList.toArray(new String[0]);
            this.mCells = mCellList.toArray(new String[0][]);
            this.mFullRow = mRowList.toArray(new String[0]);

            this.sCount = sTsList.size();
            this.sTs = new long[sCount];
            this.sId = new int[sCount];
            this.sN = new int[sCount];
            this.sD = new double[sCount];
            this.sLateNonNull = new boolean[sCount];
            this.sIdxByK = new HashMap<>();
            this.sIdxByN = new IntList[2_500];
            this.sMod3IdxByN = new IntList[2_500];
            for (int j = 0; j < sCount; j++) {
                this.sTs[j] = sTsList.getQuick(j);
                this.sId[j] = sIdList.getQuick(j);
                this.sN[j] = sNList.getQuick(j);
                this.sD[j] = sDList.get(j);
                this.sLateNonNull[j] = sLateNonNullList.get(j);
                final String sk = sKList.get(j);
                this.sIdxByK.computeIfAbsent(sk, ignored -> new IntList()).add(j);
                final int sn = this.sN[j];
                if (this.sIdxByN[sn] == null) {
                    this.sIdxByN[sn] = new IntList();
                }
                this.sIdxByN[sn].add(j);
                if (this.sId[j] % 3 == 0) {
                    if (this.sMod3IdxByN[sn] == null) {
                        this.sMod3IdxByN[sn] = new IntList();
                    }
                    this.sMod3IdxByN[sn].add(j);
                }
            }
            this.sK = sKList.toArray(new String[0]);
            this.sSy = sSyList.toArray(new String[0]);
            this.sCells = sCellList.toArray(new String[0][]);
            this.sFullRow = sRowList.toArray(new String[0]);
        }
    }
}
