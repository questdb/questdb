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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.window.CadenceFunctionFactory;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.IntBinaryOperator;
import java.util.function.IntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;


public class BatchEngineWindowTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateParCountWindowsKeepSignedKeysAcrossReopens() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32768);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_windows AS (
                        SELECT x id, ((x * 17 % 4096) +
                            CASE WHEN x <= 131072 THEN 0 ELSE ((x-1) / 32768 % 4 - 2) * 4096 END)::INT k,
                            ((x-1) / 32768 * 3600000000L + (x-1) % 32768)::TIMESTAMP ts
                        FROM long_sequence(262144)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, count(*) FROM count_windows WHERE id BETWEEN :lo AND :hi";
            context.getBindVariableService().setLong("lo", 1);
            context.getBindVariableService().setLong("hi", 131072);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory groups = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int phase : new int[]{1, 2, 1}) {
                    final long lo = phase == 1 ? 1 : 131073;
                    final long hi = phase == 1 ? 131072 : 262144;
                    context.getBindVariableService().setLong("lo", lo);
                    context.getBindVariableService().setLong("hi", hi);
                    final Map<Integer, Long> counts = new LinkedHashMap<>();
                    for (long x = lo; x <= hi; x++) {
                        final int k = (int) ((x * 17 % 4096) + (x <= 131072 ? 0 : (((x - 1) / 32768) % 4 - 2) * 4096));
                        counts.merge(k, 1L, Long::sum);
                    }
                    final StringBuilder expected = new StringBuilder("k\tcount\n");
                    for (Map.Entry<Integer, Long> e : counts.entrySet()) {
                        expected.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
                    }
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(groups, context)));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParStreamingWindowResolvesExactPartitionKeysAcrossReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stream_keys (v LONG, i INT, l LONG, s SYMBOL NOCACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, row_number() OVER (PARTITION BY i ORDER BY ts) r, "
                    + "lag(v) OVER (PARTITION BY l ORDER BY ts) prev, "
                    + "row_number() OVER (PARTITION BY s ORDER BY ts) sr, "
                    + "count(*) OVER (PARTITION BY i ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) n FROM stream_keys";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler(); RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final String plan = explainBatch(compiler, sqlExecutionContext, sql);
                Assert.assertTrue(plan, countPlanLines(plan, "Window", 1) > 0);
                final StringSink sink = new StringSink();
                for (int generation = 0; generation < 2; generation++) {
                    execute("TRUNCATE TABLE stream_keys");
                    // The INT and LONG keys include collisions, NULL and a high-cardinality tail. TRUNCATE replaces the symbol dictionary.
                    execute("INSERT INTO stream_keys SELECT x, "
                            + "(CASE WHEN x%41=0 THEN NULL WHEN x>12000 THEN x WHEN x%3=0 THEN (x%12)*64 ELSE x%16 END)::INT, "
                            + "(CASE WHEN x%53=0 THEN NULL WHEN x>12000 THEN x WHEN x%5=0 THEN (x%9)*4294967297L ELSE x%16 END)::LONG, "
                            + "(CASE WHEN x%7=0 THEN NULL ELSE 'g" + generation + "-' || ((x*" + (3 + generation * 2) + ")%11) END)::SYMBOL, "
                            + "(x*1000L)::TIMESTAMP FROM long_sequence(16387)");
                    final Map<Integer, Long> iCount = new LinkedHashMap<>();
                    final Map<Long, Long> lPrev = new LinkedHashMap<>();
                    final Map<String, Long> sCount = new LinkedHashMap<>();
                    final Map<Integer, ArrayDeque<Long>> iWindow = new LinkedHashMap<>();
                    final StringBuilder expected = new StringBuilder("ts\tr\tprev\tsr\tn\n");
                    final StringSink tsSink = new StringSink();
                    for (long x = 1; x <= 16387; x++) {
                        final Integer iKey = x % 41 == 0 ? null : x > 12000 ? (int) x : x % 3 == 0 ? (int) ((x % 12) * 64) : (int) (x % 16);
                        final Long lKey = x % 53 == 0 ? null : x > 12000 ? x : x % 5 == 0 ? (x % 9) * 4294967297L : x % 16;
                        final String sKey = x % 7 == 0 ? null : "g" + generation + "-" + ((x * (3 + generation * 2)) % 11);
                        final long ts = x * 1000L;
                        final long r = iCount.merge(iKey, 1L, Long::sum);
                        final Long prev = lPrev.put(lKey, x);
                        final long sr = sCount.merge(sKey, 1L, Long::sum);
                        final ArrayDeque<Long> q = iWindow.computeIfAbsent(iKey, k -> new ArrayDeque<>());
                        while (!q.isEmpty() && ts - q.peekFirst() > 1_000_000L) {
                            q.pollFirst();
                        }
                        q.addLast(ts);
                        tsSink.clear();
                        MicrosTimestampDriver.INSTANCE.append(tsSink, ts);
                        expected.append(tsSink).append('\t').append(r).append('\t')
                                .append(prev == null ? "null" : prev).append('\t').append(sr).append('\t').append(q.size()).append('\n');
                    }
                    final String expectedStr = expected.toString();
                    for (long limit : new long[]{0, 1, 64L << 20}) {
                        if (limit == 1) {
                            Assert.assertNull(memoryFloorRows(factory, sqlExecutionContext, limit, sink));
                        } else {
                            Assert.assertNotNull(memoryFloorRows(factory, sqlExecutionContext, limit, sink));
                            TestUtils.assertEquals(expectedStr, sink);
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateSeqPercentilesFailAsCellErrors() throws Exception {
        // an exact percentile outside [0, 1], an array of percentiles that is NULL, and a sparkline over inverted bounds
        // or of a width below 1 are errors of the cells of the groups with values, which fail the rows that read them,
        // and fail nothing when no row reads them
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 2_000, "HOUR"));
            bindVariableService.clear();
            bindVariableService.setDouble(0, 2.0);
            final String[][] failures = {
                    {"SELECT k, percentile_cont(d, 1.5) FROM seq", "[29] invalid percentile [expected=range(0.0, 1.0), actual=1.5]", "k\tpercentile_cont\n"},
                    {"SELECT percentile_disc(l, -0.5) FROM seq", "[26] invalid percentile [expected=range(0.0, 1.0), actual=-0.5]", "percentile_disc\nnull\n"},
                    {"SELECT k, quantile_disc(d, $1) FROM seq", "[27] invalid percentile [expected=range(0.0, 1.0), actual=2.0]", "k\tquantile_disc\n"},
                    {"SELECT k, percentile_cont(d, ARRAY[0.5, 1.5]) FROM seq", "[34] invalid percentile [expected=range(0.0, 1.0), actual=1.5]", "k\tpercentile_cont\n"},
                    {"SELECT k, percentile_disc(d, NULL::DOUBLE[]) FROM seq", "[33] percentile array must not be NULL", "k\tpercentile_disc\n"},
                    {"SELECT approx_percentile(p, ARRAY[0.5, NULL]) FROM seq", "[33] invalid percentile [expected=range(0.0, 1.0), actual=NaN]", "approx_percentile\nnull\n"},
                    {"SELECT k, sparkline(d, 10, 5, 3) FROM seq", "[20] sparkline() min must not exceed max [min=10.0, max=5.0]", "k\tsparkline\n"},
                    {"SELECT k, sparkline(d, 0, 10, 0) FROM seq", "[30] width must be a positive integer", "k\tsparkline\n"}
            };
            for (String[] failure : failures) {
                TestUtils.assertContains(failure[0], batchFailureWithPosition(failure[0]), failure[1]);
                Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                // no group has values, or no row reads the failing cells
                final String emptySql = failure[0].replace("FROM seq", "FROM seq WHERE id < 0");
                assertBatchExact(emptySql, failure[2]);
                Assert.assertEquals(emptySql, 0, aggregateKernelLegacyCalls(emptySql));
                if (failure[0].startsWith("SELECT k")) {
                    assertBatchExact("SELECT k FROM (" + failure[0] + ") WHERE k < 0", "k\n");
                }
            }
        });
    }

    @Test
    public void testAggregateTextCountsVarcharInEveryWindowFrame() throws Exception {
        // count() of a VARCHAR counts the values other than NULL, an empty one included, in every frame shape, streamed
        // and over sorted rows, partitioned and not, of a column, of a STRING it converts and of a computed value
        assertMemoryLeak(() -> {
            createAggregateTextTable("at", 3_000);
            final RefTable at = loadTable("SELECT id, k, d, vc, st, ts FROM at");
            final int n = at.rowCount;
            final String[] idText = at.text("id");
            final long[] kVals = at.longs("k");
            final double[] dVals = at.doubles("d");
            final long[] idVals = at.longs("id");
            final long[] tsVals = at.longs("ts");
            final boolean[] vcNulls = at.nulls("vc");
            final boolean[] stNulls = at.nulls("st");
            final boolean[] condNulls = new boolean[n];
            for (int r = 0; r < n; r++) {
                condNulls[r] = !(kVals[r] > 2) || vcNulls[r];
            }
            final String[] frames = {"", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    " ROWS BETWEEN 2 PRECEDING AND 4 FOLLOWING", " ROWS BETWEEN CURRENT ROW AND CURRENT ROW", " ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING",
                    " ROWS BETWEEN 5 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    " RANGE BETWEEN 10 SECOND PRECEDING AND CURRENT ROW", " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"};
            final String[] windows = {"PARTITION BY k ORDER BY ts", "ORDER BY ts", "PARTITION BY k ORDER BY d, id", "PARTITION BY k", ""};
            for (String window : windows) {
                final boolean partitioned = window.startsWith("PARTITION BY");
                final boolean hasOrder = window.contains("ORDER BY");
                final IntFunction<Object> partKey = partitioned ? r -> kVals[r] : null;
                final IntBinaryOperator orderCmp = window.endsWith("ORDER BY d, id")
                        ? (a, b) -> {
                    final int c = RefWindow.cmpDouble(dVals[a], dVals[b], true);
                    return c != 0 ? c : RefWindow.cmpLong(idVals[a], idVals[b], true);
                }
                        : null;
                final int[][] parts = RefWindow.partitionAndSort(n, partKey, orderCmp);
                for (String frame : frames) {
                    if (!frame.isEmpty() && (!hasOrder || frame.contains("SECOND") && !window.endsWith("ORDER BY ts")
                            || frame.contains("RANGE BETWEEN UNBOUNDED") && !partitioned)) {
                        continue;
                    }
                    final RefWindow.Frame refFrame = switch (frame) {
                        case "" -> hasOrder ? RefWindow.Frame.running() : RefWindow.Frame.whole();
                        case " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" -> RefWindow.Frame.running();
                        case " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW" -> RefWindow.Frame.rows(-3, 0);
                        case " ROWS BETWEEN 2 PRECEDING AND 4 FOLLOWING" -> RefWindow.Frame.rows(-2, 4);
                        case " ROWS BETWEEN CURRENT ROW AND CURRENT ROW" -> RefWindow.Frame.rows(0, 0);
                        case " ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING" -> RefWindow.Frame.rows(-1, -3);
                        case " ROWS BETWEEN 5 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW" ->
                                RefWindow.Frame.rows(-5, 0, true);
                        case " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                             " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" -> RefWindow.Frame.whole();
                        case " RANGE BETWEEN 10 SECOND PRECEDING AND CURRENT ROW" ->
                                RefWindow.Frame.timeRange(-10_000_000L, 0, false);
                        default -> throw new AssertionError(frame);
                    };
                    final String over = " OVER (" + window + frame + ")";
                    final String sql = "SELECT id, count(vc)" + over + " c, count(st)" + over + " cs, count(CASE WHEN k > 2 THEN vc END)" + over + " cc FROM at";
                    final String expected = buildTable("id\tc\tcs\tcc", n,
                            idText,
                            RefWindow.countCol(n, parts, refFrame, tsVals, vcNulls),
                            RefWindow.countCol(n, parts, refFrame, tsVals, stNulls),
                            RefWindow.countCol(n, parts, refFrame, tsVals, condNulls));
                    assertBatchExact(sql, expected);
                }
            }
            // the rows of k = 1 below id 30, whose VARCHAR is empty at id 1 and NULL at id 8, then of other values
            withQueryEngine(QueryEngine.BATCH, () ->
                    assertQuery("SELECT id, count(vc) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) c FROM at WHERE id % 7 = 1 AND id < 30")
                            .noRandomAccess()
                            .returns("""
                                    id\tc
                                    1\t1
                                    8\t1
                                    15\t1
                                    22\t2
                                    29\t2
                                    """));
        });
    }

    @Test
    public void testAggregateTextWindowArrayResultsInParallelSurviveSorts() throws Exception {
        // the drivers evaluate partitions of a window of array results, among them a partition without values, whose
        // results stay NULL, and a sort above the window carries them, as it does serially
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wp AS (SELECT x id, (x % 97)::INT k, CASE WHEN x % 97 = 0 THEN NULL ELSE rnd_double() END d,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final RefTable wp = loadTable(compiler, context, "SELECT id, k, d FROM wp");
            final int n = wp.rowCount;
            final long[] ids = wp.longs("id");
            final long[] ks = wp.longs("k");
            final double[] ds = wp.doubles("d");
            final int[][] partsAll = RefWindow.partition(n, r -> ks[r]);
            final String[] q1 = RefWindow.percentileArray(n, partsAll, RefWindow.Frame.whole(), null, ds, new double[]{0.1, 0.9}, true);
            final int[] descOrder = new int[n];
            for (int i = 0; i < n; i++) {
                descOrder[i] = n - 1 - i;
            }
            final String sql1 = "SELECT id, quantile_cont(d, ARRAY[0.1, 0.9]) OVER (PARTITION BY k) q FROM wp ORDER BY id DESC";
            final String expected1 = buildTableOrdered("id\tq", descOrder, wp.text("id"), q1);
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(sql1, expected1, printBatch(compiler, context, sql1));
            }

            final IntList kept = new IntList();
            for (int r = 0; r < n; r++) {
                if (ids[r] % 3 > 0) {
                    kept.add(r);
                }
            }
            final int m = kept.size();
            final long[] fIds = new long[m];
            final long[] fKs = new long[m];
            final double[] fDs = new double[m];
            final String[] fIdText = new String[m];
            final String[] fKText = new String[m];
            for (int i = 0; i < m; i++) {
                final int r = kept.getQuick(i);
                fIds[i] = ids[r];
                fKs[i] = ks[r];
                fDs[i] = ds[r];
                fIdText[i] = wp.text("id")[r];
                fKText[i] = wp.text("k")[r];
            }
            final int[][] partsFiltered = RefWindow.partition(m, r -> fKs[r]);
            final String[] q2 = RefWindow.percentileArray(m, partsFiltered, RefWindow.Frame.whole(), null, fDs, new double[]{0.5}, false);
            final int[] order2 = RefWindow.sortedOrder(m, (a, b) -> {
                final int c = Long.compare(fKs[a], fKs[b]);
                return c != 0 ? c : Long.compare(fIds[a], fIds[b]);
            });
            final String sql2 = "SELECT id, k, percentile_disc(d, ARRAY[0.5]) OVER (PARTITION BY k) q FROM wp WHERE id % 3 > 0 ORDER BY k, id";
            final String expected2 = buildTableOrdered("id\tk\tq", order2, fIdText, fKText, q2);
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(sql2, expected2, printBatch(compiler, context, sql2));
            }
        });
    }

    @Test
    public void testAggregateTextWindowArrayResultsSurviveSorts() throws Exception {
        // a window's array results come out in the layout of a column whatever the order its kernels write them in: a
        // partition's percentiles go to its rows, which the input scatters, and the rows of a partition without values
        // stay NULL; a sort, which copies the values of runs of consecutive rows as one range, carries them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wa AS (SELECT * FROM (SELECT x - 1 r FROM long_sequence(10) UNION ALL SELECT NULL UNION ALL SELECT NULL UNION ALL SELECT NULL))");
            assertBatch("SELECT r % 2 k, r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY 1, 2", """
                    k\tr\tq
                    null\tnull\tnull
                    null\tnull\tnull
                    null\tnull\tnull
                    0\t0\t[2.0,6.0]
                    0\t2\t[2.0,6.0]
                    0\t4\t[2.0,6.0]
                    0\t6\t[2.0,6.0]
                    0\t8\t[2.0,6.0]
                    1\t1\t[3.0,7.0]
                    1\t3\t[3.0,7.0]
                    1\t5\t[3.0,7.0]
                    1\t7\t[3.0,7.0]
                    1\t9\t[3.0,7.0]
                    """, null);
            assertBatch("SELECT r, quantile_disc(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY r DESC", """
                    r\tq
                    9\t[3.0,7.0]
                    8\t[2.0,6.0]
                    7\t[3.0,7.0]
                    6\t[2.0,6.0]
                    5\t[3.0,7.0]
                    4\t[2.0,6.0]
                    3\t[3.0,7.0]
                    2\t[2.0,6.0]
                    1\t[3.0,7.0]
                    0\t[2.0,6.0]
                    null\tnull
                    null\tnull
                    null\tnull
                    """, null);
            assertBatch("SELECT r, percentile_cont(r, ARRAY[0.5]) OVER (PARTITION BY r % 3) q FROM wa ORDER BY r", """
                    r\tq
                    null\tnull
                    null\tnull
                    null\tnull
                    0\t[4.5]
                    1\t[4.0]
                    2\t[5.0]
                    3\t[4.5]
                    4\t[4.0]
                    5\t[5.0]
                    6\t[4.5]
                    7\t[4.0]
                    8\t[5.0]
                    9\t[4.5]
                    """, null);
            assertBatch("SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa", """
                    r\tq
                    0\t[2.0,6.0]
                    1\t[3.0,7.0]
                    2\t[2.0,6.0]
                    3\t[3.0,7.0]
                    4\t[2.0,6.0]
                    5\t[3.0,7.0]
                    6\t[2.0,6.0]
                    7\t[3.0,7.0]
                    8\t[2.0,6.0]
                    9\t[3.0,7.0]
                    null\tnull
                    null\tnull
                    null\tnull
                    """, null);
            assertBatch("SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER () q FROM wa ORDER BY r DESC", """
                    r\tq
                    9\t[2.25,6.75]
                    8\t[2.25,6.75]
                    7\t[2.25,6.75]
                    6\t[2.25,6.75]
                    5\t[2.25,6.75]
                    4\t[2.25,6.75]
                    3\t[2.25,6.75]
                    2\t[2.25,6.75]
                    1\t[2.25,6.75]
                    0\t[2.25,6.75]
                    null\t[2.25,6.75]
                    null\t[2.25,6.75]
                    null\t[2.25,6.75]
                    """, null);
            // the quartiles of the even values 0 to 8 are 2.0 and 6.0, of the odd ones 3.0 and 7.0; the partition of the
            // NULLs has no value
            assertBatch("SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY r DESC", """
                    r\tq
                    9\t[3.0,7.0]
                    8\t[2.0,6.0]
                    7\t[3.0,7.0]
                    6\t[2.0,6.0]
                    5\t[3.0,7.0]
                    4\t[2.0,6.0]
                    3\t[3.0,7.0]
                    2\t[2.0,6.0]
                    1\t[3.0,7.0]
                    0\t[2.0,6.0]
                    null\tnull
                    null\tnull
                    null\tnull
                    """, null);
            // the arrays of an aggregate under a sort
            assertBatch("SELECT r % 2 k, array_agg(r) a FROM wa ORDER BY k", """
                    k\ta
                    null\t[null,null,null]
                    0\t[0.0,2.0,4.0,6.0,8.0]
                    1\t[1.0,3.0,5.0,7.0,9.0]
                    """, null);
        });
    }

    @Test
    public void testAggregateTimestampGetterUsesOnlyDemandedTextInSamplesAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE uuid_text AS (SELECT id, s, s::VARCHAR v, s::SYMBOL sym,"
                    + " '10000000-0000-0000-0000-000000000001'::UUID u, ts FROM (SELECT x id,"
                    + " CASE WHEN x IN (1,4,31) THEN '1970-01-02T00:00:00.987654321Z' ELSE 'outside' END s,"
                    + " (x*1_000_000)::TIMESTAMP ts FROM long_sequence(40))) TIMESTAMP(ts)");
            execute("CREATE TABLE uuid_probes AS (SELECT ts FROM uuid_text WHERE id IN (1,4,31)) TIMESTAMP(ts)");
            for (String value : new String[]{"s", "v", "sym"}) {
                final String sampleSql = "SELECT ts, arg_max(" + value + ",u) stamp FROM uuid_text WHERE id IN (1,4,31)"
                        + " SAMPLE BY 10s ALIGN TO FIRST OBSERVATION";
                assertBatch(sampleSql, """
                        ts\tstamp
                        1970-01-01T00:00:01.000000Z\t1970-01-02T00:00:00.987654321Z
                        1970-01-01T00:00:31.000000Z\t1970-01-02T00:00:00.987654321Z
                        """, "ts");
                Assert.assertEquals(sampleSql, 0, aggregateKernelLegacyCalls(sampleSql));
                final String filterSql = "SELECT arg_min(" + value + ",u) FILTER (WHERE id IN (1,4,31)) stamp FROM uuid_text";
                assertBatch(filterSql, """
                        stamp
                        1970-01-02T00:00:00.987654321Z
                        """, null);
                Assert.assertEquals(filterSql, 0, aggregateKernelLegacyCalls(filterSql));
                final String windowJoinSql = "SELECT m.ts, arg_max(t." + value + ",t.u) stamp FROM uuid_probes m WINDOW JOIN uuid_text t"
                        + " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                assertBatch(windowJoinSql, """
                        ts\tstamp
                        1970-01-01T00:00:01.000000Z\t1970-01-02T00:00:00.987654321Z
                        1970-01-01T00:00:04.000000Z\t1970-01-02T00:00:00.987654321Z
                        1970-01-01T00:00:31.000000Z\t1970-01-02T00:00:00.987654321Z
                        """, "ts");
                Assert.assertEquals(windowJoinSql, 0, aggregateKernelLegacyCalls(windowJoinSql));
                assertBatchFails("SELECT arg_max(" + value + ",u) FROM uuid_text WHERE id=2", "outside");
            }
        });
    }

    @Test
    public void testCachedWindowEvaluatesWholePartitionsOnWorkers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-window", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("create table wp as (select x, (case when x % 11 = 0 then null else 'p' || (x % 37) end)::symbol k, "
                    + "(x%17)::int v, ('long shared string prefix ' || (x%13))::varchar label from long_sequence(12347))", context);
            final String sql = "select x, k, rank() over (partition by k order by label) r, "
                    + "percent_rank() over (partition by k order by v desc) p, "
                    + "lead(x) over (partition by k order by v) l from wp";
            final int n = 12347;
            final String[] xText = new String[n];
            final String[] kText = new String[n];
            final boolean[] kNull = new boolean[n];
            final int[] vVals = new int[n];
            final String[] labels = new String[n];
            for (int r = 0; r < n; r++) {
                final long x = r + 1L;
                xText[r] = Long.toString(x);
                kNull[r] = x % 11 == 0;
                kText[r] = kNull[r] ? "" : "p" + (x % 37);
                vVals[r] = (int) (x % 17);
                labels[r] = "long shared string prefix " + (x % 13);
            }
            final IntFunction<Object> partKey = r -> kNull[r] ? null : kText[r];
            final int[][] byLabel = RefWindow.partitionAndSort(n, partKey, (a, b) -> labels[a].compareTo(labels[b]));
            final int[][] byVDesc = RefWindow.partitionAndSort(n, partKey, (a, b) -> Integer.compare(vVals[b], vVals[a]));
            final String[] rankCol = RefWindow.rank(n, byLabel, (a, b) -> labels[a].compareTo(labels[b]));
            final String[] pctCol = RefWindow.percentRank(n, byVDesc, (a, b) -> Integer.compare(vVals[b], vVals[a]));
            // lead() over a sorted ORDER BY mirrors to lag() over the reversed ORDER BY (ties kept in input order)
            final String[] leadCol = RefWindow.lagLead(n, byVDesc, false, 1, false, new boolean[n], xText, "null");
            final String expected = buildTable("x\tk\tr\tp\tl", n, xText, kText, rankCol, pctCol, leadCol);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            try (RecordCursorFactory factory = select(compiler, sql, context)) {
                // cancels at each check of a worker in turn: as it keeps, sorts, evaluates and returns the rows
                final Thread owner = Thread.currentThread();
                int cancellations = 0;
                int cancelAt = 1;
                for (int runs = 0; runs < 10_000; runs++) {
                    final AtomicInteger checks = new AtomicInteger();
                    final int checkToCancel = cancelAt;
                    ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public int getState(long millis, long fd) {
                            final boolean isDue = Thread.currentThread() != owner && checks.incrementAndGet() == checkToCancel;
                            return isDue ? STATE_CANCELLED : super.getState(millis, fd);
                        }
                    });
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        cancellations++;
                    } finally {
                        ((SqlExecutionContextImpl) context).with(previous);
                    }
                    Assert.assertNull(context.getMemoryTracker());
                    if (checks.get() >= cancelAt) {
                        cancelAt++;
                    } else if (cancellations > 0) {
                        break;
                    }
                    // else this thread computed all rows before a worker started
                }
                Assert.assertTrue("no worker evaluated the window", cancellations > 0);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    cursor.hasNext();
                    Assert.fail("expected memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCurrentRowWindowOrdinalsReadEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE vals AS (SELECT x, ((x-1)%2)::INT k, ((x-1)/2)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (String key : new String[]{"", "PARTITION BY k ", "PARTITION BY (x-1)/2 "}) {
                    for (String frame : new String[]{"ROWS CURRENT ROW", "RANGE CURRENT ROW"}) {
                        for (String function : new String[]{"first_value($)", "first_value($) IGNORE NULLS", "nth_value($,1)", "nth_value($,2)"}) {
                            final boolean unreachable = frame.startsWith("ROWS") && function.equals("nth_value($,2)");
                            final String query = "SELECT x," + function + " OVER (" + key + "ORDER BY ts " + frame + ") result FROM vals LIMIT 6";
                            final String value = "CASE WHEN x <> 3 THEN x::DECIMAL(24,0) END";
                            final boolean peerWindow = frame.startsWith("RANGE") && !key.equals("PARTITION BY k ");
                            final String expected;
                            if (!peerWindow) {
                                expected = function.equals("nth_value($,2)")
                                        ? "x\tresult\n1\t\n2\t\n3\t\n4\t\n5\t\n6\t\n"
                                        : "x\tresult\n1\t1\n2\t2\n3\t\n4\t4\n5\t5\n6\t6\n";
                            } else {
                                expected = switch (function) {
                                    case "first_value($)", "nth_value($,1)" ->
                                            "x\tresult\n1\t1\n2\t1\n3\t\n4\t\n5\t5\n6\t5\n";
                                    case "first_value($) IGNORE NULLS" ->
                                            "x\tresult\n1\t1\n2\t1\n3\t\n4\t4\n5\t5\n6\t5\n";
                                    case "nth_value($,2)" -> "x\tresult\n1\t\n2\t2\n3\t\n4\t4\n5\t\n6\t6\n";
                                    default -> throw new AssertionError(function);
                                };
                            }
                            for (int trigger : new int[]{2, 5, 7}) {
                                final String expr = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                        + " OR wait_wal_table('waiting')) THEN " + value + " END";
                                final String sql = query.replace("$", expr);
                                execute("INSERT INTO waiting VALUES (" + trigger + ")");
                                TestLatchedCounterFunctionFactory.reset(null);
                                final StringSink actual = new StringSink();
                                final int waits = pollFilterBatches(sql, new IntList(), actual);
                                Assert.assertTrue(sql, waits == 1 || waits == 0 && (unreachable || trigger > 6));
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                                drainWalQueue();
                            }
                            final String plain = query.replace("$", "CASE WHEN rnd_long(1,20,0)>0 AND test_latched_counter() THEN " + value + " END");
                            final Rnd random = new Rnd(421, 17);
                            sqlExecutionContext.setRandom(random);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink actual = new StringSink();
                            Assert.assertEquals(0, pollFilterBatches(plain, new IntList(), actual));
                            TestUtils.assertEquals(plain, expected, actual);
                            Assert.assertTrue(plain, TestLatchedCounterFunctionFactory.getCount() <= 8);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                sqlExecutionContext.setRandom(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDecodeWindowBackwardScanDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-backward", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of four row groups in pages of 16 KiB; c became VARCHAR after its day became parquet, whose
            // file keeps it INT
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s, x::INT c,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            final String forward = "SELECT x, d, v, s, c, ts FROM t";
            final String sql = forward + " ORDER BY ts DESC";
            final int totalRows = 65_537;
            final String[] forwardRows = new String[totalRows];
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= 65_536; x++) {
                final String xs = Integer.toString(x);
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                forwardRows[x - 1] = xs + '\t' + (x * 0.5) + '\t' + rpad(xs, x % 60, '.') + "\ts" + (x % 17) + '\t' + xs + '\t' + tsSink + '\n';
            }
            forwardRows[65_536] = "0\tnull\t\t\t\t1970-01-02T00:00:00.000000Z\n";
            final StringBuilder forwardExpected = new StringBuilder("x\td\tv\ts\tc\tts\n");
            for (String row : forwardRows) {
                forwardExpected.append(row);
            }
            final StringBuilder descExpected = new StringBuilder("x\td\tv\ts\tc\tts\n");
            for (int i = totalRows - 1; i >= 0; i--) {
                descExpected.append(forwardRows[i]);
            }
            final String expected = descExpected.toString();
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // a forward read decompresses each page of the day once
                final long pages = decodeEvidence(compiler, context, forward, forwardExpected.toString()).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("pages " + pages, pages >= 4 * 6);
                for (long limit : new long[]{0, 1L << 40, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                    final long windows = evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    if (limit == 4L << 20) {
                        // a small limit splits each frame into windows of a batch, from its last rows down
                        Assert.assertEquals(4 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), windows);
                    } else {
                        Assert.assertTrue("windows " + windows, windows > 4 && windows < 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                    }
                    // the windows descend and decompress the pages a forward read does, each once
                    Assert.assertEquals(pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
                final StringBuilder limit10 = new StringBuilder("x\td\tv\ts\tc\tts\n");
                for (int i = 0; i < 10; i++) {
                    limit10.append(forwardRows[totalRows - 1 - i]);
                }
                decodeEvidence(compiler, context, sql + " LIMIT 10", limit10.toString());
                final StringBuilder limitNeg10 = new StringBuilder("x\td\tv\ts\tc\tts\n");
                for (int i = 9; i >= 0; i--) {
                    limitNeg10.append(forwardRows[i]);
                }
                decodeEvidence(compiler, context, sql + " LIMIT -10", limitNeg10.toString());
                final StringBuilder limitSlice = new StringBuilder("x\td\tv\ts\tc\tts\n");
                for (int i = 20_000; i < 20_010; i++) {
                    limitSlice.append(forwardRows[totalRows - 1 - i]);
                }
                decodeEvidence(compiler, context, sql + " LIMIT 20_000, 20_010", limitSlice.toString());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowBackwardSparseScanCopiesNothing() throws Exception {
        // the drivers the test awaits park as the gather is full, not for a read
        readOnTheDriver();
        final int frameRows = 8192;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-backward-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(" + 16 * frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            // a backward scan decodes descending windows: the filter reads x of a window, its one row survives and decodes
            // packed, and the window's storage goes to the next window
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 8192 = 1 ORDER BY ts DESC", context).getRecordCursorFactory()) {
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final PlanAnalysis evidence = metrics.metrics();
                    // the windows after the first of each driver, whose filter samples its selectivity and whose batch
                    // reads it, pack the x of their row
                    Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) >= (16 - 4) * Long.BYTES);
                    // the queued batches keep the first window of each of the four drivers, the x of a frame, and the
                    // packed rows of the others
                    final long peakRetained = evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES);
                    Assert.assertTrue("retained " + peakRetained, peakRetained < 5L * frameRows * Long.BYTES);
                    // what stays besides is the memory of a released window each parked driver decodes its next one into
                    Assert.assertTrue(Unsafe.getMemUsedByTag(tag) - before < 5L * frameRows * Long.BYTES);
                    for (long expected = 15L * frameRows + 1; expected > 0; expected -= frameRows) {
                        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                        Assert.assertEquals(expected > frameRows, cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testDecodeWindowCancelAndFailureReleaseLiveLeases() throws Exception {
        final int frameRows = 16_384;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-cleanup", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 100, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, v FROM t WHERE test_latched_counter()";
            final StringBuilder expectedBuilder = new StringBuilder("x\tv\n");
            for (int x = 1; x <= 65_536; x++) {
                final String xs = Integer.toString(x);
                expectedBuilder.append(xs).append('\t').append(rpad(xs, 100, 'w')).append('\n');
            }
            expectedBuilder.append("0\t\n");
            final String expected = expectedBuilder.toString();
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // windows of a batch: each frame's storage is eight windows the queued batches keep
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // a consumer that stops after its first row while the drivers wait with queued windows
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    Assert.assertTrue(Unsafe.getMemUsedByTag(tag) > before);
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS) > 1);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                // a query cancelled while the drivers wait with queued windows
                final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    breaker.cancel();
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "cancelled by user");
                } finally {
                    ((SqlExecutionContextImpl) context).with(previous);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            }
            // a failure in a later window of a frame, while batches of the windows before it are queued
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) == 3 * frameRows + 5_000) {
                        throw CairoException.nonCritical().put("window failure");
                    }
                    return true;
                }
            });
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "window failure");
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                // the query reads every row once the failure is gone
                TestLatchedCounterFunctionFactory.reset(null);
                TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testDecodeWindowConvertedColumnTopsMatchLegacy() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-tops", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // i, s and b join after 10_000 rows, inside the fifth window of the first frame; they change type after their
            // day became parquet, whose file keeps the type they had, so the batches read them converted
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE t ADD COLUMN i INT", context);
            engine.execute("ALTER TABLE t ADD COLUMN s SHORT", context);
            engine.execute("ALTER TABLE t ADD COLUMN b BOOLEAN", context);
            engine.execute("ALTER TABLE t ADD COLUMN v VARCHAR", context);
            engine.execute("""
                    INSERT INTO t
                        SELECT x + 10_000, timestamp_sequence(10_000_000_000, 1_000_000),
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 31)::INT END, (x % 300)::SHORT, x % 3 = 0,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 1_000)::VARCHAR END
                        FROM long_sequence(55_536)""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN i TYPE VARCHAR", context);
            engine.execute("ALTER TABLE t ALTER COLUMN s TYPE STRING", context);
            engine.execute("ALTER TABLE t ALTER COLUMN b TYPE VARCHAR", context);
            engine.execute("ALTER TABLE t ALTER COLUMN v TYPE INT", context);
            Assert.assertEquals(1, count(compiler, context, "SELECT * FROM table_partitions('t') WHERE isParquet"));
            final StringBuilder allExpected = new StringBuilder("x\ti\ts\tb\tv\tts\n");
            final StringBuilder filteredExpected = new StringBuilder("x\ti\ts\tb\tv\n");
            final StringSink tsSink = new StringSink();
            long countI = 0;
            long countS = 0;
            long sumLenB = 0;
            long sumV = 0;
            for (int x = 1; x <= 65_536; x++) {
                final String iStr;
                final String sStr;
                final String bStr;
                final String vStr;
                if (x <= 10_000) {
                    iStr = "";
                    sStr = "";
                    bStr = "";
                    vStr = "null";
                    // length(NULL::VARCHAR) returns -1 in QuestDB
                    sumLenB--;
                } else {
                    final int k = x - 10_000;
                    iStr = k % 7 == 0 ? "" : Integer.toString(k * 31);
                    sStr = Integer.toString(k % 300);
                    final boolean b = k % 3 == 0;
                    bStr = Boolean.toString(b);
                    vStr = k % 5 == 0 ? "null" : Integer.toString(k % 1_000);
                    if (k % 7 != 0) {
                        countI++;
                    }
                    countS++;
                    sumLenB += b ? 4 : 5;
                    if (k % 5 != 0) {
                        sumV += k % 1_000;
                    }
                }
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                allExpected.append(x).append('\t').append(iStr).append('\t').append(sStr).append('\t')
                        .append(bStr).append('\t').append(vStr).append('\t').append(tsSink).append('\n');
                if (x % 997 == 3) {
                    filteredExpected.append(x).append('\t').append(iStr).append('\t').append(sStr).append('\t')
                            .append(bStr).append('\t').append(vStr).append('\n');
                }
            }
            allExpected.append("0\t\t0\tfalse\tnull\t1970-01-02T00:00:00.000000Z\n");
            countS++;
            sumLenB += 5;
            final String aggExpected = "count\tcount1\tcount2\tsum\tsum1\n65537\t" + countI + '\t' + countS + '\t' + sumLenB + '\t' + sumV + '\n';
            final String[][] checks = {
                    {"SELECT x, i, s, b, v, ts FROM t", allExpected.toString()},
                    {"SELECT x, i, s, b, v FROM t WHERE x % 997 = 3", filteredExpected.toString()},
                    {"SELECT count(*), count(i), count(s), sum(length(b)), sum(v) FROM t", aggExpected}
            };
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (long limit : new long[]{0, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (String[] check : checks) {
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, check[0], check[1]);
                        Assert.assertTrue(check[0], evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > (limit == 0 ? 0 : 4));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-pages", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of four row groups in pages of 16 KiB; c became VARCHAR after its day became parquet, whose
            // file keeps it INT
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s, x::INT c,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            final String sql = "SELECT x, d, v, s, c, ts FROM t";
            final StringBuilder expectedBuilder = new StringBuilder("x\td\tv\ts\tc\tts\n");
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= 65_536; x++) {
                final String xs = Integer.toString(x);
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                expectedBuilder.append(xs).append('\t').append(x * 0.5).append('\t').append(rpad(xs, x % 60, '.'))
                        .append("\ts").append(x % 17).append('\t').append(xs).append('\t').append(tsSink).append('\n');
            }
            expectedBuilder.append("0\tnull\t\t\t\t1970-01-02T00:00:00.000000Z\n");
            final String expected = expectedBuilder.toString();
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // without a memory limit, the server default, and under a large one, a driver decodes the first batch of
                // its first frame, which measures the bytes of a row, and the rest of a frame in few windows
                for (long limit : new long[]{0, 1L << 40}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    final long windows = unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    Assert.assertTrue("windows " + windows, windows > 4 && windows < 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                    // the pages of each frame's six chunks
                    Assert.assertTrue("pages " + unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) >= 4 * 6);
                    // a small limit splits each frame into windows of a batch, which decompress the same pages
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertEquals(4 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                    Assert.assertEquals(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowDeferredIndexRowsStayWithinASlot() throws Exception {
        final int frameRows = 262_144;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        // Keep the single 262,144-row row group intact as one frame so key 'a' exceeds one 64-lease gather slot.
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-deferred", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(s)", "INDEX(s TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    // a parquet day of one row group, whose key 'a' takes 63 rows in 64
                    engine.execute("CREATE TABLE t AS (SELECT x, CASE WHEN x % 64 = 0 THEN 'b' ELSE 'a' END::SYMBOL s, x::TIMESTAMP ts "
                            + "FROM long_sequence(" + frameRows + ")), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'b', '1970-01-02')", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    // in key order the index scan of a day hands the row ids of a parquet frame to a fetch; the row ids of
                    // 'a' would take 1 MiB at once, and a slot of the gather holds at most 64 batches of them
                    final String sql = "SELECT x, s FROM t WHERE s IN ('a', 'b') AND ts IN '1970-01-01' ORDER BY s, ts";
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "order: s, ts");
                    final StringBuilder expectedBuilder = new StringBuilder("x\ts\n");
                    for (int x = 1; x <= frameRows; x++) {
                        if (x % 64 != 0) {
                            expectedBuilder.append(x).append("\ta\n");
                        }
                    }
                    for (int x = 64; x <= frameRows; x += 64) {
                        expectedBuilder.append(x).append("\tb\n");
                    }
                    final String expected = expectedBuilder.toString();
                    final long selectedBytes = (long) (frameRows - frameRows / 64) * Integer.BYTES;
                    for (long limit : new long[]{0, 64L << 20}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                        Assert.assertTrue(index + " limit " + limit + " retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES),
                                evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < selectedBytes);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowExternalFileDecompressesEachPageOnce() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("decode-window-external", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE e AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::VARCHAR s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    )""", context);
            // four row groups of compressed pages of 16 KiB
            writeCompressedParquet(engine, "e", "e.parquet", 16_384, 16 * 1024);
            final StringBuilder q0 = new StringBuilder("x\td\tv\ts\tts\n");
            final StringBuilder q1 = new StringBuilder("x\tv\n");
            final StringBuilder q2 = new StringBuilder("x\tv\n");
            final StringBuilder q3 = new StringBuilder("x\tv\n");
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= 65_536; x++) {
                final String xs = Integer.toString(x);
                final String v = rpad(xs, x % 60, '.');
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 1_000_000L);
                q0.append(xs).append('\t').append(x * 0.5).append('\t').append(v).append("\ts").append(x % 17).append('\t').append(tsSink).append('\n');
                if (x % 3 == 0) {
                    q1.append(xs).append('\t').append(v).append('\n');
                }
                if (x <= 10) {
                    q2.append(xs).append('\t').append(v).append('\n');
                }
                if (x > 65_526) {
                    q3.append(xs).append('\t').append(v).append('\n');
                }
            }
            final String[][] queries = {
                    {"SELECT x, d, v, s, ts FROM read_parquet('e.parquet')", q0.toString()},
                    {"SELECT x, v FROM read_parquet('e.parquet') WHERE x % 3 = 0", q1.toString()},
                    {"SELECT x, v FROM read_parquet('e.parquet') LIMIT 10", q2.toString()},
                    {"SELECT x, v FROM read_parquet('e.parquet') LIMIT -10", q3.toString()}
            };
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i][0];
                    final String expected = queries[i][1];
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    // a small limit splits each row group into windows of a batch, which decompress the same pages
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertTrue(sql, windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0);
                    if (i == 0) {
                        Assert.assertTrue(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) >= 4 * 5);
                        Assert.assertEquals(4 * 16_384 / BatchRuntime.BATCH_ROW_COUNT, windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                        Assert.assertEquals(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowHeadsAdvanceWhenTheSharedAheadCapacityIsFull() throws Exception {
        final int frameRows = 8_192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-ahead", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String table : new String[]{"a", "b"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x, rpad(x::VARCHAR, 64, 'w')::VARCHAR v, (x * 2)::TIMESTAMP ts "
                        + "FROM long_sequence(" + 16 * frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + table + " (x, ts) VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            // the merge holds the head of both gathers, whose windows run ahead into the capacity they share
            final String sql = "SELECT ts, x, v FROM (SELECT ts, x, v FROM a UNION ALL SELECT ts, x, v FROM b) ORDER BY ts";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            engine.getBatchTestHooks().setParallelMergeDeclined(true);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Merge Union All");
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final MemoryTracker tracker = context.getMemoryTracker();
                    final long ahead = tracker.getBudget().getGatherAheadBytes();
                    // the windows ahead of both heads stay within the quarter of the limit the exchanges share
                    Assert.assertTrue("ahead " + ahead, ahead > 0 && ahead <= tracker.getLimit() / 4);
                    long rows = 1;
                    long previous = Long.MIN_VALUE;
                    while (cursor.hasNext()) {
                        final long ts = cursor.getRecord().getTimestamp(0);
                        Assert.assertTrue(ts >= previous);
                        previous = ts;
                        rows++;
                    }
                    Assert.assertEquals(2 * (16L * frameRows + 1), rows);
                    Assert.assertEquals(0, tracker.getBudget().getGatherAheadBytes());
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS) > 2 * 16);
                    // producers that waited for the shared capacity resumed when the other exchange released some
                    final long aheadWakes = metrics.get(PlanAnalysis.Metric.AHEAD_WAKES);
                    Assert.assertTrue("wakes " + aheadWakes, aheadWakes > 0);
                }
            } finally {
                engine.getBatchTestHooks().setParallelMergeDeclined(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDecodeWindowIndexReadsDecompressEachPageOnce() throws Exception {
        final int frameRows = 65_536;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-index", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(s)", "INDEX(s TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    // a parquet day of two row groups; 'a' is every 8th row, 'b' every 64th, 'd' most rows of a run in
                    // each row group, and c became VARCHAR after the day became parquet
                    engine.execute("""
                            CREATE TABLE t AS (
                                SELECT x, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v,
                                    CASE WHEN x % 8 = 0 THEN 'a' WHEN x % 64 = 63 THEN 'b'
                                        WHEN x % 65_536 BETWEEN 30_000 AND 36_000 THEN 'd' ELSE 'c' END::SYMBOL s, x::INT c,
                                    timestamp_sequence('1970-01-01', 500_000) ts
                                FROM long_sequence(131_072)
                            ), """ + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    // the native day holds no selected row, whose batch would read its storage of selected rows
                    engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'c', '1970-01-02')", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    // every page of the day holds rows of 'a' and of 'b', which a scan decompresses once
                    final String scan = "SELECT x, v, s, c, ts FROM t";
                    final String header = "x\tv\ts\tc\tts\n";
                    final StringBuilder scanExp = new StringBuilder(header);
                    final List<String> aRows = new ArrayList<>();
                    final List<String> bRows = new ArrayList<>();
                    final StringBuilder abExp = new StringBuilder(header);
                    final StringBuilder dExp = new StringBuilder(header);
                    final StringSink tsSink = new StringSink();
                    for (int x = 1; x <= 131_072; x++) {
                        final String xs = Integer.toString(x);
                        final String s = x % 8 == 0 ? "a" : x % 64 == 63 ? "b" : (x % 65_536 >= 30_000 && x % 65_536 <= 36_000) ? "d" : "c";
                        tsSink.clear();
                        MicrosTimestampDriver.INSTANCE.append(tsSink, (x - 1L) * 500_000L);
                        final String row = xs + '\t' + rpad(xs, x % 60, '.') + '\t' + s + '\t' + xs + '\t' + tsSink + '\n';
                        scanExp.append(row);
                        if (s.equals("a")) {
                            aRows.add(row);
                            abExp.append(row);
                        } else if (s.equals("b")) {
                            bRows.add(row);
                            abExp.append(row);
                        } else if (s.equals("d")) {
                            dExp.append(row);
                        }
                    }
                    scanExp.append("0\t\tc\t\t1970-01-02T00:00:00.000000Z\n");
                    final StringBuilder aExp = new StringBuilder(header);
                    final StringBuilder aDescExp = new StringBuilder(header);
                    for (String row : aRows) {
                        aExp.append(row);
                    }
                    for (int i = aRows.size() - 1; i >= 0; i--) {
                        aDescExp.append(aRows.get(i));
                    }
                    final StringBuilder bExp = new StringBuilder(header);
                    for (String row : bRows) {
                        bExp.append(row);
                    }
                    final StringBuilder aLim5 = new StringBuilder(header);
                    for (int i = 0; i < 5; i++) {
                        aLim5.append(aRows.get(i));
                    }
                    final StringBuilder aLimNeg5 = new StringBuilder(header);
                    for (int i = aRows.size() - 5; i < aRows.size(); i++) {
                        aLimNeg5.append(aRows.get(i));
                    }
                    final StringBuilder bDescLim7 = new StringBuilder(header);
                    for (int i = bRows.size() - 1; i >= bRows.size() - 7; i--) {
                        bDescLim7.append(bRows.get(i));
                    }
                    final String latestAbExp = header + bRows.get(bRows.size() - 1) + aRows.get(aRows.size() - 1);
                    final long pages = decodeEvidence(compiler, context, scan, scanExp.toString()).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final String[][] everyPage = {
                            {scan + " WHERE s = 'a'", aExp.toString()},
                            {scan + " WHERE s = 'b'", bExp.toString()},
                            {scan + " WHERE s = 'a' ORDER BY ts DESC", aDescExp.toString()}
                    };
                    // in key order the scan defers the rows of a parquet frame to a fetch, which copies them
                    final String deferred = scan + " WHERE s IN ('a', 'b')";
                    final String deferredExp = abExp.toString();
                    final String[][] queries = {
                            {scan + " WHERE s IN ('a', 'b') ORDER BY ts", deferredExp},
                            {scan + " WHERE s = 'a' LIMIT 5", aLim5.toString()},
                            {scan + " WHERE s = 'a' LIMIT -5", aLimNeg5.toString()},
                            {scan + " WHERE s = 'b' ORDER BY ts DESC LIMIT 7", bDescLim7.toString()},
                            {scan + " WHERE s IN ('a', 'b') LATEST ON ts PARTITION BY s", latestAbExp}
                    };
                    final String run = scan + " WHERE s = 'd'";
                    final String runExp = dExp.toString();
                    for (long limit : new long[]{0, 4L << 20}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        for (String[] check : everyPage) {
                            final PlanAnalysis evidence = decodeEvidence(compiler, context, check[0], check[1]);
                            // the selected rows decode in windows of packed rows, which keep no frame and copy no batch
                            Assert.assertTrue(index + ": " + check[0] + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                            Assert.assertEquals(index + ": " + check[0], pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                        }
                        for (String[] check : queries) {
                            decodeEvidence(compiler, context, check[0], check[1]);
                        }
                        decodeEvidence(compiler, context, deferred, deferredExp);
                        // the windows of a run of rows are dense: their VARCHAR values stay in their pages
                        final PlanAnalysis dense = decodeEvidence(compiler, context, run, runExp);
                        Assert.assertTrue(index + " windows " + dense.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), dense.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                        Assert.assertEquals(index, 0, dense.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                    }
                    // under a limit a window holds a batch of packed rows: the queued batches keep at most the windows
                    // of a slot
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, everyPage[0][0], everyPage[0][1]);
                    Assert.assertTrue("retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < (4L << 20) / 4);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowKeyFilterOverNativeFramesReleasesReadRows() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("decode-window-key-filter", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // one native frame, a morsel, whose key 'a' takes three rows in four: the index scan samples the key and
            // reads the frame with the key as a filter
            engine.execute("CREATE TABLE t AS (SELECT x, CASE WHEN x % 4 = 0 THEN 'b' ELSE 'a' END::SYMBOL s, x::TIMESTAMP ts "
                    + "FROM long_sequence(100_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = "SELECT x FROM t WHERE s = 'a'";
            final StringBuilder expectedBuilder = new StringBuilder("x\n");
            final StringBuilder backwardBuilder = new StringBuilder("x\n");
            for (int x = 1; x <= 100_000; x++) {
                if (x % 4 != 0) {
                    expectedBuilder.append(x).append('\n');
                }
            }
            for (int x = 100_000; x >= 1; x--) {
                if (x % 4 != 0) {
                    backwardBuilder.append(x).append('\n');
                }
            }
            final String expected = expectedBuilder.toString();
            final int selected = 75_000;
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            context.changePageFrameSizes(1_000_000, 1_000_000);
            TestUtils.assertContains(explainBatch(compiler, context, sql), "sampled rows, threshold 1/4");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final StringSink actual = new StringSink();
                CursorPrinter.println(factory.getMetadata(), actual);
                Assert.assertTrue(cursor.hasNext());
                // every batch of the morsel waits in the gather
                awaitDriversParked(pool);
                final MemoryTracker tracker = context.getMemoryTracker();
                final long queued = tracker.getUsed();
                long held = -1;
                int rows = 0;
                do {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    if (++rows == selected) {
                        held = tracker.getUsed();
                    }
                } while (cursor.hasNext());
                TestUtils.assertEquals(sql, expected, actual);
                // each batch holds the rows it selected, which the consumer releases with it: at the last row the batches
                // before it have let go of theirs
                Assert.assertTrue("released " + (queued - held), held >= 0 && queued - held >= (long) selected * Integer.BYTES / 2);
            } finally {
                context.restoreToDefaultPageFrameSizes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            // a backward read selects the rows of each batch from the end of the frame
            final String backward = sql + " ORDER BY ts DESC";
            TestUtils.assertContains(explainBatch(compiler, context, backward), "sampled rows, threshold 1/4");
            decodeEvidence(compiler, context, backward, backwardBuilder.toString());
            // a day written before the key column existed reads its rows as the NULL key, as do NULL values
            engine.execute("CREATE TABLE u (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO u SELECT x, x::TIMESTAMP FROM long_sequence(1_000)", context);
            engine.execute("ALTER TABLE u ADD COLUMN s SYMBOL INDEX", context);
            engine.execute("INSERT INTO u SELECT x, '1970-01-02'::TIMESTAMP + x, CASE WHEN x % 8 = 0 THEN NULL WHEN x % 8 = 4 THEN 'b' ELSE 'a' END "
                    + "FROM long_sequence(8_000)", context);
            final StringBuilder uOnlyA = new StringBuilder("x\ts\n");
            final StringBuilder uAOrNull = new StringBuilder("x\ts\n");
            for (int x = 1; x <= 1_000; x++) {
                uAOrNull.append(x).append("\t\n");
            }
            for (int x = 1; x <= 8_000; x++) {
                // CASE ... THEN NULL ... ELSE 'a' END has type CHAR, whose NULL (char 0) is stored as symbol "\0", not SQL NULL
                if (x % 8 != 0 && x % 8 != 4) {
                    uOnlyA.append(x).append("\ta\n");
                    uAOrNull.append(x).append("\ta\n");
                }
            }
            for (String[] check : new String[][]{{"s = 'a'", uOnlyA.toString()}, {"s IN ('a', NULL)", uAOrNull.toString()}}) {
                final String nulls = "SELECT x, s FROM u WHERE " + check[0];
                TestUtils.assertContains(explainBatch(compiler, context, nulls), "sampled rows, threshold 1/");
                decodeEvidence(compiler, context, nulls, check[1]);
            }
        });
    }

    @Test
    public void testDecodeWindowLatestCandidatesKeepOnlyTheirWinners() throws Exception {
        final int frameRows = 8192;
        final int frameCount = 16;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        // a winner is one row of x, k, v and ts
        final long rowBytes = 3L * Long.BYTES + Integer.BYTES;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4 * 1024);
        // eight drivers claim up to 32 morsels ahead of the gather's head, every morsel of the query, so the others
        // complete while the head waits, whichever thread evaluates it
        final TestWorkerPool pool = new TestWorkerPool("decode-window-latest", 8, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // frame i of the parquet day holds the rows of key ki alone; the native day holds no key the query reads
            engine.execute("CREATE TABLE t AS (SELECT x, ('k' || ((x - 1) / " + frameRows + "))::SYMBOL k, x * 3 v, x::TIMESTAMP ts "
                    + "FROM long_sequence(" + frameCount * frameRows + ")), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, 'z', 0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final StringSink keys = new StringSink();
            for (int i = 0; i < frameCount; i++) {
                keys.put(i == 0 ? "'k" : ", 'k").put(i).put('\'');
            }
            // a LATEST ON whose candidate predicate reads columns of a parquet frame evaluates its candidates over the
            // columns it decodes for them, and decodes its winners packed, so no batch holds the decoded frame. No row
            // of the newest frame, the head of the gather, passes the predicate, which row group statistics cannot prune
            final String sql = "SELECT x, k, v, ts FROM t WHERE k IN (" + keys + ") AND test_latched_counter() AND (x - 1) / "
                    + frameRows + " < " + (frameCount - 1) + " LATEST ON ts PARTITION BY k";
            final StringBuilder expectedBuilder = new StringBuilder("x\tk\tv\tts\n");
            final StringSink tsSink = new StringSink();
            for (int f = 0; f < frameCount - 1; f++) {
                final long winX = (f + 1L) * frameRows;
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, winX);
                expectedBuilder.append(winX).append("\tk").append(f).append('\t').append(winX * 3).append('\t').append(tsSink).append('\n');
            }
            final String expected = expectedBuilder.toString();
            final long before = Unsafe.getMemUsedByTag(tag);
            final AtomicReference<PlanAnalysis> runningMetrics = new AtomicReference<>();
            final AtomicLong decodedWhileHeadWaits = new AtomicLong(-1);
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            // the evaluation of the head waits until the drivers have decoded the winner of every other frame and let go
            // of the columns they decoded for their candidates, while the consumer waits for the head
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) > (frameCount - 1) * frameRows && decodedWhileHeadWaits.get() < 0) {
                        final long deadline = System.nanoTime() + 10_000_000_000L;
                        while (runningMetrics.get().getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) < frameCount - 1
                                || Unsafe.getMemUsedByTag(tag) - before >= 2L * frameRows * rowBytes) {
                            if (System.nanoTime() > deadline) {
                                isGuardFired.set(true);
                                break;
                            }
                            Os.pause();
                        }
                        decodedWhileHeadWaits.set(Unsafe.getMemUsedByTag(tag) - before);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                try (BatchMetrics metrics = BatchMetrics.open()) {
                    runningMetrics.set(metrics.metrics());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                }
                TestUtils.assertEquals(sql, expected, actual);
                // the queued winners of the 15 frames below the head hold their packed rows alone: what is decoded is the
                // head's candidate column, where 15 frames whose decoded columns the winners read would hold 15 frames
                Assert.assertFalse("decoded " + decodedWhileHeadWaits.get(), isGuardFired.get());
                Assert.assertTrue("decoded " + decodedWhileHeadWaits.get(), decodedWhileHeadWaits.get() >= 0);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));

            // 16_384 keys in a parquet frame of 32_768 rows in pages of 512 rows: the candidates decode the columns their
            // predicate reads and the winners the others in packed windows, which decompress each page once however many
            // windows a limit splits them into, as a scan of those columns does
            final int keyCount = 16_384;
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2 * keyCount);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(k)", "INDEX(k TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS u", context);
                    engine.execute("DROP TABLE IF EXISTS n", context);
                    engine.execute("CREATE TABLE u AS (SELECT x, ('k' || (x % " + keyCount + "))::SYMBOL k, rpad(x::VARCHAR, 40, 'v')::VARCHAR v, "
                            + "x::TIMESTAMP ts FROM long_sequence(" + 2 * keyCount + ")), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("CREATE TABLE n AS (SELECT * FROM u), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO u (x, k, ts) VALUES (0, 'k1', '1970-01-02')", context);
                    engine.execute("ALTER TABLE u CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    // the index reads the latest candidates of every key, whose predicate fails the newest row of a key in
                    // three or more, whose winner is an older row; the native day holds the winner of k1
                    final StringSink allKeys = new StringSink();
                    for (int i = 0; i < keyCount; i++) {
                        allKeys.put(i == 0 ? "'k" : ", 'k").put(i).put('\'');
                    }
                    // a predicate over a LONG, one over a LONG, a VARCHAR and the SYMBOL key, whose winners copy the
                    // values of those columns, and one over every column the read decodes, which leaves the winners
                    // nothing to decode
                    final String[][] shapes = {
                            {"x, k, v, ts", "x % 3 <> 0"},
                            {"x, k, v, ts", "x % 3 <> 0 AND v NOT LIKE '%5v%' AND k <> 'k5'"},
                            {"x, k, ts", "x % 3 <> 0 AND ts::LONG % 7 <> 0 AND k <> 'k5'"}
                    };
                    for (int shapeIdx = 0; shapeIdx < shapes.length; shapeIdx++) {
                        final String[] shape = shapes[shapeIdx];
                        final String predicate = shape[1];
                        final String latest = " WHERE k IN (" + allKeys + ") AND " + predicate + " LATEST ON ts PARTITION BY k";
                        final String parquet = "SELECT " + shape[0] + " FROM u" + latest;
                        TestUtils.assertContains(explainBatch(compiler, context, parquet), "Index Scan");
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        final String scan = "SELECT " + shape[0] + " FROM u WHERE ts IN '1970-01-01'";
                        final boolean hasV = shape[0].contains(", v,");
                        final String header = hasV ? "x\tk\tv\tts\n" : "x\tk\tts\n";
                        final StringBuilder scanExp = new StringBuilder(header);
                        final int[] latestX = new int[keyCount];
                        for (int x = 1; x <= 2 * keyCount; x++) {
                            final int kIdx = x % keyCount;
                            final String xs = Integer.toString(x);
                            final String v = hasV ? rpad(xs, 40, 'v') : null;
                            tsSink.clear();
                            MicrosTimestampDriver.INSTANCE.append(tsSink, x);
                            scanExp.append(xs).append("\tk").append(kIdx);
                            if (hasV) {
                                scanExp.append('\t').append(v);
                            }
                            scanExp.append('\t').append(tsSink).append('\n');
                            final boolean matches = switch (shapeIdx) {
                                case 0 -> x % 3 != 0;
                                case 1 -> x % 3 != 0 && !v.contains("5v") && kIdx != 5;
                                case 2 -> x % 3 != 0 && x % 7 != 0 && kIdx != 5;
                                default -> throw new AssertionError(shapeIdx);
                            };
                            if (matches) {
                                latestX[kIdx] = x;
                            }
                        }
                        final IntList winners = new IntList(keyCount);
                        for (int kIdx = 0; kIdx < keyCount; kIdx++) {
                            if (latestX[kIdx] > 0) {
                                winners.add(latestX[kIdx]);
                            }
                        }
                        winners.sortGroups(1);
                        final StringBuilder latestExp = new StringBuilder(header);
                        for (int i = 0, m = winners.size(); i < m; i++) {
                            final int x = winners.getQuick(i);
                            final String xs = Integer.toString(x);
                            tsSink.clear();
                            MicrosTimestampDriver.INSTANCE.append(tsSink, x);
                            latestExp.append(xs).append("\tk").append(x % keyCount);
                            if (hasV) {
                                latestExp.append('\t').append(rpad(xs, 40, 'v'));
                            }
                            latestExp.append('\t').append(tsSink).append('\n');
                        }
                        final String latestExpected = latestExp.toString();
                        final long pages = decodeEvidence(compiler, context, scan, scanExp.toString()).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        final String nativeLatest = "SELECT " + shape[0] + " FROM n" + latest;
                        for (long limit : new long[]{0, 16L << 20}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            final PlanAnalysis evidence = decodeEvidence(compiler, context, parquet, latestExpected);
                            // the first window takes a batch of the winners, the next the rest or what a limit allows
                            Assert.assertTrue(index + " " + predicate + " limit " + limit + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS),
                                    evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                            Assert.assertEquals(index + " " + predicate + " limit " + limit, pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                            decodeEvidence(compiler, context, nativeLatest, latestExpected);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowOversizedValueTravelsAsTheHead() throws Exception {
        final int frameRows = 8_192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-oversized", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // one value of 600_000 bytes in the third frame of a parquet day
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, CASE WHEN x = 20_000 THEN rpad('v', 600_000, 'w') ELSE 'v' END::VARCHAR v,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // a window of the gather takes about 50 KiB under this limit; the window that holds the value takes more
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory factory = compiler.compile("SELECT x, v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    for (long x = 1; x <= 40_000; x++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, cursor.getRecord().getLong(0));
                        Assert.assertEquals(x == 20_000 ? 600_000 : 1, cursor.getRecord().getVarcharSize(1));
                    }
                    // the row of the native day, whose v is NULL
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(0, cursor.getRecord().getLong(0));
                    Assert.assertEquals(-1, cursor.getRecord().getVarcharSize(1));
                    Assert.assertFalse(cursor.hasNext());
                }
                // a value above the query's limit fails as any allocation over it does
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try (RecordCursorFactory factory = compiler.compile("SELECT x, v FROM t", context).getRecordCursorFactory();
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
            }
        });
    }

    @Test
    public void testDecodeWindowPayloadPartFailureReleasesItsStorage() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16_384);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-part-failure", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a chunk of v is one page of 64 MiB, which the payload of the first part of a window decompresses
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 4_000, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 100_000) ts
                        FROM long_sequence(32_768)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, v FROM t WHERE x % 2 = 0";
            final StringBuilder expectedBuilder = new StringBuilder("x\tv\n");
            for (int x = 2; x <= 32_768; x += 2) {
                final String xs = Integer.toString(x);
                expectedBuilder.append(xs).append('\t').append(rpad(xs, 4_000, 'w')).append('\n');
            }
            expectedBuilder.append("0\t\n");
            final String expected = expectedBuilder.toString();
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                        Assert.fail("the payload fits the limit");
                    } catch (CairoException e) {
                        // the decode's own failure, which the release of the part's storage keeps
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded [workload=QUERY");
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            // nothing the failed executions decoded stays, and the table reads again
            decodeEvidence(compiler, context, sql, expected);
        });
    }

    @Test
    public void testDecodeWindowSparseFilterCopiesOnlyKeptRows() throws Exception {
        final int frameRows = 32_768;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a: one frame of 4_096 rows, which a filtered scan decodes in one window
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT x, x * 2 y, x * 3 z, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            // t: eight frames with a VARCHAR payload, and c converted from INT to VARCHAR
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 2 y, rpad(x::VARCHAR, (x % 40)::INT, '.')::VARCHAR v, x::INT c,
                            timestamp_sequence('1970-01-01', 100_000) ts
                        FROM long_sequence(262_144)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            for (String table : new String[]{"a", "t"}) {
                engine.execute("INSERT INTO " + table + " (x, ts) VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            // the filter reads x first; a window that keeps at most a quarter of its rows decodes their payload
            // packed, and its batches copy the 8 bytes of x of each of their rows, while a denser window copies nothing
            final StringBuilder aMod4 = new StringBuilder("x\ty\tz\n");
            final StringBuilder aMod4Or2 = new StringBuilder("x\ty\tz\n");
            final StringBuilder aMod2 = new StringBuilder("x\ty\tz\n");
            for (int x = 1; x <= 4_096; x++) {
                final String row = x + "\t" + (x * 2) + "\t" + (x * 3) + '\n';
                if (x % 4 == 1) {
                    aMod4.append(row);
                    aMod4Or2.append(row);
                } else if (x == 2) {
                    aMod4Or2.append(row);
                }
                if (x % 2 == 1) {
                    aMod2.append(row);
                }
            }
            final String[][] fixedWidth = {
                    // 1_024 rows of 4_096, a quarter: packs
                    {"SELECT x, y, z FROM a WHERE x % 4 = 1", Long.toString(1_024 * Long.BYTES), aMod4.toString()},
                    // 1_025 rows, more than a quarter: dense
                    {"SELECT x, y, z FROM a WHERE x % 4 = 1 OR x = 2", "0", aMod4Or2.toString()},
                    // half the rows: dense
                    {"SELECT x, y, z FROM a WHERE x % 2 = 1", "0", aMod2.toString()}
            };
            for (String[] query : fixedWidth) {
                final PlanAnalysis evidence = decodeEvidence(compiler, context, query[0], query[2]);
                Assert.assertEquals(query[0], Long.parseLong(query[1]), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            }
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            final long limit = 8L << 20;
            try {
                // one row of each frame survives: a packed window copies its x and the bytes of its v out of the page
                final String sparse = "SELECT x, y, v, c FROM t WHERE x % 32_768 = 1";
                final StringBuilder sparseExp = new StringBuilder("x\ty\tv\tc\n");
                long copiedBytes = 0;
                for (int x = 1; x <= 262_144; x += 32_768) {
                    final String xs = Integer.toString(x);
                    final String v = rpad(xs, x % 40, '.');
                    sparseExp.append(xs).append('\t').append(x * 2L).append('\t').append(v).append('\t').append(xs).append('\n');
                    copiedBytes += 8L + v.length();
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                PlanAnalysis evidence = decodeEvidence(compiler, context, sparse, sparseExp.toString());
                Assert.assertEquals(copiedBytes, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 8);
                // the queued batches keep their packed rows, not the x of their windows
                Assert.assertTrue("retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < (long) frameRows * Long.BYTES);
                // half the rows survive: the windows the filter reads first stay dense and copy nothing
                final String dense = "SELECT x, y, v, c FROM t WHERE x % 2 = 0";
                final StringBuilder denseExp = new StringBuilder("x\ty\tv\tc\n");
                for (int x = 2; x <= 262_144; x += 2) {
                    final String xs = Integer.toString(x);
                    denseExp.append(xs).append('\t').append(x * 2L).append('\t').append(rpad(xs, x % 40, '.')).append('\t').append(xs).append('\n');
                }
                denseExp.append("0\tnull\t\t\n");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                evidence = decodeEvidence(compiler, context, dense, denseExp.toString());
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowSparseFilterLeavesAbsentColumnsUncopied() throws Exception {
        final int frameRows = 4_096;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        assertMemoryLeak(() -> {
            // one Parquet frame, which a filtered scan decodes in one window, and b, added after the conversion, which the
            // frame does not hold
            execute("CREATE TABLE t AS (SELECT x, x * 2 y, x * 3 z, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence("
                    + frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            execute("ALTER TABLE t ADD COLUMN b INT");
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                // the filter reads x and b first; a window that keeps at most a quarter of its rows copies the 8 bytes of
                // x of each row it keeps into its batches, and leaves b absent, while a denser window copies nothing
                final StringBuilder mod4Asc = new StringBuilder("x\ty\tz\n");
                final StringBuilder mod4Desc = new StringBuilder("x\ty\tz\n");
                final StringBuilder mod2Asc = new StringBuilder("x\ty\tz\n");
                final StringBuilder mod2Desc = new StringBuilder("x\ty\tz\n");
                final StringBuilder allRows = new StringBuilder("x\ty\tz\n");
                for (int x = 1; x <= frameRows; x++) {
                    final String row = x + "\t" + (x * 2) + "\t" + (x * 3) + '\n';
                    allRows.append(row);
                    if (x % 4 == 1) {
                        mod4Asc.append(row);
                    }
                    if (x % 2 == 1) {
                        mod2Asc.append(row);
                    }
                }
                allRows.append("0\tnull\tnull\n");
                for (int x = frameRows; x >= 1; x--) {
                    final String row = x + "\t" + (x * 2) + "\t" + (x * 3) + '\n';
                    if (x % 4 == 1) {
                        mod4Desc.append(row);
                    }
                    if (x % 2 == 1) {
                        mod2Desc.append(row);
                    }
                }
                final String[][] queries = {
                        {"SELECT x, y, z FROM t WHERE x % 4 = 1 AND b IS NULL", Long.toString(frameRows / 4 * Long.BYTES), mod4Asc.toString()},
                        {"SELECT x, y, z FROM t WHERE x % 4 = 1 AND b IS NULL ORDER BY ts DESC", Long.toString(frameRows / 4 * Long.BYTES), mod4Desc.toString()},
                        {"SELECT x, y, z FROM t WHERE x % 2 = 1 AND b IS NULL", "0", mod2Asc.toString()},
                        {"SELECT x, y, z FROM t WHERE x % 2 = 1 AND b IS NULL ORDER BY ts DESC", "0", mod2Desc.toString()},
                        // b alone keeps every row: dense
                        {"SELECT x, y, z FROM t WHERE b IS NULL", "0", allRows.toString()}
                };
                for (String[] query : queries) {
                    final PlanAnalysis evidence = decodeEvidence(compiler, serial, query[0], query[2]);
                    Assert.assertEquals(query[0], 1 + nativeRowWindows(), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                    Assert.assertEquals(query[0], Long.parseLong(query[1]), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                }
            }
        });
    }

    @Test
    public void testDecodeWindowSparseFilterPayloadDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-sparse-pages", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // four row groups in pages of 16 KiB; s is dictionary-encoded
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // a scan decompresses every page of x, v and s once
            final String scan = "SELECT x, v, s FROM t";
            final StringBuilder scanExp = new StringBuilder("x\tv\ts\n");
            final StringBuilder mod5Exp = new StringBuilder("x\tv\ts\n");
            final StringBuilder lastExp = new StringBuilder("x\tv\ts\n");
            long mod5Count = 0;
            for (int x = 1; x <= 65_536; x++) {
                final String xs = Integer.toString(x);
                final String row = xs + '\t' + rpad(xs, x % 60, '.') + "\ts" + (x % 17) + '\n';
                scanExp.append(row);
                if (x % 5 == 0) {
                    mod5Exp.append(row);
                    mod5Count++;
                }
                if (x % 16_384 == 0) {
                    lastExp.append(row);
                }
            }
            scanExp.append("0\t\t\n");
            mod5Exp.append("0\t\t\n");
            mod5Count++;
            lastExp.append("0\t\t\n");
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final long pages = decodeEvidence(compiler, context, scan, scanExp.toString()).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("pages " + pages, pages >= 4 * 3);
                // the filter reads x first and keeps a row in five, so every window is sparse and every page of v and s
                // holds kept rows: the windows decompress the pages of x, and their packed payload those of v and s,
                // once, however many windows a limit splits the frames into
                final String sql = scan + " WHERE x % 5 = 0";
                final String expected = mod5Exp.toString();
                // a count reads x alone, whose windows decode no payload, and a filter that keeps the last row of each
                // frame decodes windows that keep nothing before it, whose rows the estimate of v sizes
                final String count = "SELECT count() FROM t WHERE x % 5 = 0";
                final String countExpected = "count\n" + mod5Count + "\n";
                final String last = scan + " WHERE x % 16_384 = 0";
                final String lastExpected = lastExp.toString();
                for (long limit : new long[]{0, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertTrue("limit " + limit + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 4);
                    Assert.assertTrue("limit " + limit + " packed " + evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) > 0);
                    Assert.assertEquals("limit " + limit, pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                    decodeEvidence(compiler, context, count, countExpected);
                    final long lastWindows = decodeEvidence(compiler, context, last, lastExpected).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    // under the limit a window of a filter that has kept no row yet takes a batch: the rows its budget
                    // holds were each kept, whose payload the estimate of v sizes
                    Assert.assertTrue("windows " + lastWindows, limit == 0 || lastWindows >= 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowTakesTheRowsThatWouldNotFillABatch() throws Exception {
        // a frame of four batches and 1_808 rows
        final int frameRows = 10_000;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-tail", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, (x % 30)::INT, '.')::VARCHAR v, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the first window of the morsel takes a batch, which measures the bytes of a row before the next window is
            // sized; the next takes the rest of the frame, which the budget allows: in whole batches it would leave
            // the last 1_808 rows to a window of their own
            final StringBuilder allExp = new StringBuilder("x\tv\n");
            final StringBuilder mod1000Exp = new StringBuilder("x\tv\n");
            for (int x = 1; x <= 10_000; x++) {
                final String xs = Integer.toString(x);
                final String row = xs + '\t' + rpad(xs, x % 30, '.') + '\n';
                allExp.append(row);
                if (x % 1_000 == 1) {
                    mod1000Exp.append(row);
                }
            }
            allExp.append("0\t\n");
            String sql = "SELECT x, v FROM t";
            Assert.assertEquals(2 + nativeRowWindows(), decodeEvidence(compiler, context, sql, allExp.toString()).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
            // a filter that reads its columns first brings no batch sooner from a window of a batch: the first window
            // takes the rows the estimate of a row allows, the whole frame
            sql = "SELECT x, v FROM t WHERE x % 1_000 = 1";
            Assert.assertEquals(1 + nativeRowWindows(), decodeEvidence(compiler, context, sql, mod1000Exp.toString()).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
        });
    }

    @Test
    public void testDecodeWindowWindowFunctionsDecodeTheirEarlyColumnsInWindows() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-early", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, (x * 7 % 1_000) * 0.5 d, rpad((x % 9)::VARCHAR, 40, 'p')::VARCHAR payload,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (id, k, d, ts) VALUES (0, 1, 0.5, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the windows read k, d and id first, and fetch the payload of the rows they emit
            final int totalRows = 65_537;
            final long[] ids = new long[totalRows];
            final int[] ks = new int[totalRows];
            final double[] ds = new double[totalRows];
            final String[] idText = new String[totalRows];
            final String[] payloads = new String[totalRows];
            for (int r = 0; r < 65_536; r++) {
                final int x = r + 1;
                ids[r] = x;
                ks[r] = x % 5;
                ds[r] = (x * 7 % 1_000) * 0.5;
                idText[r] = Integer.toString(x);
                payloads[r] = rpad(Integer.toString(x % 9), 40, 'p');
            }
            ids[65_536] = 0;
            ks[65_536] = 1;
            ds[65_536] = 0.5;
            idText[65_536] = "0";
            payloads[65_536] = "";
            final int[][] partsAsc = RefWindow.partitionAndSort(totalRows, r -> ks[r], (a, b) -> {
                final int c = Double.compare(ds[a], ds[b]);
                return c != 0 ? c : Long.compare(ids[a], ids[b]);
            });
            final String[] rnCol = RefWindow.rowNumber(totalRows, partsAsc);
            final String expectedQ1 = buildTable("id\tpayload\trn", totalRows, idText, payloads, rnCol);

            final int[][] partsDesc = RefWindow.partitionAndSort(totalRows, r -> ks[r], (a, b) -> {
                final int c = Double.compare(ds[b], ds[a]);
                return c != 0 ? c : Long.compare(ids[a], ids[b]);
            });
            final String[] sumCol = RefWindow.sumDouble(totalRows, partsDesc, RefWindow.Frame.running(), null, ds);
            final int[] top20Order = new int[20];
            for (int i = 0; i < 20; i++) {
                top20Order[i] = 65_535 - i;
            }
            final String expectedQ2 = buildTableOrdered("id\tpayload\ts", top20Order, idText, payloads, sumCol);

            final String[][] queries = {
                    {"SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d, id) rn FROM t", expectedQ1},
                    {"SELECT id, payload, sum(d) OVER (PARTITION BY k ORDER BY d DESC, id) s FROM t ORDER BY id DESC LIMIT 20", expectedQ2}
            };
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String[] check : queries) {
                    final String sql = check[0];
                    final String expected = check[1];
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    // the scan decodes the early columns of each of the four frames in windows, the first window of a
                    // driver a batch, and the windows decompress each page once
                    Assert.assertTrue(sql + " windows " + unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 4);
                    Assert.assertTrue(sql + " windows " + windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 4);
                    Assert.assertEquals(sql, unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDistinctOverAggregatesAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 5)::INT END a, rnd_symbol('p', 'q', NULL) s,
                            rnd_varchar('u', 'v', NULL) v, (x % 3)::DOUBLE d, timestamp_sequence('2024-01-01', (x % 2) * 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            final RefTable t = loadTable("SELECT a, s, v, d, ts FROM t");
            final int n = t.rowCount;
            final String[] aText = t.text("a");
            final String[] sText = t.text("s");
            final String[] vText = t.text("v");
            final String[] tsText = t.text("ts");
            final boolean[] sNull = t.nulls("s");
            final double[] dVals = t.doubles("d");
            final long[] tsVals = t.longs("ts");

            final String distinctAMax = """
                    a\tm
                    1\t4
                    2\t4
                    3\t4
                    4\t4
                    0\t4
                    null\t4
                    """;
            final StringBuilder distinctAParity = new StringBuilder("a\tp\n");
            final StringBuilder distinctAParityLim3 = new StringBuilder("a\tp\n");
            final Map<String, Long> aCounts = new HashMap<>();
            final Set<String> seenAParity = new LinkedHashSet<>();
            for (int r = 0; r < n; r++) {
                final long rn = aCounts.merge(aText[r], 1L, Long::sum);
                final String row = aText[r] + '\t' + (rn % 2) + '\n';
                if (seenAParity.add(row)) {
                    distinctAParity.append(row);
                    if (seenAParity.size() <= 3) {
                        distinctAParityLim3.append(row);
                    }
                }
            }
            final Map<String, Double> maxDByS = new HashMap<>();
            for (int r = 0; r < n; r++) {
                final String sk = sNull[r] ? null : sText[r];
                maxDByS.merge(sk, dVals[r], Math::max);
            }
            final StringBuilder distinctASVMax = new StringBuilder("a\ts\tv\tm\n");
            final Set<String> seenASV = new LinkedHashSet<>();
            for (int r = 0; r < n; r++) {
                final String sk = sNull[r] ? null : sText[r];
                final String row = aText[r] + '\t' + sText[r] + '\t' + vText[r] + '\t' + formatDouble(maxDByS.get(sk)) + '\n';
                if (seenASV.add(row)) {
                    distinctASVMax.append(row);
                }
            }
            final StringBuilder distinctAt2024 = new StringBuilder("a\tm\n");
            final Set<String> seenAt2024 = new LinkedHashSet<>();
            final long[] aVals = t.longs("a");
            final boolean[] aNull = t.nulls("a");
            long maxA2024 = Long.MIN_VALUE;
            boolean hasA2024 = false;
            for (int r = 0; r < n; r++) {
                if (tsText[r].equals("2024-01-01T00:00:00.000000Z") && !aNull[r]) {
                    if (!hasA2024 || aVals[r] > maxA2024) {
                        maxA2024 = aVals[r];
                        hasA2024 = true;
                    }
                }
            }
            final String maxA2024Str = hasA2024 ? Long.toString(maxA2024) : "null";
            final StringBuilder distinctTsA = new StringBuilder("ts\ta\tm\n");
            final Set<String> seenTsA = new LinkedHashSet<>();
            for (int r = 0; r < n; r++) {
                if (tsText[r].equals("2024-01-01T00:00:00.000000Z")) {
                    final String row = aText[r] + '\t' + maxA2024Str + '\n';
                    if (seenAt2024.add(row)) {
                        distinctAt2024.append(row);
                    }
                }
                final String tsRow = tsText[r] + '\t' + aText[r] + "\t4\n";
                if (seenTsA.add(tsRow)) {
                    distinctTsA.append(tsRow);
                }
            }
            final Map<String, Long> sCounts = new LinkedHashMap<>();
            for (int r = 0; r < n; r++) {
                sCounts.merge(sText[r], 1L, Long::sum);
            }
            final StringBuilder distinctSCount = new StringBuilder("s\tc\n");
            for (Map.Entry<String, Long> e : sCounts.entrySet()) {
                distinctSCount.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }
            final Set<String> seenTsSV = new LinkedHashSet<>();
            final List<Integer> tsSVRows = new ArrayList<>();
            for (int r = 0; r < n; r++) {
                if (seenTsSV.add(tsText[r] + '\t' + sText[r] + '\t' + vText[r])) {
                    tsSVRows.add(r);
                }
            }
            tsSVRows.sort((a, b) -> Long.compare(tsVals[b], tsVals[a]));
            final StringBuilder distinctTsSVDesc = new StringBuilder("ts\ts\tv\tm\n");
            for (int r : tsSVRows) {
                distinctTsSVDesc.append(tsText[r]).append('\t').append(sText[r]).append('\t').append(vText[r]).append("\t4\n");
            }

            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                final String[][] checks = {
                        {"SELECT DISTINCT count() c, count() c2 FROM t", "c\tc2\n5000\t5000\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t", distinctAMax},
                        {"SELECT DISTINCT a, row_number() OVER (PARTITION BY a) % 2 p FROM t", distinctAParity.toString()},
                        {"SELECT DISTINCT a, row_number() OVER (PARTITION BY a) % 2 p FROM t LIMIT 3", distinctAParityLim3.toString()},
                        {"SELECT DISTINCT a, s, v, max(d) OVER (PARTITION BY s) m FROM t", distinctASVMax.toString()},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT 2", "a\tm\n1\t4\n2\t4\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT 1, 3", "a\tm\n2\t4\n3\t4\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT -2", "a\tm\n0\t4\nnull\t4\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t ORDER BY a DESC", "a\tm\n4\t4\n3\t4\n2\t4\n1\t4\n0\t4\nnull\t4\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t WHERE a < 0", "a\tm\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t WHERE ts = '2024-01-01'", distinctAt2024.toString()},
                        // the tuples of each timestamp alone, in the input's order
                        {"SELECT DISTINCT ts, a, max(a) OVER () m FROM t", distinctTsA.toString()},
                        {"SELECT * FROM (SELECT DISTINCT a, max(a) OVER () m FROM t) WHERE a > 1", "a\tm\n2\t4\n3\t4\n4\t4\n"},
                        {"SELECT DISTINCT a, max(a) OVER () m FROM t UNION ALL SELECT DISTINCT a, min(a) OVER () FROM t",
                                distinctAMax + "1\t0\n2\t0\n3\t0\n4\t0\n0\t0\nnull\t0\n"}
                };
                for (String[] check : checks) {
                    assertBatchExact(check[0], check[1]);
                }
                // the order of the rows of one timestamp is open
                final String byBucketSql = "SELECT DISTINCT ts, s, v, max(a) OVER () m FROM t ORDER BY ts DESC";
                TestUtils.assertEquals(byBucketSql, sortedBuckets(distinctTsSVDesc), sortedBuckets(printBatch(byBucketSql)));
                // an aggregate emits its groups in the order of its map
                assertBatchUnordered("SELECT DISTINCT s, count() c FROM t", distinctSCount.toString());
                assertBatchUnordered("SELECT DISTINCT count() > 1_000 big FROM t GROUP BY a", "big\nfalse\n");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            assertExplain("SELECT DISTINCT s, count() c FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          values: [count() AS c]
                    """);
        });
    }

    @Test
    public void testFirstValueIgnoreNullsOverPrefixFrames() throws Exception {
        assertMemoryLeak(() -> {
            // every partition starts with NULLs: the first rows of a prefix frame have no value
            execute("""
                    CREATE TABLE pf AS (
                        SELECT x::TIMESTAMP ts, (x % 3)::INT p, CASE WHEN x <= 7 OR x % 5 = 0 THEN NULL ELSE x END n FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE pft AS (
                        SELECT ts, p, n * 1.5 d, n * 3 l, (n * 86_400_000)::DATE dt, (n * 1_000_003)::TIMESTAMP t,
                            ((n % 90) / 10.0)::DECIMAL(2, 1) d8, ((n % 9_000) / 100.0)::DECIMAL(4, 2) d16, (n * 1.125)::DECIMAL(9, 3) d32,
                            (n * 1000.0625)::DECIMAL(18, 4) d64, (n * 1.5)::DECIMAL(38, 6) d128, (n * 2.25)::DECIMAL(76, 10) d256
                        FROM pf
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final RefTable pft = loadTable("SELECT ts, p, d, l, dt, t, d8, d16, d32, d64, d128, d256 FROM pft");
            final int n = pft.rowCount;
            final long[] pVals = pft.longs("p");
            final String[] tsText = pft.text("ts");
            final int[][] partsAll = RefWindow.partition(n, null);
            final int[][] partsByP = RefWindow.partition(n, r -> pVals[r]);
            final String[] frameSqls = {
                    "ORDER BY ts",
                    "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING",
                    "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    ""
            };
            final RefWindow.Frame[] refFrames = {
                    RefWindow.Frame.running(),
                    RefWindow.Frame.running(),
                    RefWindow.Frame.running(),
                    RefWindow.Frame.rows(Long.MIN_VALUE, 2),
                    RefWindow.Frame.whole(),
                    RefWindow.Frame.whole()
            };
            for (String column : new String[]{"d", "l", "dt", "t", "d8", "d16", "d32", "d64", "d128", "d256"}) {
                final String nullVal = column.equals("d") || column.equals("l") ? "null" : "";
                final boolean[] colNulls = pft.nulls(column);
                final String[] colText = pft.text(column);
                for (boolean partitioned : new boolean[]{false, true}) {
                    final String partition = partitioned ? "PARTITION BY p " : "";
                    final int[][] parts = partitioned ? partsByP : partsAll;
                    for (int f = 0; f < frameSqls.length; f++) {
                        final String window = "SELECT ts, first_value(" + column + ") IGNORE NULLS OVER w fi, last_value(" + column + ") IGNORE NULLS OVER w li "
                                + "FROM pft WINDOW w AS (" + partition + frameSqls[f] + ")";
                        final String[] fi = RefWindow.firstValue(n, parts, refFrames[f], null, true, colNulls, colText, nullVal);
                        final String[] li = RefWindow.lastValue(n, parts, refFrames[f], null, true, colNulls, colText, nullVal);
                        assertBatch(window, buildTable("ts\tfi\tli", n, tsText, fi, li), "ts");
                    }
                }
            }
        });
    }

    @Test
    public void testFollowingRowsFramesExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, p SYMBOL, v DOUBLE, n LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, avg(v) OVER (PARTITION BY p ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) a, "
                    + "count(*) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) c, "
                    + "nth_value(n, 2) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING) nv, "
                    + "last_value(v + 1) IGNORE NULLS OVER (PARTITION BY p, n ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) l FROM st";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining(
                                "frame: rows between 3 preceding and 2 following",
                                "frame: rows between current row and 1 following",
                                "frame: rows between unbounded preceding and 4 following",
                                "frame: rows between 1 preceding and 1 following"
                        );
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesIgnoreNullsAndStatistics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, v DOUBLE, w DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO st VALUES (1, NULL, 1), (2, 2, 2), (3, NULL, NULL), (4, 4, 3), (5, 6, 5), (6, NULL, 4)");
            final String functions = "first_value(v) IGNORE NULLS OVER w fi, last_value(v) IGNORE NULLS OVER w li, "
                    + "first_value(v) OVER w f, last_value(v) OVER w l, ksum(v) OVER w k";
            final String statistics = ", stddev_samp(v) OVER w sd, var_pop(v) OVER w vp, covar_pop(v, w) OVER w cp, corr(v, w) OVER w c";
            assertBatch("SELECT ts, " + functions + statistics + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk\tsd\tvp\tcp\tc
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\t2.0\t2.0\tnull\t0.0\t0.0\tnull
                    1970-01-01T00:00:00.000002Z\t2.0\t2.0\tnull\tnull\t2.0\tnull\t0.0\t0.0\tnull
                    1970-01-01T00:00:00.000003Z\t2.0\t4.0\t2.0\t4.0\t6.0\t1.4142135623730951\t1.0\t0.5\t1.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\tnull\t6.0\t10.0\t1.4142135623730951\t1.0\t1.0\t1.0
                    1970-01-01T00:00:00.000005Z\t4.0\t6.0\t4.0\tnull\t10.0\t1.4142135623730951\t1.0\t1.0\t1.0
                    1970-01-01T00:00:00.000006Z\t6.0\t6.0\t6.0\tnull\t6.0\tnull\t0.0\t0.0\tnull
                    """, "ts");
            assertBatch("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\tnull\t2.0
                    1970-01-01T00:00:00.000002Z\t2.0\t4.0\t2.0\t4.0\t6.0
                    1970-01-01T00:00:00.000003Z\t4.0\t6.0\tnull\t6.0\t10.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\t4.0\tnull\t10.0
                    1970-01-01T00:00:00.000005Z\t6.0\t6.0\t6.0\tnull\t6.0
                    1970-01-01T00:00:00.000006Z\tnull\tnull\tnull\tnull\tnull
                    """, "ts");
            // a frame of more rows than a partition can hold starts at the partition's first row, and the frames that
            // do not start there evaluate anew
            assertBatch("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 2_147_483_646 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000002Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000003Z\t2.0\t6.0\t2.0\tnull\t12.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\tnull\tnull\t10.0
                    1970-01-01T00:00:00.000005Z\t4.0\t6.0\t4.0\tnull\t10.0
                    1970-01-01T00:00:00.000006Z\t6.0\t6.0\t6.0\tnull\t6.0
                    """, "ts");
            assertBatch("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\t2.0\t2.0
                    1970-01-01T00:00:00.000002Z\t2.0\t2.0\tnull\tnull\t2.0
                    1970-01-01T00:00:00.000003Z\t2.0\t4.0\tnull\t4.0\t6.0
                    1970-01-01T00:00:00.000004Z\t2.0\t6.0\tnull\t6.0\t12.0
                    1970-01-01T00:00:00.000005Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000006Z\t2.0\t6.0\tnull\tnull\t12.0
                    """, "ts");
        });
    }

    @Test
    public void testFollowingRowsFramesInParallelBucketsCheckTheirOwnBreakers() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("""
                    CREATE TABLE fb AS (
                        SELECT timestamp_sequence('2024-01-01', 10_000_000) ts, (x % 9)::INT k,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 13 - 6)::DOUBLE END v
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT ts, k, sum(v) OVER w s, count(*) OVER w c, last_value(v) OVER w l "
                    + "FROM fb WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING)";
            final RefTable fb = loadTable(compiler, context, "SELECT ts, k, v FROM fb");
            final int n = fb.rowCount;
            final long[] ks = fb.longs("k");
            final double[] vs = fb.doubles("v");
            final int[][] parts = RefWindow.partition(n, r -> ks[r]);
            final RefWindow.Frame frame = RefWindow.Frame.rows(-2, 3);
            final String expected = buildTable("ts\tk\ts\tc\tl", n,
                    fb.text("ts"),
                    fb.text("k"),
                    RefWindow.sumDouble(n, parts, frame, null, vs),
                    RefWindow.countStar(n, parts, frame, null),
                    RefWindow.lastValue(n, parts, frame, null, false, fb.nulls("v"), fb.text("v"), "null"));
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final QueryEngine previousEngine = context.getQueryEngine();
            try (OwnerBreaker breaker = new OwnerBreaker(db, db.getConfiguration().getCircuitBreakerConfiguration(), Thread.currentThread())) {
                ((SqlExecutionContextImpl) context).with(breaker);
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Cached Window");
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesMatchSelfJoin() throws Exception {
        assertMemoryLeak(() -> {
            createFollowingRowsTable(3_000);
            final RefTable fr = loadTable("SELECT ts, p, v, l, d FROM fr");
            for (long[] frame : FOLLOWING_ROWS_FRAMES) {
                assertBatchFollowingRowsFr("fr", fr, "p", frame[0], frame[1]);
            }
            execute("CREATE TABLE fr_one AS (SELECT * FROM fr WHERE ts < '2024-01-01T21') TIMESTAMP(ts) PARTITION BY DAY");
            final RefTable frOne = loadTable("SELECT ts, p, v, l, d FROM fr_one");
            for (long[] frame : FOLLOWING_ROWS_FRAMES) {
                assertBatchFollowingRowsFr("fr_one", frOne, null, frame[0], frame[1]);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesOverEveryType() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ty AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, (x % 4)::INT p,
                            (x % 9 - 4)::BYTE b, (x % 11 - 5)::SHORT sh,
                            CASE WHEN x <= 8 OR x > 296 OR x % 7 = 0 THEN NULL ELSE (x % 13 - 6)::INT END i,
                            CASE WHEN x <= 8 OR x > 296 OR x % 5 = 0 THEN NULL ELSE x * 1_000_000_000_000 - 150_000_000_000_000 END l,
                            CAST(CASE WHEN x <= 8 OR x > 296 OR x % 6 = 0 THEN NULL ELSE ((x % 20) - 10) / 4.0 END AS FLOAT) f,
                            CASE WHEN x <= 8 OR x > 296 OR x % 8 = 0 THEN NULL ELSE ((x % 40) - 20) / 8.0 END dbl,
                            CASE WHEN x <= 8 OR x > 296 OR x % 9 = 0 THEN NULL ELSE '1969-12-01'::DATE + x * 86_400_000 END dt,
                            CASE WHEN x <= 8 OR x > 296 OR x % 10 = 0 THEN NULL ELSE '1969-12-31T23:00:00'::TIMESTAMP + x * 1_000_003 END t,
                            CASE WHEN x <= 8 OR x > 296 OR x % 10 = 1 THEN NULL ELSE ('1969-12-31T23:00:00'::TIMESTAMP + x * 1_000_003)::TIMESTAMP_NS END tn,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 0 THEN NULL ELSE ((x % 19) - 9) / 10.0 END::DECIMAL(2, 1) d8,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 1 THEN NULL ELSE ((x % 199) - 99) / 100.0 END::DECIMAL(4, 2) d16,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 2 THEN NULL ELSE x * 1.25 - 100 END::DECIMAL(9, 3) d32,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 3 THEN NULL ELSE x * 1000.0625 - 100_000 END::DECIMAL(18, 4) d64,
                            CASE WHEN x <= 8 OR x > 296 OR x % 3 = 0 THEN NULL ELSE x * 1.5 - 220 END::DECIMAL(38, 6) d128,
                            CASE WHEN x <= 8 OR x > 296 OR x % 3 = 1 THEN NULL ELSE x * 2.25 - 330 END::DECIMAL(76, 10) d256
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final RefTable ty = loadTable("SELECT * FROM ty");
            // frames that end at the current row or at the partition's last row choose their own functions
            for (long[] frame : new long[][]{{1, 2}, {-1, 1}, {0, 4}, {-1, 0}, {-1, Long.MAX_VALUE}}) {
                assertBatchFollowingRowsTy(ty, true, frame[0], frame[1]);
                assertBatchFollowingRowsTy(ty, false, frame[0], frame[1]);
            }
        });
    }

    @Test
    public void testFollowingRowsUnsupportedFramesKeepTheirErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO st VALUES (1, 1), (2, 2), (3, 3)");
            final String frameEnd = "frame end supports _number_ PRECEDING and CURRENT ROW only";
            final String[][] extendedFrames = {
                    {"SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM st", """
                            sum
                            2.0
                            4.0
                            2.0
                            """},
                    {"SELECT avg(v) OVER (ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING) FROM st", """
                            avg
                            2.0
                            2.0
                            2.0
                            """},
                    {"SELECT min(v) OVER (ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", """
                            min
                            1.0
                            1.0
                            2.0
                            """},
                    {"SELECT max(v) OVER (ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM st", """
                            max
                            3.0
                            3.0
                            null
                            """},
                    {"SELECT count(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) FROM st", """
                            count
                            3
                            3
                            2
                            """}
            };
            final String[][] batchFailures = {
                    {"SELECT percentile_cont(v, 0.5) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", "FOLLOWING", frameEnd},
                    // fails building the function for the frame that ends at the current row, after the partition map
                    {"SELECT sum(v) IGNORE NULLS OVER (PARTITION BY v ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", "IGNORE",
                            "RESPECT/IGNORE NULLS is not supported for current window function"}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String[] failure : batchFailures) {
                    assertExceptionNoLeakCheck(failure[0], failure[0].indexOf(failure[1]), failure[2]);
                }
                for (String[] extended : extendedFrames) {
                    assertQuery(extended[0]).noLeakCheck().noRandomAccess().sizeMayVary().returns(extended[1]);
                }
                // a live view refreshes incrementally, which a frame that waits for later rows cannot
                execute("CREATE TABLE lt (ts TIMESTAMP, g SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String liveView = "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, a, "
                        + "count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c FROM lt";
                assertExceptionNoLeakCheck(liveView, liveView.indexOf("FOLLOWING"), frameEnd);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // functions without a frame still ignore it
            assertBatch("SELECT ts, row_number() OVER w rn, lag(v) OVER w l FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", """
                    ts\trn\tl
                    1970-01-01T00:00:00.000001Z\t1\tnull
                    1970-01-01T00:00:00.000002Z\t2\t1.0
                    1970-01-01T00:00:00.000003Z\t3\t2.0
                    """, "ts");
        });
    }

    @Test
    public void testFrameKeepHorizonCarriesItsWindowAcrossTheBatchesOfAMorsel() throws Exception {
        // the drivers of a HORIZON JOIN over the scan of m keep the place their searches in u reached across the batches
        // of a morsel and across morsels, whose horizons ascend, so together they read each row of u about once,
        // without a limit and under one of 4 MiB
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : FRAME_KEEP_HORIZON_TABLES) {
                engine.execute(ddl, context);
            }
            final RefTable m = loadTable(compiler, context, "SELECT id, k, ts FROM m");
            final RefTable u = loadTable(compiler, context, "SELECT id, k, ts FROM u");
            final long[] offsets = {-1_000_000L, 1_000_000L};
            final String[] expectedByShape = {
                    horizonJoinRef(m.longs("id"), m.longs("ts"), m.text("k"), m.nulls("k"),
                            u.longs("id"), u.longs("ts"), u.text("k"), u.nulls("k"), offsets, false),
                    horizonJoinRef(m.longs("id"), m.longs("ts"), null, null,
                            u.longs("id"), u.longs("ts"), null, null, offsets, true)
            };
            for (int i = 0; i < FRAME_KEEP_HORIZON_SHAPES.length; i++) {
                final String sql = FRAME_KEEP_HORIZON_SHAPES[i];
                final String expected = expectedByShape[i];
                assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{0, 4L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue(sql + ": " + morsels, morsels >= 6);
                        Assert.assertTrue(sql + ": " + evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS), evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS) <= 2 * 31_000);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinStepSpansOffsetWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 5)::STRING::SYMBOL k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 5)::STRING::SYMBOL k, (x * 100_000)::TIMESTAMP ts FROM long_sequence(30_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            final RefTable m = loadTable("SELECT id, k, ts FROM m");
            final RefTable s = loadTable("SELECT id, k, ts FROM s");
            final long[] offsets = {-1_000_000L, 1_000_000L};
            final String sql = "SELECT m.id, h.offset, s.id FROM m HORIZON JOIN (s WHERE test_latched_counter()) s LIST (-1s, 1s) AS h";
            final String expectedUnkeyed = horizonJoinRef(m.longs("id"), m.longs("ts"), null, null,
                    s.longs("id"), s.longs("ts"), null, null, offsets, false);
            assertBatchExact(sql, expectedUnkeyed);
            final String keyedSql = "SELECT m.id, h.offset, s.id FROM m HORIZON JOIN (s WHERE test_latched_counter()) s ON (k) LIST (-1s, 1s) AS h";
            final String expectedKeyed = horizonJoinRef(m.longs("id"), m.longs("ts"), m.text("k"), m.nulls("k"),
                    s.longs("id"), s.longs("ts"), s.text("k"), s.nulls("k"), offsets, false);
            assertBatchExact(keyedSql, expectedKeyed);
            // the 6_000 horizons lie at 0s to 3_001s, and one walk over them all filters each row of the slave at most once;
            // a step per offset span would filter the overlap of every two steps again
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(6_000, count(factory, sqlExecutionContext));
                final int filtered = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("filtered " + filtered, filtered <= 30_000);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonParallelDriversFillTheirWindowsInABurstOfRows() throws Exception {
        // b holds 28_000 rows ten a second and one a year later, so offsets 300s apart span 3_000 rows within the burst,
        // more than a batch holds. Over a native slave and its Parquet copy, keyed and by time alone, the rows of four
        // drivers match both the independent reference and those of one driver
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x id, x % 3 k, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(28_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("INSERT INTO b VALUES (28_001, 1, '2025-01-01')", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, x % 3 k, timestamp_sequence('2023-12-31T23:55', 70_000) ts FROM long_sequence(45_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE up AS (SELECT * FROM u) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE up CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final RefTable b = loadTable(compiler, context, "SELECT id, k, ts FROM b");
            final RefTable u = loadTable(compiler, context, "SELECT id, k, ts FROM u");
            final long[] offsets = new long[31];
            for (int i = 0; i < 31; i++) {
                offsets[i] = (-150L + i * 10L) * 1_000_000L;
            }
            final String expectedKeyed = horizonJoinRef(b.longs("id"), b.longs("ts"), b.text("k"), b.nulls("k"),
                    u.longs("id"), u.longs("ts"), u.text("k"), u.nulls("k"), offsets, false);
            final String expectedUnkeyed = horizonJoinRef(b.longs("id"), b.longs("ts"), null, null,
                    u.longs("id"), u.longs("ts"), null, null, offsets, false);
            context.changePageFrameSizes(7_000, 7_000);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                for (String slave : new String[]{"u u ON (k)", "u u", "up u ON (k)", "up u"}) {
                    final String sql = "SELECT b.id, h.offset, u.id FROM b HORIZON JOIN " + slave + " RANGE FROM -150s TO 150s STEP 10s AS h";
                    assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                    final String expected = slave.contains("ON (k)") ? expectedKeyed : expectedUnkeyed;
                    TestUtils.assertEquals(sql, expected, printBatch(compiler, context, sql));
                    final QueryEngine previousEngine = serial.getQueryEngine();
                    serial.setQueryEngine(QueryEngine.BATCH);
                    final QueryEngine previousEngine2 = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory sweep = compiler.compile(sql, serial).getRecordCursorFactory();
                            RecordCursorFactory drivers = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor sweepCursor = sweep.getCursor(serial);
                            RecordCursor driversCursor = drivers.getCursor(context)
                    ) {
                        TestUtils.assertEquals(sweepCursor, sweep.getMetadata(), driversCursor, drivers.getMetadata(), false);
                    } finally {
                        serial.setQueryEngine(previousEngine);
                        context.setQueryEngine(previousEngine2);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonStepParallelWindowsWithinBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 100_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, timestamp_sequence('2023-12-31T23:58', 70_000) ts "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // 121 offsets fit 541 rows, 54s against the 120s span, into the window: no row of a full window completes,
            // so its step matches all its horizons and the next window starts at the row after it within the batch
            final String sql = "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) RANGE FROM -1m TO 1m STEP 1s AS h";
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertContains(plan, "Ordered Gather");
            final RefTable t = loadTable(compiler, context, "SELECT id, k, ts FROM t");
            final RefTable u = loadTable(compiler, context, "SELECT id, k, ts FROM u");
            final long[] offsets = new long[121];
            for (int i = 0; i < 121; i++) {
                offsets[i] = (-60L + i) * 1_000_000L;
            }
            final String expected = horizonJoinRef(t.longs("id"), t.longs("ts"), t.text("k"), t.nulls("k"),
                    u.longs("id"), u.longs("ts"), u.text("k"), u.nulls("k"), offsets, false);
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(sql, expected, printBatch(compiler, context, sql));
            }
        });
    }

    @Test
    public void testLocatorWindowExtremaOfDecimalCastsMatchTheirReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('a', 'b', NULL) k, CAST(CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_float() * 100 - 50 END AS FLOAT) f,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            // a cast truncates, so it keeps the order of its values: the extremum of the casts is the cast of the extremum
            final String[] frames = {
                    "", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", " RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String function : new String[]{"min", "max"}) {
                    for (String column : new String[]{"f", "d"}) {
                        for (String type : new String[]{"DECIMAL(38, 2)", "DECIMAL(76, 4)", "DECIMAL(18, 3)"}) {
                            for (String partition : new String[]{"", "PARTITION BY k "}) {
                                for (String frame : frames) {
                                    final String over = " OVER (" + partition + "ORDER BY ts" + frame + ")";
                                    final String actual = "SELECT ts, " + function + "(" + column + "::" + type + ")" + over + " w0 FROM t";
                                    // a window over FLOAT returns DOUBLE, which casts back to the FLOAT it came from
                                    final String extremum = function + "(" + column + ")" + over;
                                    final String reference = "SELECT ts, " + (column.equals("f") ? "CAST(" + extremum + " AS FLOAT)" : "(" + extremum + ")") + "::" + type + " w0 FROM t";
                                    assertSqlCursors(reference, actual);
                                    assertSqlCursors(reference + " ORDER BY w0 DESC, ts", actual + " ORDER BY w0 DESC, ts");
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final RefTable castTable = loadTable("SELECT k, f::DECIMAL(38, 2) v, ts FROM t");
            final int n = castTable.rowCount;
            final boolean[] kNulls = castTable.nulls("k");
            final String[] kText = castTable.text("k");
            final BigDecimal[] vDec = castTable.decimals("v");
            final long[] tsVals = castTable.longs("ts");
            final int[][] parts = RefWindow.partition(n, r -> kNulls[r] ? null : kText[r]);
            final String[] w0Text = RefWindow.decimalMinMax(n, parts, RefWindow.Frame.running(), null, vDec, false);
            final BigDecimal[] w0Dec = new BigDecimal[n];
            for (int r = 0; r < n; r++) {
                w0Dec[r] = w0Text[r].isEmpty() ? null : new BigDecimal(w0Text[r]);
            }
            final int[] order = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = RefWindow.cmpDecimal(w0Dec[a], w0Dec[b], false);
                return c != 0 ? c : Long.compare(tsVals[a], tsVals[b]);
            });
            assertBatchExact("SELECT k, f::DECIMAL(38, 2) v, min(f::DECIMAL(38, 2)) OVER (PARTITION BY k ORDER BY ts) w0 FROM t ORDER BY w0 DESC, ts",
                    buildTableOrdered("k\tv\tw0", order, kText, castTable.text("v"), w0Text));
        });
    }

    @Test
    public void testLocatorWindowOverComputedPayloadResumesAfterWaits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 4)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // a projection of columns that read earlier ones, which computes them lazily for the window
            final String sql = "SELECT id, w, rn FROM (SELECT id, k, id * 7 r, rpad((r % 97)::VARCHAR, 300, 'w') w, "
                    + "row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM t)";
            final StringBuilder expectedSql = new StringBuilder("id\tw\trn\n");
            final StringBuilder expectedPending1 = new StringBuilder("id\tk\tc\tw\tv\trn\n");
            for (int id = 1; id <= 5_000; id++) {
                final int k = id % 4;
                final int rn = 1_250 - (id - 1) / 4;
                final String w1 = rpad(Integer.toString((id * 7) % 97), 300, 'w');
                expectedSql.append(id).append('\t').append(w1).append('\t').append(rn).append('\n');
                final String w2 = rpad(Integer.toString(id * 3), 200, 'w');
                final String v2 = rpad(w2, 210, 'v');
                expectedPending1.append(id).append('\t').append(k).append("\ttrue\t").append(w2).append('\t').append(v2).append('\t').append(rn).append('\n');
            }
            assertBatchExact(sql, expectedSql.toString());
            // the projection pauses on a wait while the window evaluates it, and goes on from the same row
            assertBatchPendingMatches("SELECT id, k, c, w, v, rank() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                    + "(SELECT id, k, test_latched_counter() c, rpad((id * 3)::VARCHAR, 200, 'w') w, rpad(w, 210, 'v') v FROM t)", 7, expectedPending1.toString());
            // a window over a set operation whose branches compute the payload
            final int uCount = 2_500 + 1_666;
            final long[] uId = new long[uCount];
            final int[] uK = new int[uCount];
            final String[] uIdText = new String[uCount];
            final String[] uKText = new String[uCount];
            final String[] uW = new String[uCount];
            final String[] uC = new String[uCount];
            int idx = 0;
            for (int id = 2; id <= 5_000; id += 2) {
                uId[idx] = id;
                uK[idx] = id % 4;
                uIdText[idx] = Integer.toString(id);
                uKText[idx] = Integer.toString(id % 4);
                uW[idx] = rpad(Integer.toString(id * 3), 200, 'w');
                uC[idx] = "true";
                idx++;
            }
            for (int id = 3; id <= 5_000; id += 3) {
                uId[idx] = id;
                uK[idx] = id % 4;
                uIdText[idx] = Integer.toString(id);
                uKText[idx] = Integer.toString(id % 4);
                uW[idx] = rpad(Integer.toString(id * 5), 100, 'v');
                uC[idx] = "true";
                idx++;
            }
            final int[][] uParts = RefWindow.partitionAndSort(uCount, r -> uK[r], (a, b) -> Long.compare(uId[b], uId[a]));
            final String[] uRowNum = RefWindow.rowNumber(uCount, uParts);
            final String[] uRank = RefWindow.rank(uCount, uParts, (a, b) -> Long.compare(uId[b], uId[a]));
            final String union = "SELECT id, w, rn FROM (SELECT id, k, w, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                    + "(SELECT id, k, rpad((id * 3)::VARCHAR, 200, 'w') w FROM t WHERE id % 2 = 0 UNION ALL SELECT id, k, rpad((id * 5)::VARCHAR, 100, 'v') w FROM t WHERE id % 3 = 0))";
            assertBatchExact(union, buildTable("id\tw\trn", uCount, uIdText, uW, uRowNum));
            assertBatchPendingMatches("SELECT id, k, c, w, rank() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                            + "(SELECT id, k, test_latched_counter() c, rpad((id * 3)::VARCHAR, 200, 'w') w FROM t WHERE id % 2 = 0 "
                            + "UNION ALL SELECT id, k, test_latched_counter() c, rpad((id * 5)::VARCHAR, 100, 'v') w FROM t WHERE id % 3 = 0)", 7,
                    buildTable("id\tk\tc\tw\trn", uCount, uIdText, uKText, uC, uW, uRank));
        });
    }

    @Test
    public void testLocatorWindowsPassPayloadThroughWithEveryFrame() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, rnd_double() d, rpad((x % 9)::VARCHAR, 600, 'p')::VARCHAR payload,
                            ARRAY[x::DOUBLE, -x::DOUBLE] a, timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final RefTable t = loadTable(compiler, context, "SELECT id, k, d, payload, a, ts FROM t");
            final String[] inputs = {
                    "t", "(SELECT * FROM t WHERE id % 3 <> 0)", "(SELECT id, k, d, payload || '' payload, a, ts FROM t)",
                    "(SELECT k, k id, sum(d) d, first(payload) payload, first(a) a FROM t GROUP BY k)"
            };
            final String windows = "SELECT id, payload, a, row_number() OVER (PARTITION BY k ORDER BY d) rn, "
                    + "first_value(d) OVER (ORDER BY id DESC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) f FROM ";
            // the texts and arrays of a table stay in its pages, explicit reads leave them out until the end,
            // dense variable-width buffers from Rust Values/RowBatch (payload || '', first(a)) are shared zero-copy
            // in Rust without per-batch Java objects, and the second window leaves them with the first; only arrays
            // read into Java ColumnBuffers under explicit io reads and HashGroupBy's internal VARCHAR arena copy
            final int arrayBytes = 24;
            final long[] copied = {0, 0, isExplicitRead() ? 12_000L * arrayBytes : 0, 5 * 600};
            for (int i = 0; i < inputs.length; i++) {
                Assert.assertEquals(inputs[i], copied[i], retainedCopyBytes(compiler, context, windows + inputs[i]));
            }
            // sparse (<50% full) computed projection buffer copies only the surviving rows instead of pinning whole buffers;
            // the streaming row_number() keeps the filter above payload || '' so each Values buffer is 10% live
            final String sparse = "(SELECT id, k, d, payload, a, ts FROM (SELECT id, k, d, payload || '' payload, a, ts, row_number() OVER (ORDER BY ts) s_rn FROM t) WHERE s_rn % 10 = 0)";
            Assert.assertEquals("sparse projection", 1_200L * (600 * Character.BYTES + (isExplicitRead() ? arrayBytes : 0)),
                    retainedCopyBytes(compiler, context, windows + sparse));
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T04'", context);
            final int n = t.rowCount;
            final long[] ids = t.longs("id");
            final long[] ks = t.longs("k");
            final double[] ds = t.doubles("d");
            final long[] tsVals = t.longs("ts");
            final String[] idText = t.text("id");
            final String[] payText = t.text("payload");
            final String[] aText = t.text("a");
            final String[] dText = t.text("d");
            final boolean[] dNulls = t.nulls("d");
            final int[][] partsByKDDesc = RefWindow.partitionAndSort(n, r -> ks[r], (a, b) -> RefWindow.cmpDouble(ds[a], ds[b], false));
            final String[] frames = {
                    "", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING",
                    " ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING", " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 4 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            final RefWindow.Frame[] refFrames = {
                    RefWindow.Frame.running(), RefWindow.Frame.running(), RefWindow.Frame.rows(-3, -1),
                    RefWindow.Frame.rows(-2, 2), RefWindow.Frame.whole(),
                    RefWindow.Frame.running(), RefWindow.Frame.rows(-4, 0, true)
            };
            // windows whose order is not the input's retain their rows
            for (int f = 0; f < frames.length; f++) {
                final String over = "(PARTITION BY k ORDER BY d DESC" + frames[f] + ")";
                final String sql = "SELECT id, payload, a, sum(d) OVER " + over + " s, count(*) OVER " + over + " c FROM t";
                final String expected = buildTable("id\tpayload\ta\ts\tc", n, idText, payText, aText,
                        RefWindow.sumDouble(n, partsByKDDesc, refFrames[f], null, ds),
                        RefWindow.countStar(n, partsByKDDesc, refFrames[f], null));
                assertRowsWithStatistics(sql, expected, printBatch(compiler, context, sql), "s");
            }
            // a frame of time streams over the input in its order
            final int[][] partsByKTs = RefWindow.partition(n, r -> ks[r]);
            final String timeSql = "SELECT id, payload, a, avg(d) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 30 SECOND PRECEDING AND CURRENT ROW) s FROM t";
            final String expectedTime = buildTable("id\tpayload\ta\ts", n, idText, payText, aText,
                    RefWindow.avgDouble(n, partsByKTs, RefWindow.Frame.timeRange(-30_000_000L, 0, false), tsVals, ds));
            assertRowsWithStatistics(timeSql, expectedTime, printBatch(compiler, context, timeSql), "s");

            final int[][] partsByKDAsc = RefWindow.partitionAndSort(n, r -> ks[r], (a, b) -> RefWindow.cmpDouble(ds[a], ds[b], true));
            final int[][] allIdDesc = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ids[b], ids[a]));
            final String expectedInput0 = buildTable("id\tpayload\ta\trn\tf", n, idText, payText, aText,
                    RefWindow.rowNumber(n, partsByKDAsc),
                    RefWindow.firstValue(n, allIdDesc, RefWindow.Frame.rows(-2, 0), null, false, dNulls, dText, "null"));
            TestUtils.assertEquals(windows + inputs[0], expectedInput0, printBatch(compiler, context, windows + inputs[0]));
            TestUtils.assertEquals(windows + inputs[2], expectedInput0, printBatch(compiler, context, windows + inputs[2]));

            final IntList kept = new IntList();
            for (int r = 0; r < n; r++) {
                if (ids[r] % 3 != 0) {
                    kept.add(r);
                }
            }
            final int m = kept.size();
            final long[] fIds = new long[m];
            final long[] fKs = new long[m];
            final double[] fDs = new double[m];
            final String[] fIdText = new String[m];
            final String[] fPayText = new String[m];
            final String[] fAText = new String[m];
            final String[] fDText = new String[m];
            final boolean[] fDNulls = new boolean[m];
            for (int i = 0; i < m; i++) {
                final int r = kept.getQuick(i);
                fIds[i] = ids[r];
                fKs[i] = ks[r];
                fDs[i] = ds[r];
                fIdText[i] = idText[r];
                fPayText[i] = payText[r];
                fAText[i] = aText[r];
                fDText[i] = dText[r];
                fDNulls[i] = dNulls[r];
            }
            final int[][] fPartsKDAsc = RefWindow.partitionAndSort(m, r -> fKs[r], (a, b) -> RefWindow.cmpDouble(fDs[a], fDs[b], true));
            final int[][] fAllIdDesc = RefWindow.partitionAndSort(m, null, (a, b) -> Long.compare(fIds[b], fIds[a]));
            final String expectedInput1 = buildTable("id\tpayload\ta\trn\tf", m, fIdText, fPayText, fAText,
                    RefWindow.rowNumber(m, fPartsKDAsc),
                    RefWindow.firstValue(m, fAllIdDesc, RefWindow.Frame.rows(-2, 0), null, false, fDNulls, fDText, "null"));
            TestUtils.assertEquals(windows + inputs[1], expectedInput1, printBatch(compiler, context, windows + inputs[1]));

            final double[] gSumD = new double[5];
            final String[] gPay = new String[5];
            final String[] gA = new String[5];
            for (int r = 0; r < n; r++) {
                final int k = (int) ks[r];
                gSumD[k] += ds[r];
                if (gPay[k] == null) {
                    gPay[k] = payText[r];
                    gA[k] = aText[r];
                }
            }
            final String[] gIdText = {"0", "1", "2", "3", "4"};
            final String[] gRn = {"1", "1", "1", "1", "1"};
            final String[] gFirstD = {
                    formatDouble(gSumD[2]), formatDouble(gSumD[3]), formatDouble(gSumD[4]),
                    formatDouble(gSumD[4]), formatDouble(gSumD[4])
            };
            final String expectedInput3 = buildTable("id\tpayload\ta\trn\tf", 5, gIdText, gPay, gA, gRn, gFirstD);
            assertRowsWithStatistics(windows + inputs[3], sortedRows(expectedInput3), sortedRows(printBatch(compiler, context, windows + inputs[3])), "f");
        });
    }

    @Test
    public void testParquetLimitDecodeWindow() throws Exception {
        assertMemoryLeak(() -> {
            final IntList windows = new IntList();
            final AtomicLong decodedBytes = new AtomicLong();
            final CairoConfiguration tracking = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return 100_000;
                }

                @Override
                public ParquetPartitionDecoder newParquetPartitionDecoder() {
                    return new ParquetPartitionDecoder() {
                        @Override
                        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int group, int lo, int hi) {
                            final int rows = super.decodeRowGroup(buffers, columns, group, lo, hi);
                            windows.add(group);
                            windows.add(lo);
                            windows.add(hi);
                            decodedBytes.addAndGet(buffers.sumChunkBytes(0, (int) (columns.size() / 2)));
                            return rows;
                        }
                    };
                }
            };
            try (CairoEngine localEngine = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)) {
                localEngine.execute("create table t (ts timestamp, id int, v double) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into t select timestamp_sequence(0,1), x::int, x * 1.25 from long_sequence(200000)", ctx);
                localEngine.execute("insert into t values ('1970-01-02', 0, 0)", ctx);
                localEngine.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                final String query = "select ts, id, v from t where ts in '1970-01-01'";
                record Window(String suffix, int first, int step, int count, String ranges) {
                }
                for (Window window : new Window[]{
                        new Window(" limit 10", 1, 1, 10, "[0,0,10]"),
                        new Window(" limit 99998,100002", 99999, 1, 4, "[0,99998,100000,1,0,2]"),
                        new Window(" limit 150000,150010", 150001, 1, 10, "[1,50000,50010]"),
                        new Window(" limit -10", 199991, 1, 10, "[1,99990,100000]"),
                        new Window(" order by ts desc limit 10", 200000, -1, 10, "[1,99990,100000]"),
                        new Window(" order by ts desc limit 99998,100002", 100002, -1, 4, "[1,0,2,0,99998,100000]"),
                        new Window(" limit 0", 0, 1, 0, "[]")
                }) {
                    final String sql = query + window.suffix();
                    windows.clear();
                    decodedBytes.set(0);
                    try (RecordCursorFactory factory = localEngine.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int j = 0; j < window.count(); j++) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            final int id = window.first() + window.step() * j;
                            Assert.assertEquals(id - 1, cursor.getRecord().getTimestamp(0));
                            Assert.assertEquals(id, cursor.getRecord().getInt(1));
                            Assert.assertEquals(id * 1.25, cursor.getRecord().getDouble(2), 0);
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                    Assert.assertEquals(sql, window.ranges(), windows.toString());
                    Assert.assertEquals(sql, window.count() * 20L, decodedBytes.get());
                }
            }
        });
    }

    @Test
    public void testRowsFollowingSumAcrossPartitions() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("create table inp (t int, id int, x long)", context);
            db.execute("insert into inp values (0,1,10), (0,2,20), (1,3,5)", context);
            db.execute("create table grouped (id int, p symbol, v double)", context);
            db.execute("insert into grouped values (1,'a',null),(2,'b',10),(3,'a',2),(4,'b',null),"
                    + "(5,'a',null),(6,'b',-3),(7,'a',4),(8,'c',null)", context);
            final String sql = "select sum(x) over(order by t,id rows between unbounded preceding and current row),"
                    + "sum(x) over(order by t,id rows between 1 preceding and 1 following) from inp order by id";
            final String partition = "partition by p order by id rows between 1 preceding and 1 following";
            final String grouped = "select sum(v) over (" + partition + ") from grouped order by id";
            // the frame around the current row has a hole without it, which no frame that ends at the current row has
            final String excluded = "select sum(v) over (" + partition + " exclude current row) from grouped order by id";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                assertWindowSums(db, context, sql, new double[][]{{10, 30}, {30, 35}, {35, 25}});
                assertWindowSums(db, context, grouped, new double[][]{{2}, {10}, {2}, {7}, {6}, {-3}, {4}, {Double.NaN}});
                assertWindowSums(db, context, excluded, new double[][]{{2}, {Double.NaN}, {Double.NaN}, {7}, {6}, {Double.NaN}, {Double.NaN}, {Double.NaN}});
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSerialScanLiveViewSerialReadAdmitsItsDecodeWindows() throws Exception {
        // a live view whose reads run on one driver reads its applied base on the consumer's thread: under the query's
        // memory limit it decodes a Parquet frame in windows, reserving the pages of each as the head of a delivery does,
        // and lets go of them once the read ended
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pv (v LONG, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pv SELECT x, rpad(x::VARCHAR, 64, 'v'), timestamp_sequence('2024-01-01', 500_000) FROM long_sequence(100_000)");
            execute("INSERT INTO pv VALUES (100_001, 'last', '2024-01-02T12:00:00')");
            execute("ALTER TABLE pv CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final AtomicLong heldPages = new AtomicLong();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        heldPages.accumulateAndGet(context.getMemoryTracker().getBudget().getDecodePageBytes(), Math::max);
                        // v, the first column of the scan
                        return rec.getLong(0) % 1_000 == 0;
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("SELECT v, s, ts, sum(v) OVER (ORDER BY ts ROWS 1 PRECEDING) w FROM pv "
                        + "WHERE test_latched_counter()", context)) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (long v = 1_000; v <= 100_000; v += 1_000) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(v, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("pages " + heldPages.get(), heldPages.get() > 0);
                        Assert.assertEquals(0, context.getMemoryTracker().getBudget().getDecodePageBytes());
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testStoredWindowSharedOrderAndMirroredCalls() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT
                                x id,
                                ((x * 37) % 19)::INT k,
                                rpad((x % 11)::VARCHAR, 40, 'v')::VARCHAR payload,
                                timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("CREATE TABLE empty_t (id LONG, k INT, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE one_t AS (SELECT 1L id, 7::INT k, 'only'::VARCHAR payload, 0::TIMESTAMP ts) TIMESTAMP(ts) PARTITION BY HOUR", context);

                final String sql = """
                        SELECT id, k, payload,
                            row_number() OVER (ORDER BY k DESC) rn,
                            lead(id, 1) OVER (ORDER BY k DESC) ld,
                            last_value(id) OVER (ORDER BY k DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) lv
                        FROM t""";
                final int n = 3_000;
                final long[] ids = new long[n];
                final int[] ks = new int[n];
                final String[] idText = new String[n];
                final String[] kText = new String[n];
                final String[] payText = new String[n];
                for (int r = 0; r < n; r++) {
                    final int id = r + 1;
                    final int k = (id * 37) % 19;
                    ids[r] = id;
                    ks[r] = k;
                    idText[r] = Integer.toString(id);
                    kText[r] = Integer.toString(k);
                    payText[r] = rpad(Integer.toString(id % 11), 40, 'v');
                }
                final int[][] parts = RefWindow.partitionAndSort(n, null, (a, b) -> Integer.compare(ks[b], ks[a]));
                // lead() and whole-partition last_value() over a sorted ORDER BY mirror to lag()/first_value() over the reversed ORDER BY
                final int[][] partsRev = RefWindow.partitionAndSort(n, null, (a, b) -> Integer.compare(ks[a], ks[b]));
                final String expected = buildTable("id\tk\tpayload\trn\tld\tlv", n, idText, kText, payText,
                        RefWindow.rowNumber(n, parts),
                        RefWindow.lagLead(n, partsRev, false, 1, false, new boolean[n], idText, "null"),
                        RefWindow.firstValue(n, partsRev, RefWindow.Frame.whole(), null, false, new boolean[n], idText, "null"));
                try {
                    final String actual = printRows(compiler, context,
                            "SELECT * FROM (" + sql + ") ORDER BY id", QueryEngine.BATCH);
                    TestUtils.assertEquals("workers=" + workers + " mirrored calls mismatch", expected, actual);

                    // Empty table (0 rows), filtered-empty input (0 rows reaching StoredWindow), and 1-row table.
                    for (String[] tc : new String[][]{
                            {"empty_t", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM empty_t", "id\tk\trn\n"},
                            {"filtered_empty", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM t WHERE id < 0", "id\tk\trn\n"},
                            {"one_t", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM one_t", "id\tk\trn\n1\t7\t1\n"}
                    }) {
                        final String label = tc[0];
                        final String q = tc[1];
                        final String act = printRows(compiler, context, q, QueryEngine.BATCH);
                        TestUtils.assertEquals("workers=" + workers + " case=" + label, tc[2], act);
                    }
                } finally {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    engine.execute("DROP TABLE IF EXISTS empty_t", context);
                    engine.execute("DROP TABLE IF EXISTS one_t", context);
                }
            });
        }
    }

    @Test
    public void testStoredWindowSharedOutputsUnderFanOutJoinAndUnnest() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 50)::INT k,
                            rpad((x % 13)::VARCHAR, 120, 'p')::VARCHAR vc,
                            rpad((x % 17)::STRING, 120, 's') st,
                            ARRAY[x::DOUBLE, -(x::DOUBLE)] arr,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(2_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE rhs AS (
                        SELECT
                            (x % 50)::INT k,
                            (x % 4)::INT mult
                        FROM long_sequence(200)
                    )""", context);

            // 1) FanOutInput: shared CTE with computed STRING/VARCHAR consumed concurrently by two parallel StoredWindows.
            final StringBuilder q1Exp = new StringBuilder("id\tpvc\tpst\trn\n");
            for (int id = 1; id <= 2_500; id++) {
                final String pvc = rpad(Integer.toString(id % 13), 120, 'p') + "_f";
                final String pst = rpad(Integer.toString(id % 17), 120, 's') + "_f";
                q1Exp.append(id).append('\t').append(pvc).append('\t').append(pst).append('\t').append(2_501 - id).append('\n');
            }
            for (int id = 1; id <= 2_500; id++) {
                final String pvc = rpad(Integer.toString(id % 13), 120, 'p') + "_f";
                final String pst = rpad(Integer.toString(id % 17), 120, 's') + "_f";
                q1Exp.append(id).append('\t').append(pvc).append('\t').append(pst).append('\t').append(50 - (id - 1) / 50).append('\n');
            }
            final String q1 = """
                    WITH shared AS (
                        SELECT id, k, vc || '_f' pvc, st || '_f' pst, ts FROM t
                    )
                    SELECT id, pvc, pst, row_number() OVER (ORDER BY id DESC) rn FROM shared
                    UNION ALL
                    SELECT id, pvc, pst, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM shared""";
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q1, q1Exp.toString(), printBatch(compiler, context, q1));
            }

            // 2) HAVE_MORE_OUTPUT JoinProbe (1-to-4 expansion) feeding computed variable-width columns into parallel StoredWindow.
            final int jRows = 2_500 * 4;
            final long[] jId = new long[jRows];
            final int[] jK = new int[jRows];
            final int[] jMult = new int[jRows];
            final String[] jIdText = new String[jRows];
            final String[] jPvc = new String[jRows];
            final String[] jPst = new String[jRows];
            final String[] jArr = new String[jRows];
            int jr = 0;
            for (int id = 1; id <= 2_500; id++) {
                final int k = id % 50;
                final String pvc = rpad(Integer.toString(id % 13), 120, 'p') + "_j";
                final String pst = rpad(Integer.toString(id % 17), 120, 's') + "_j";
                final String arr = "[" + (double) id + "," + (double) (-id) + "]";
                for (int copy = 0; copy < 4; copy++) {
                    final int rhsX = k == 0 ? (copy + 1) * 50 : k + copy * 50;
                    jId[jr] = id;
                    jK[jr] = k;
                    jMult[jr] = rhsX % 4;
                    jIdText[jr] = Integer.toString(id);
                    jPvc[jr] = pvc;
                    jPst[jr] = pst;
                    jArr[jr] = arr;
                    jr++;
                }
            }
            final int[][] jParts = RefWindow.partitionAndSort(jRows, r -> jK[r], (a, b) -> {
                final int c = Long.compare(jId[b], jId[a]);
                return c != 0 ? c : Integer.compare(jMult[a], jMult[b]);
            });
            final String q2Exp = buildTable("id\tpvc\tpst\tarr\trn", jRows, jIdText, jPvc, jPst, jArr, RefWindow.rowNumber(jRows, jParts));
            final String q2 = """
                    SELECT j.id, j.pvc, j.pst, j.arr,
                        row_number() OVER (PARTITION BY j.k ORDER BY j.id DESC, j.mult ASC) rn
                    FROM (
                        SELECT t.id, t.k, r.mult, t.vc || '_j' pvc, t.st || '_j' pst, t.arr
                        FROM t JOIN rhs r ON t.k = r.k
                    ) j""";
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q2, sortedRows(q2Exp), sortedRows(printBatch(compiler, context, q2)));
            }

            // 3) HAVE_MORE_OUTPUT BatchUnnest expanding arrays beside computed text into parallel StoredWindow.
            final StringBuilder q3Exp = new StringBuilder("id\tpvc\telem\trn\n");
            for (int id = 1; id <= 600; id++) {
                final String pvc = rpad(Integer.toString(id % 13), 120, 'p') + "_u";
                for (int elem = 1; elem <= 5; elem++) {
                    final int rn = (600 - id) * 5 + elem;
                    q3Exp.append(id).append('\t').append(pvc).append('\t').append((double) elem).append('\t').append(rn).append('\n');
                }
            }
            final String q3 = """
                    SELECT u.id, u.pvc, u.elem,
                        row_number() OVER (ORDER BY u.id DESC, u.elem ASC) rn
                    FROM (
                        SELECT t.id, t.vc || '_u' pvc, e.elem
                        FROM (SELECT id, vc, ARRAY[1L, 2L, 3L, 4L, 5L] a FROM t WHERE id <= 600) t,
                             UNNEST(t.a) e(elem)
                    ) u""";
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q3, q3Exp.toString(), printBatch(compiler, context, q3));
            }
        });
    }

    @Test
    public void testStreamedDecimalWindowWaitAndOverflowFollowInputOrder() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String value = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE amounts AS (SELECT x, x::TIMESTAMP ts, CASE WHEN x <= 2 THEN " + value
                    + " ELSE 0m END d FROM long_sequence(4)) TIMESTAMP(ts)");
            final String total = "sum(d) OVER w s";
            for (int waitAt : new int[]{1, 2, 3}) {
                final String average = "avg(CASE WHEN x <> " + waitAt
                        + " OR wait_wal_table('waiting') THEN x::DECIMAL(18,0) END) OVER w av";
                for (boolean waitFirst : new boolean[]{false, true}) {
                    final String sql = "SELECT x," + (waitFirst ? average + "," + total : total + "," + average)
                            + " FROM amounts WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
                    final String digits = value.substring(0, 76);
                    final String first = waitFirst
                            ? "x\tav\ts\n1\t1\t" + digits + "\n"
                            : "x\ts\tav\n1\t" + digits + "\t1\n";
                    execute("INSERT INTO waiting VALUES (1)");
                    final StringSink actual = new StringSink();
                    final AtomicInteger waits = new AtomicInteger();
                    try {
                        final CairoException error = Assert.assertThrows(CairoException.class, () -> openWaitSuspendedRows(sql, actual, () -> {
                            waits.incrementAndGet();
                            drainWalQueue();
                        }));
                        Assert.assertEquals(sql, sql.indexOf("d)"), error.getPosition());
                        TestUtils.assertContains(error.getFlyweightMessage(), "sum aggregation failed");
                        TestUtils.assertEquals(sql, first, actual);
                        Assert.assertTrue(sql, waits.get() == 1 || waits.get() == 0 && waitAt > 1);
                    } finally {
                        drainWalQueue();
                    }
                }
            }
        });
    }

    @Test
    public void testStreamedWindowResumesAfterWalWaitWithFullBatches() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] frames = {
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                    "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING"
            };
            for (int f = 0; f < frames.length; f++) {
                final String window = "SELECT v, sum(v) OVER (ORDER BY ts " + frames[f] + ") s FROM w";
                final StringBuilder expectedBuilder = new StringBuilder("v\ts\n");
                for (long v = 1; v <= 5_000; v++) {
                    final long lo = f == 0 ? 1 : Math.max(1, v - 5);
                    final long hi = f == 0 ? v : f == 1 ? v - 1 : v - 2;
                    expectedBuilder.append(v).append('\t');
                    if (hi < lo) {
                        expectedBuilder.append("null");
                    } else {
                        final long sum = (hi - lo + 1) * (lo + hi) / 2;
                        expectedBuilder.append((double) sum);
                    }
                    expectedBuilder.append('\n');
                }
                final String expected = expectedBuilder.toString();
                final IntList expectedBatches = new IntList();
                final StringSink actual = new StringSink();
                Assert.assertEquals(0, pollFilterBatches(window, expectedBatches, actual));
                TestUtils.assertEquals(expected, actual);
                Assert.assertTrue(expectedBatches.toString(), expectedBatches.size() > 1);
                // suspends at the first row, inside the first batch, at its last row, at the first row of the next batch and at
                // the last row; the row that waits sums its v once the wait completes
                final int[] rows = {1, 1_000, 2_048, 2_049, 5_000};
                final IntList batches = new IntList();
                for (int i = 0; i < rows.length; i++) {
                    final String sql = window.replace("sum(v)", "sum(CASE WHEN v <> " + rows[i] + " OR wait_wal_table('waiting') THEN v END)");
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    batches.clear();
                    actual.clear();
                    Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    TestUtils.assertEquals(sql, expectedBatches.toString(), batches.toString());
                }
            }
        });
    }

    @Test
    public void testStreamedWindowSiblingsReadAWaitingValueOnlyInsideTheLimit() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(4103)) TIMESTAMP(ts)");
            final int n = 10;
            final long[] vLong = new long[n];
            final double[] vDouble = new double[n];
            final long[] tsVals = new long[n];
            final String[] vText = new String[n];
            final boolean[] noNulls = new boolean[n];
            for (int r = 0; r < n; r++) {
                vLong[r] = r + 1L;
                vDouble[r] = r + 1.0;
                tsVals[r] = r + 1L;
                vText[r] = Integer.toString(r + 1);
            }
            final int[][] partsAll = RefWindow.partition(n, null);
            final int[][] partsByK = RefWindow.partition(n, r -> r / 3);
            final RefWindow.Frame fRows5 = RefWindow.Frame.rows(-5, 0);
            final RefWindow.Frame fRows5To2 = RefWindow.Frame.rows(-5, -2);
            final RefWindow.Frame fRange5To2 = RefWindow.Frame.timeRange(-5, -2, false);
            final IntBinaryOperator tsPeer = (a, b) -> Long.compare(tsVals[a], tsVals[b]);
            final String[][] cases = {
                    {"min($value) OVER w m", buildTable("v\tm", n, vText, RefWindow.minMaxLong(n, partsAll, fRows5, null, vLong, false))},
                    {"first_value($value) IGNORE NULLS OVER kc f", buildTable("v\tf", n, vText, RefWindow.firstValue(n, partsByK, fRows5, null, true, noNulls, vText, "null"))},
                    {"nth_value($value,2) OVER (PARTITION BY (v-1)/3 ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) n",
                            buildTable("v\tn", n, vText, RefWindow.nthValue(n, partsByK, fRange5To2, tsVals, 2, false, noNulls, vText, "null"))},
                    {"lag($value,2) OVER ko l,rank() OVER ko r", buildTable("v\tl\tr", n, vText,
                            RefWindow.lagLead(n, partsByK, false, 2, false, noNulls, vText, "null"), RefWindow.rank(n, partsByK, tsPeer))},
                    {"covar_pop(v,$value) OVER kc c,dense_rank() OVER ko r", buildTable("v\tc\tr", n, vText,
                            RefWindow.bivariateDouble(n, partsByK, fRows5, null, vDouble, vDouble, "covar_pop"), RefWindow.denseRank(n, partsByK, tsPeer))},
                    {"avg($value,'alpha',0.25) OVER ko a,row_number() OVER ko n", buildTable("v\ta\tn", n, vText,
                            RefWindow.ema(n, partsByK, vDouble, null, tsVals, "alpha", 0.25), RefWindow.rowNumber(n, partsByK))},
                    {"covar_pop(v,$value) OVER w c,lag(v,2) OVER w0 l", buildTable("v\tc\tl", n, vText,
                            RefWindow.bivariateDouble(n, partsAll, fRows5, null, vDouble, vDouble, "covar_pop"), RefWindow.lagLead(n, partsAll, false, 2, false, noNulls, vText, "null"))},
                    {"lag($value,2) OVER w0 l,row_number() OVER w0 rn", buildTable("v\tl\trn", n, vText,
                            RefWindow.lagLead(n, partsAll, false, 2, false, noNulls, vText, "null"), RefWindow.rowNumber(n, partsAll))},
                    {"avg($value,'alpha',0.25) OVER w0 a,rank() OVER w0 r", buildTable("v\ta\tr", n, vText,
                            RefWindow.ema(n, partsAll, vDouble, null, tsVals, "alpha", 0.25), RefWindow.rank(n, partsAll, tsPeer))},
                    {"avg(v,'period',4,$value) OVER w0 a,count(*) OVER w c,dense_rank() OVER w0 r", buildTable("v\ta\tc\tr", n, vText,
                            RefWindow.ema(n, partsAll, vDouble, vDouble, tsVals, "period", 4.0), RefWindow.countStar(n, partsAll, fRows5, null), RefWindow.denseRank(n, partsAll, tsPeer))},
                    {"avg($value,'period',4,v::DOUBLE) OVER w0 a,dense_rank() OVER w0 r", buildTable("v\ta\tr", n, vText,
                            RefWindow.ema(n, partsAll, vDouble, vDouble, tsVals, "period", 4.0), RefWindow.denseRank(n, partsAll, tsPeer))},
                    {"first_value($value) OVER w f", buildTable("v\tf", n, vText, RefWindow.firstValue(n, partsAll, fRows5, null, false, noNulls, vText, "null"))},
                    {"nth_value($value,2) OVER (ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) n",
                            buildTable("v\tn", n, vText, RefWindow.nthValue(n, partsAll, fRange5To2, tsVals, 2, false, noNulls, vText, "null"))},
                    {"first_value($value) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING) f",
                            buildTable("v\tf", n, vText, RefWindow.firstValue(n, partsAll, fRows5To2, null, true, noNulls, vText, "null"))},
                    {"last_value($value) OVER w v1", buildTable("v\tv1", n, vText, RefWindow.lastValue(n, partsAll, fRows5, null, false, noNulls, vText, "null"))},
                    {"last_value($value) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING) v2",
                            buildTable("v\tv2", n, vText, RefWindow.lastValue(n, partsAll, fRows5To2, null, false, noNulls, vText, "null"))},
                    {"last_value($value) IGNORE NULLS OVER w v3", buildTable("v\tv3", n, vText, RefWindow.lastValue(n, partsAll, fRows5, null, true, noNulls, vText, "null"))},
                    {"last_value($value) IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) v4",
                            buildTable("v\tv4", n, vText, RefWindow.lastValue(n, partsAll, fRange5To2, tsVals, true, noNulls, vText, "null"))}
            };
            for (String[] tc : cases) {
                final String calls = tc[0];
                final String expected = tc[1];
                final String query = "SELECT v," + calls + " FROM w WINDOW w AS (ORDER BY ts ROWS 5 PRECEDING), w0 AS (ORDER BY ts),"
                        + " kc AS (PARTITION BY (v-1)/3 ORDER BY ts ROWS 5 PRECEDING), ko AS (PARTITION BY (v-1)/3 ORDER BY ts) LIMIT 10";
                for (int row : new int[]{5, 2049}) {
                    final String value = "CASE WHEN test_latched_counter() AND (v <> " + row + " OR wait_wal_table('waiting')) THEN v END";
                    final String sql = query.replace("$value", value);
                    execute("INSERT INTO waiting VALUES (" + row + ")");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, row <= 10 ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                    assertRowsWithStatistics(sql, expected, actual, "c", "a");
                    Assert.assertEquals(sql, 10, TestLatchedCounterFunctionFactory.getCount());
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testStreamedWindowUnderLimitEvaluatesOnlyTheRowsTheLimitReads() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // a window that waits evaluates the rows the LIMIT reads, including those it skips; one above a filter that
            // waits leaves the filter where the demand reaches it, which evaluates the rows up to the last one the LIMIT
            // reads, the n-th kept row, v % 3 <> 0, being v = 3n/2 - 1 for an even n and 3(n+1)/2 - 2 for an odd one
            final String windowed = "SELECT v, sum(CASE WHEN test_latched_counter() AND (v <> %d OR wait_wal_table('waiting')) THEN v END) "
                    + "OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM w LIMIT %s";
            final String filtered = "SELECT v, row_number() OVER () r FROM w WHERE test_latched_counter() AND v %% 3 <> 0 "
                    + "AND (v <> %d OR wait_wal_table('waiting')) LIMIT %s";
            final String[] limits = {"10", "2_100", "10", "2, 5", "5, 2_100", "10", "1400", "10", "2, 5", "5, 1_400"};
            final int[] waits = {4_000, 4_000, 5, 4, 2_090, 4_000, 4_000, 5, 7, 2_090};
            final int[] evaluated = {10, 2_100, 10, 5, 2_100, 14, 2_099, 14, 7, 2_099};
            final int[][] slices = {{0, 10}, {0, 2_100}, {0, 10}, {2, 5}, {5, 2_100}, {0, 10}, {0, 1_400}, {0, 10}, {2, 5}, {5, 1_400}};
            for (int i = 0; i < limits.length; i++) {
                final String sql = String.format(i < 5 ? windowed : filtered, waits[i], limits[i]);
                final StringBuilder expected = new StringBuilder(i < 5 ? "v\ts\n" : "v\tr\n");
                final int lo = slices[i][0];
                final int hi = slices[i][1];
                if (i < 5) {
                    for (int row = lo; row < hi; row++) {
                        final long v = row + 1L;
                        expected.append(v).append('\t').append((double) (v * (v + 1L) / 2)).append('\n');
                    }
                } else {
                    int keptIdx = 0;
                    for (int v = 1; v <= 5_000 && keptIdx < hi; v++) {
                        if (v % 3 != 0) {
                            if (keptIdx >= lo) {
                                expected.append(v).append('\t').append(keptIdx + 1).append('\n');
                            }
                            keptIdx++;
                        }
                    }
                }
                execute("INSERT INTO waiting VALUES (" + i + ")");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, waits[i] <= evaluated[i] ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(sql, expected.toString(), actual);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testStreamingWindowDeliversRowsBeforeOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (k INT, v DECIMAL(76,0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String max = "9".repeat(76);
            execute("INSERT INTO w VALUES (1, 1, 0), (2, 2, 1), (1, '" + max + "', 2)");
            final String sql = "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS 5 PRECEDING) s FROM w";
            final String first = "k\ts\n1\t1\n2\t2\n";
            assertBatch(sql + " LIMIT 2", first, null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int k = 1; k <= 2; k++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(k, cursor.getRecord().getInt(0));
                        }
                        CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                        TestUtils.assertEquals("sum aggregation failed: an overflow occurred", e.getFlyweightMessage());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowArgumentSharesNameWithComputedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tmp AS (SELECT rnd_symbol('abc', 'cde') sym, rnd_double() price, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts)");
            final RefTable tmp = loadTable("SELECT sym, price, ts FROM tmp");
            final int n = tmp.rowCount;
            final String[] sym = tmp.text("sym");
            final double[] price = tmp.doubles("price");
            final String[] negPrice = new String[n];
            final String[] dblPrice = new String[n];
            for (int r = 0; r < n; r++) {
                negPrice[r] = formatDouble(-price[r]);
                dblPrice[r] = formatDouble(price[r] * 2.0);
            }
            final int[][] parts = RefWindow.partition(n, r -> sym[r]);
            assertBatch("SELECT sym, -price price, lag(price) OVER (PARTITION BY sym) prev FROM tmp",
                    buildTable("sym\tprice\tprev", n, sym, negPrice, RefWindow.lagLead(n, parts, false, 1, false, tmp.nulls("price"), tmp.text("price"), "null")),
                    null);
            assertBatch("SELECT sym, price * 2 price, sum(price) OVER (PARTITION BY sym ORDER BY ts) s, ts FROM tmp",
                    buildTable("sym\tprice\ts\tts", n, sym, dblPrice, RefWindow.sumDouble(n, parts, RefWindow.Frame.running(), null, price), tmp.text("ts")),
                    "ts");
        });
    }

    @Test
    public void testWindowArgumentTypesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            // sums that are exact in whatever order an engine adds the values
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final RefTable at = loadTable("SELECT * FROM all_types");
            final int n = at.rowCount;
            final String[] tsText = at.text("ts");
            final long[] tsVals = at.longs("ts");
            final long[] boolVals = at.longs("a_boolean");
            final long[] byteVals = at.longs("a_byte");
            final long[] intVals = at.longs("a_int");
            final long[] longVals = at.longs("a_long");
            final String[] symText = at.text("a_symbol");
            final boolean[] symNulls = at.nulls("a_symbol");
            final int[][] partsAll = RefWindow.partition(n, null);
            final int[][] partsBool = RefWindow.partition(n, r -> boolVals[r]);
            final int[][] partsSym = RefWindow.partition(n, r -> symNulls[r] ? null : symText[r]);
            final int[][] partsByte = RefWindow.partition(n, r -> byteVals[r]);
            final int[][] partsTsDesc = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(tsVals[b], tsVals[a]));
            final int[][] partsLong = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpLong(longVals[a], longVals[b], true));
            final int[][] partsIntAsc = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpLong(intVals[a], intVals[b], true));
            final int[][] partsIntLong = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = RefWindow.cmpLong(intVals[a], intVals[b], true);
                return c != 0 ? c : RefWindow.cmpLong(longVals[a], longVals[b], true);
            });
            final int[][] partsBoolInt = RefWindow.partitionAndSort(n, r -> boolVals[r], (a, b) -> RefWindow.cmpLong(intVals[a], intVals[b], true));
            final RefWindow.Frame fRange1h = RefWindow.Frame.timeRange(-3_600_000_000L, 0, false);

            for (String column : new String[]{
                    "a_byte", "a_short", "a_int", "a_long", "a_float", "a_double", "a_date", "ts", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256"
            }) {
                final boolean isIntLike = column.equals("a_byte") || column.equals("a_short") || column.equals("a_int") || column.equals("a_long");
                final boolean isFloatLike = column.equals("a_float") || column.equals("a_double");
                final boolean isDate = column.equals("a_date");
                final boolean isTs = column.equals("ts");
                final boolean isDec = column.startsWith("a_decimal");
                final boolean[] nulls = at.nulls(column);
                final String[] colText = at.text(column);
                final String[] winFmt = isFloatLike ? at.asDoubleText(column) : colText;
                final String nullVal = isIntLike || isFloatLike ? "null" : "";
                final String[] mi;
                final String[] ma;
                final String[] mr;
                if (isIntLike) {
                    final long[] vals = at.longs(column);
                    mi = RefWindow.minMaxLong(n, partsBool, RefWindow.Frame.whole(), null, vals, false);
                    ma = RefWindow.minMaxLong(n, partsTsDesc, RefWindow.Frame.running(), null, vals, true);
                    mr = RefWindow.minMaxLong(n, partsAll, fRange1h, tsVals, vals, true);
                } else if (isFloatLike) {
                    final double[] vals = at.doubles(column);
                    mi = RefWindow.minMaxDouble(n, partsBool, RefWindow.Frame.whole(), null, vals, false);
                    ma = RefWindow.minMaxDouble(n, partsTsDesc, RefWindow.Frame.running(), null, vals, true);
                    mr = RefWindow.minMaxDouble(n, partsAll, fRange1h, tsVals, vals, true);
                } else if (isDate || isTs) {
                    final long[] vals = at.longs(column);
                    mi = RefWindow.minMaxTimestamp(n, partsBool, RefWindow.Frame.whole(), null, vals, false, false, isDate);
                    ma = RefWindow.minMaxTimestamp(n, partsTsDesc, RefWindow.Frame.running(), null, vals, true, false, isDate);
                    mr = RefWindow.minMaxTimestamp(n, partsAll, fRange1h, tsVals, vals, true, false, isDate);
                } else {
                    assert isDec;
                    final BigDecimal[] vals = at.decimals(column);
                    mi = RefWindow.decimalMinMax(n, partsBool, RefWindow.Frame.whole(), null, vals, false);
                    ma = RefWindow.decimalMinMax(n, partsTsDesc, RefWindow.Frame.running(), null, vals, true);
                    mr = RefWindow.decimalMinMax(n, partsAll, fRange1h, tsVals, vals, true);
                }
                final String sql = "SELECT ts, " + column + " v, "
                        + "min(" + column + ") OVER (PARTITION BY a_boolean) mi, "
                        + "max(" + column + ") OVER (ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ma, "
                        + "count(" + column + ") OVER (PARTITION BY a_symbol) c, "
                        + "first_value(" + column + ") OVER (PARTITION BY a_symbol ORDER BY ts) f, "
                        + "last_value(" + column + ") OVER (ORDER BY a_long ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) l, "
                        + "nth_value(" + column + ", 2) OVER (PARTITION BY a_boolean ORDER BY ts) n, "
                        + "lag(" + column + ", 2) OVER (PARTITION BY a_symbol ORDER BY ts) lg, "
                        + "lead(" + column + ") OVER (ORDER BY a_int DESC) ld, "
                        + "max(" + column + ") OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) mr "
                        + "FROM all_types";
                final String expected = buildTable("ts\tv\tmi\tma\tc\tf\tl\tn\tlg\tld\tmr", n,
                        tsText, colText, mi, ma,
                        RefWindow.countCol(n, partsSym, RefWindow.Frame.whole(), null, nulls),
                        RefWindow.firstValue(n, partsSym, RefWindow.Frame.running(), null, false, nulls, winFmt, nullVal),
                        RefWindow.lastValue(n, partsLong, RefWindow.Frame.rows(-2, 0), null, false, nulls, winFmt, nullVal),
                        RefWindow.nthValue(n, partsBool, RefWindow.Frame.running(), null, 2, false, nulls, winFmt, nullVal),
                        RefWindow.lagLead(n, partsSym, false, 2, false, nulls, winFmt, nullVal),
                        RefWindow.lagLead(n, partsIntAsc, false, 1, false, nulls, winFmt, nullVal),
                        mr);
                assertBatch(sql, expected, "ts");
            }
            for (String column : new String[]{"a_byte", "a_short", "a_int", "a_long", "a_float", "a_double", "a_decimal8", "a_decimal64", "a_decimal128"}) {
                final String sql = "SELECT ts, " + column + " v, "
                        + "sum(" + column + ") OVER (PARTITION BY a_symbol ORDER BY ts ROWS 3 PRECEDING) s, "
                        + "avg(" + column + ") OVER (ORDER BY a_int, a_long) a, "
                        + "sum(" + column + ") OVER (PARTITION BY a_boolean) sp "
                        + "FROM all_types";
                final String[] s;
                final String[] a;
                final String[] sp;
                if (column.startsWith("a_decimal")) {
                    final int scale = ColumnType.getDecimalScale(at.types[at.col(column)]);
                    final BigDecimal[] vals = at.decimals(column);
                    s = RefWindow.decimalSum(n, partsSym, RefWindow.Frame.rows(-3, 0), null, vals, scale);
                    a = RefWindow.decimalAvg(n, partsIntLong, RefWindow.Frame.running(), null, vals, scale);
                    sp = RefWindow.decimalSum(n, partsBool, RefWindow.Frame.whole(), null, vals, scale);
                    assertBatch(sql, buildTable("ts\tv\ts\ta\tsp", n, tsText, at.text(column), s, a, sp), "ts");
                } else {
                    final double[] vals = at.doubles(column);
                    s = RefWindow.sumDouble(n, partsSym, RefWindow.Frame.rows(-3, 0), null, vals);
                    a = RefWindow.avgDouble(n, partsIntLong, RefWindow.Frame.running(), null, vals);
                    sp = RefWindow.sumDouble(n, partsBool, RefWindow.Frame.whole(), null, vals);
                    final String expected = buildTable("ts\tv\ts\ta\tsp", n, tsText, at.text(column), s, a, sp);
                    if (column.equals("a_float")) {
                        assertBatchWithStatistics(sql, expected, "s", "a", "sp");
                    } else {
                        assertBatch(sql, expected, "ts");
                    }
                }
            }
            assertBatch("""
                    SELECT ts, count(a_char) OVER (PARTITION BY a_symbol) c_char, count(a_ipv4) OVER (ORDER BY ts) c_ipv4,
                    count(a_string) OVER (PARTITION BY a_boolean ORDER BY a_int) c_string,
                    count(a_varchar) OVER (ORDER BY ts ROWS 10 PRECEDING) c_varchar, count(a_symbol) OVER (PARTITION BY a_byte) c_symbol
                    FROM all_types
                    """, buildTable("ts\tc_char\tc_ipv4\tc_string\tc_varchar\tc_symbol", n,
                    tsText,
                    RefWindow.countCol(n, partsSym, RefWindow.Frame.whole(), null, at.nulls("a_char")),
                    RefWindow.countCol(n, partsAll, RefWindow.Frame.running(), null, at.nulls("a_ipv4")),
                    RefWindow.countCol(n, partsBoolInt, RefWindow.Frame.running(), null, at.nulls("a_string")),
                    RefWindow.countCol(n, partsAll, RefWindow.Frame.rows(-10, 0), null, at.nulls("a_varchar")),
                    RefWindow.countCol(n, partsByte, RefWindow.Frame.whole(), null, symNulls)), "ts");
        });
    }

    @Test
    public void testWindowBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            final RefTable at = loadTable("SELECT ts, a_int, a_long, a_varchar FROM all_types");
            final String sql = """
                    SELECT ts, a_long, lag(a_long, 1, $1) OVER (PARTITION BY a_int % $2 ORDER BY ts) l,
                    rank() OVER (PARTITION BY a_long % $2 ORDER BY a_varchar) r,
                    sum(a_long + $1) OVER (ORDER BY ts ROWS 2 PRECEDING) s
                    FROM all_types WHERE a_long > $3
                    """;
            final long[][] bindingsList = {{-1, 3, 0}, {7, 2, 500}, {0, 10, -1_000}, {-1, 3, 0}};
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (long[] bindings : bindingsList) {
                    for (int i = 0; i < bindings.length; i++) {
                        bindVariableService.setLong(i, bindings[i]);
                    }
                    final long b1 = bindings[0];
                    final long b2 = bindings[1];
                    final long b3 = bindings[2];
                    final IntList kept = new IntList();
                    final long[] allLong = at.longs("a_long");
                    for (int r = 0; r < at.rowCount; r++) {
                        if (allLong[r] != Numbers.LONG_NULL && allLong[r] > b3) {
                            kept.add(r);
                        }
                    }
                    final int m = kept.size();
                    final String[] tsT = new String[m];
                    final String[] longT = new String[m];
                    final long[] iMod = new long[m];
                    final long[] lMod = new long[m];
                    final String[] vcT = new String[m];
                    final boolean[] vcN = new boolean[m];
                    final double[] sumArg = new double[m];
                    for (int i = 0; i < m; i++) {
                        final int r = kept.getQuick(i);
                        tsT[i] = at.text("ts")[r];
                        longT[i] = at.text("a_long")[r];
                        final long iv = at.longs("a_int")[r];
                        iMod[i] = iv == Numbers.LONG_NULL ? Numbers.LONG_NULL : iv % b2;
                        lMod[i] = allLong[r] % b2;
                        vcT[i] = at.text("a_varchar")[r];
                        vcN[i] = at.nulls("a_varchar")[r];
                        sumArg[i] = (double) (allLong[r] + b1);
                    }
                    final int[][] pLag = RefWindow.partition(m, r -> iMod[r]);
                    final IntBinaryOperator vcCmp = (a, b) -> RefWindow.cmpVarchar(vcT[a], vcN[a], vcT[b], vcN[b], true);
                    final int[][] pRank = RefWindow.partitionAndSort(m, r -> lMod[r], vcCmp);
                    final int[][] pAll = RefWindow.partition(m, null);
                    final String expected = buildTable("ts\ta_long\tl\tr\ts", m, tsT, longT,
                            RefWindow.lagLead(m, pLag, false, 1, false, new boolean[m], longT, Long.toString(b1)),
                            RefWindow.rank(m, pRank, vcCmp),
                            RefWindow.sumDouble(m, pAll, RefWindow.Frame.rows(-2, 0), null, sumArg));
                    TestUtils.assertEquals(sortedRows(expected), printSorted(factory, false));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowBoundedSumAndAverageOfOneAndOfTwoColumns() throws Exception {
        // bounded sliding windows over exact binary values: sums and averages are exact in any order
        assertMemoryLeak(() -> {
            final int rows = 65_536;
            execute("""
                    CREATE TABLE rings AS (
                        SELECT ts, k, d, d e FROM (
                            SELECT ((x - 1) / 2048)::TIMESTAMP ts, (x % 1024)::INT k,
                                CASE WHEN (x / 1024) % 17 < 4 THEN NULL::DOUBLE
                                    WHEN x % 5 = 0 THEN -1e12 WHEN x % 5 = 2 THEN 1e12 ELSE -0.125 END d
                            FROM long_sequence(65536)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final RefTable rings = loadTable("SELECT ts, k, d FROM rings WHERE k < 2");
            final int rn = rings.rowCount;
            final long[] rTs = rings.longs("ts");
            final long[] rK = rings.longs("k");
            final double[] rD = rings.doubles("d");
            final int[][] rParts = RefWindow.partition(rn, r -> rK[r]);
            final Object[][] framePairs = {
                    {"ROWS 8 PRECEDING", RefWindow.Frame.rows(-8, 0), "ROWS 3 PRECEDING", RefWindow.Frame.rows(-3, 0)},
                    {"ROWS BETWEEN 8 PRECEDING AND 2 PRECEDING", RefWindow.Frame.rows(-8, -2), "ROWS BETWEEN 8 PRECEDING AND 1 PRECEDING", RefWindow.Frame.rows(-8, -1)},
                    {"RANGE 2 MICROSECONDS PRECEDING", RefWindow.Frame.timeRange(-2, 0, false), "RANGE 2 MILLISECONDS PRECEDING", RefWindow.Frame.timeRange(-2_000, 0, false)}
            };
            for (Object[] fp : framePairs) {
                final String from = " FROM rings WHERE k < 2 WINDOW w AS (PARTITION BY k ORDER BY ts " + fp[0]
                        + "), v AS (PARTITION BY k ORDER BY ts " + fp[2] + ")";
                final String sql = "SELECT ts, sum(d) OVER w, avg(d) OVER v" + from;
                final String expectedStr = buildTable("ts\tsum\tavg", rn, rings.text("ts"),
                        RefWindow.sumDouble(rn, rParts, (RefWindow.Frame) fp[1], rTs, rD),
                        RefWindow.avgDouble(rn, rParts, (RefWindow.Frame) fp[3], rTs, rD));
                assertBatchExact(sql, expectedStr);
                Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            }
            final long[] expected = new long[2 * rows];
            final Object[][] singleFrames = {
                    {"ROWS 15 PRECEDING", RefWindow.Frame.rows(-15, 0)},
                    {"ROWS BETWEEN 15 PRECEDING AND 3 PRECEDING", RefWindow.Frame.rows(-15, -3)},
                    {"ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", RefWindow.Frame.rows(Long.MIN_VALUE, -3)},
                    {"RANGE BETWEEN 6 MICROSECONDS PRECEDING AND CURRENT ROW", RefWindow.Frame.timeRange(-6, 0, false)},
                    {"RANGE BETWEEN 18 MICROSECONDS PRECEDING AND 3 MICROSECONDS PRECEDING", RefWindow.Frame.timeRange(-18, -3, false)},
                    {"RANGE BETWEEN UNBOUNDED PRECEDING AND 3 MICROSECONDS PRECEDING", RefWindow.Frame.timeRange(Long.MIN_VALUE, -3, false)}
            };
            for (Object[] sf : singleFrames) {
                final String frame = (String) sf[0];
                final RefWindow.Frame refFrame = (RefWindow.Frame) sf[1];
                final String window = " WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                final String subSql = "SELECT ts, sum(d) OVER w, avg(d) OVER w FROM rings WHERE k < 2" + window;
                final String subExp = buildTable("ts\tsum\tavg", rn, rings.text("ts"),
                        RefWindow.sumDouble(rn, rParts, refFrame, rTs, rD),
                        RefWindow.avgDouble(rn, rParts, refFrame, rTs, rD));
                assertBatchExact(subSql, subExp);
                Assert.assertEquals(subSql, 0, windowKernelCachedWindows(subSql, QueryEngine.BATCH));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (int pass = 0; pass < 2; pass++) {
                        final String arg = pass == 0 ? "e" : "d";
                        final String query = "SELECT sum(d) OVER w s, avg(" + arg + ") OVER w a FROM rings" + window;
                        try (RecordCursorFactory factory = select(query)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                int index = 0;
                                while (cursor.hasNext()) {
                                    for (int column = 0; column < 2; column++) {
                                        final long bits = Double.doubleToRawLongBits(record.getDouble(column));
                                        if (pass == 0) {
                                            expected[index++] = bits;
                                        } else {
                                            Assert.assertEquals(expected[index++], bits);
                                        }
                                    }
                                }
                                Assert.assertEquals(expected.length, index);
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowCancellation() throws Exception {
        // the test trips each check in turn by its count, to which the owner adds a check each time it waits for a driver
        // that waits for an asynchronous read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final RefTable at = loadTable("SELECT a_int, a_varchar, a_symbol, a_double, ts FROM all_types");
            final int n = at.rowCount;
            final String[] intT = at.text("a_int");
            final long[] intV = at.longs("a_int");
            final String[] vcT = at.text("a_varchar");
            final boolean[] vcN = at.nulls("a_varchar");
            final String[] symT = at.text("a_symbol");
            final boolean[] symN = at.nulls("a_symbol");
            final double[] dblV = at.doubles("a_double");
            final IntBinaryOperator vcCmp = (a, b) -> RefWindow.cmpVarchar(vcT[a], vcN[a], vcT[b], vcN[b], true);
            final int[][] pSymVc = RefWindow.partitionAndSort(n, r -> symN[r] ? null : symT[r], vcCmp);
            final int[][] pIntMod10 = RefWindow.partition(n, r -> intV[r] == Numbers.LONG_NULL ? null : intV[r] % 10);
            final int[][] pSymTs = RefWindow.partition(n, r -> symN[r] ? null : symT[r]);
            final int[][] pAll = RefWindow.partition(n, null);
            final String[][] queries = {
                    {
                            "SELECT a_int, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar) r, max(a_double) OVER (PARTITION BY a_int % 10) m FROM all_types",
                            buildTable("a_int\ta_varchar\tr\tm", n, intT, vcT,
                                    RefWindow.rank(n, pSymVc, vcCmp),
                                    RefWindow.minMaxDouble(n, pIntMod10, RefWindow.Frame.whole(), null, dblV, true))
                    },
                    {
                            "SELECT a_int, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn, sum(a_double) OVER (ORDER BY ts ROWS 10 PRECEDING) s FROM all_types",
                            buildTable("a_int\trn\ts", n, intT,
                                    RefWindow.rowNumber(n, pSymTs),
                                    RefWindow.sumDouble(n, pAll, RefWindow.Frame.rows(-10, 0), null, dblV))
                    }
            };
            for (String[] q : queries) {
                final String sql = q[0];
                final String expected = q[1];
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    long cancelledEmissions = 0;
                    boolean isEndCancelled = false;
                    // trips at each check in turn: in the scan, while the window computes, while it emits and before the end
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
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.assertEquals(10_000, rowCount);
                            break;
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            // no check follows those between the last row and the end
                            Assert.assertTrue(!isEndCancelled || rowCount == 10_000);
                            isEndCancelled = rowCount == 10_000;
                            if (rowCount > 0 && !isEndCancelled) {
                                cancelledEmissions++;
                            }
                        }
                    }
                    Assert.assertTrue(cancelledEmissions > 0);
                    Assert.assertTrue(isEndCancelled);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    assertFactory(expected, factory);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            execute("CREATE TABLE tops AS (SELECT ts, a_int FROM all_types WHERE ts < '2024-01-01T03') TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE tops ADD COLUMN a_varchar VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN a_symbol SYMBOL");
            execute("ALTER TABLE tops ADD COLUMN a_double DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN a_long LONG");
            execute("INSERT INTO tops SELECT ts, a_int, a_varchar, a_symbol, a_double, a_long FROM all_types WHERE ts >= '2024-01-01T03'");
            final RefTable tops = loadTable("SELECT ts, a_int, a_varchar, a_symbol, a_double, a_long FROM tops");
            final RefTable at = loadTable("SELECT ts, a_varchar, a_array, a_binary, a_long256, a_symbol, a_string, a_double FROM all_types");
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertParquetPartitions("tops", 4);
            final int tn = tops.rowCount;
            final String[] tTs = tops.text("ts");
            final String[] tIntT = tops.text("a_int");
            final long[] tIntV = tops.longs("a_int");
            final String[] tVcT = tops.text("a_varchar");
            final boolean[] tVcN = tops.nulls("a_varchar");
            final String[] tSymT = tops.text("a_symbol");
            final boolean[] tSymN = tops.nulls("a_symbol");
            final double[] tDblV = tops.doubles("a_double");
            final String[] tDblT = tops.text("a_double");
            final String[] tLongT = tops.text("a_long");
            final boolean[] tLongN = tops.nulls("a_long");
            final int[][] pTopsAll = RefWindow.partition(tn, null);
            final int[][] pTopsSym = RefWindow.partition(tn, r -> tSymN[r] ? null : tSymT[r]);
            final int[][] pTopsInt3 = RefWindow.partition(tn, r -> tIntV[r] == Numbers.LONG_NULL ? null : tIntV[r] % 3);
            final int[][] pTopsInt5 = RefWindow.partition(tn, r -> tIntV[r] == Numbers.LONG_NULL ? null : tIntV[r] % 5);
            final IntBinaryOperator vcDescCmp = (a, b) -> RefWindow.cmpVarchar(tVcT[a], tVcN[a], tVcT[b], tVcN[b], false);
            final int[][] pTopsSymVcDesc = RefWindow.partitionAndSort(tn, r -> tSymN[r] ? null : tSymT[r], vcDescCmp);
            final int[][] pTopsDbl = RefWindow.partitionAndSort(tn, null, (a, b) -> RefWindow.cmpDouble(tDblV[a], tDblV[b], true));
            assertBatch("""
                    SELECT ts, a_int, a_symbol, a_double, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn,
                    sum(a_double) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 5 PRECEDING) s, lag(a_long) OVER (ORDER BY ts) l,
                    lag(a_symbol) OVER (PARTITION BY a_int % 3 ORDER BY ts) ls
                    FROM tops
                    """, buildTable("ts\ta_int\ta_symbol\ta_double\trn\ts\tl\tls", tn,
                    tTs, tIntT, tSymT, tDblT,
                    RefWindow.rowNumber(tn, pTopsSym),
                    RefWindow.sumDouble(tn, pTopsSym, RefWindow.Frame.rows(-5, 0), null, tDblV),
                    RefWindow.lagLead(tn, pTopsAll, false, 1, false, tLongN, tLongT, "null"),
                    RefWindow.lagLead(tn, pTopsInt3, false, 1, false, tSymN, tSymT, "")), "ts");
            assertBatch("""
                    SELECT ts, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar DESC) r,
                    count(a_varchar) OVER (PARTITION BY a_int % 5) c, first_value(a_long) OVER (ORDER BY a_double) f
                    FROM tops
                    """, buildTable("ts\ta_varchar\tr\tc\tf", tn,
                    tTs, tVcT,
                    RefWindow.rank(tn, pTopsSymVcDesc, vcDescCmp),
                    RefWindow.countCol(tn, pTopsInt5, RefWindow.Frame.whole(), null, tVcN),
                    RefWindow.firstValue(tn, pTopsDbl, RefWindow.Frame.running(), null, false, tLongN, tLongT, "null")), "ts");

            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            final int an = at.rowCount;
            final String[] aSymT = at.text("a_symbol");
            final boolean[] aSymN = at.nulls("a_symbol");
            final String[] aStrT = at.text("a_string");
            final boolean[] aStrN = at.nulls("a_string");
            final IntBinaryOperator strAscCmp = (a, b) -> RefWindow.cmpStr(aStrT[a], aStrN[a], aStrT[b], aStrN[b], true);
            final int[][] pAtSymStr = RefWindow.partitionAndSort(an, r -> aSymN[r] ? null : aSymT[r], strAscCmp);
            final int[][] pAtAll = RefWindow.partition(an, null);
            assertBatch("""
                    SELECT ts, a_varchar, a_array, a_binary, a_long256, dense_rank() OVER (PARTITION BY a_symbol ORDER BY a_string) dr,
                    avg(a_double) OVER (ORDER BY ts RANGE BETWEEN 30 MINUTE PRECEDING AND CURRENT ROW) a
                    FROM all_types
                    """, buildTable("ts\ta_varchar\ta_array\ta_binary\ta_long256\tdr\ta", an,
                    at.text("ts"), at.text("a_varchar"), at.text("a_array"), at.text("a_binary"), at.text("a_long256"),
                    RefWindow.denseRank(an, pAtSymStr, strAscCmp),
                    RefWindow.avgDouble(an, pAtAll, RefWindow.Frame.timeRange(-1_800_000_000L, 0, false), at.longs("ts"), at.doubles("a_double"))), "ts");
        });
    }

    @Test
    public void testWindowDeliveredFromSortCastProjectionAndSubsampleDescEdges() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 5)::INT sym,
                            (x / 3.0)::DOUBLE d_trunc,
                            (((x - 1) / 4) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE empty_s (sym SYMBOL, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    CREATE TABLE edge_s AS (
                        SELECT
                            CASE WHEN x <= 50 THEN 'a' WHEN x <= 51 THEN 'single' ELSE 'b' END::SYMBOL sym,
                            CASE WHEN x <= 50 THEN NULL ELSE (x % 17)::DOUBLE END d,
                            (((x - 1) / 3) * 1_800_000_000L)::TIMESTAMP ts
                        FROM long_sequence(150)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Group 7a: WindowStep.deliveredFromSort() MUST NOT treat type-changing CAST projections above SortPlan as preserving sort order.
            // INT 2 < 10, but STRING '10' < '2'!
            final int tn = 200;
            final String[] idText = new String[tn];
            final String[] dIntText = new String[tn];
            final int[] dIntVal = new int[tn];
            for (int r = 0; r < tn; r++) {
                final int id = r + 1;
                idText[r] = Integer.toString(id);
                dIntVal[r] = (int) (id / 3.0);
                dIntText[r] = Integer.toString(dIntVal[r]);
            }
            final int[][] pStr = RefWindow.partitionAndSort(tn, null, (a, b) -> idText[a].compareTo(idText[b]));
            final String q7a1 = """
                    SELECT id, k_str,
                        row_number() OVER (ORDER BY k_str) rn,
                        rank() OVER (ORDER BY k_str) rk
                    FROM (
                        SELECT id, id::STRING k_str
                        FROM (SELECT id FROM t ORDER BY id)
                    )""";
            final String exp7a1 = buildTable("id\tk_str\trn\trk", tn, idText, idText,
                    RefWindow.rowNumber(tn, pStr),
                    RefWindow.rank(tn, pStr, (a, b) -> idText[a].compareTo(idText[b])));
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q7a1, exp7a1, printBatch(compiler, context, q7a1));
            }
            final int[][] pDInt = RefWindow.partitionAndSort(tn, null, (a, b) -> {
                final int c = Integer.compare(dIntVal[a], dIntVal[b]);
                return c != 0 ? c : Integer.compare(b, a);
            });
            final String q7a2 = """
                    SELECT id, d_int,
                        row_number() OVER (ORDER BY d_int, id DESC) rn
                    FROM (
                        SELECT id, d_trunc::INT d_int
                        FROM (SELECT id, d_trunc FROM t ORDER BY d_trunc)
                    )""";
            final String exp7a2 = buildTable("id\td_int\trn", tn, idText, dIntText, RefWindow.rowNumber(tn, pDInt));
            for (int pass = 0; pass < 2; pass++) {
                TestUtils.assertEquals(q7a2, exp7a2, printBatch(compiler, context, q7a2));
            }

            // Group 7b: SUBSAMPLE ... ORDER BY ts DESC edge cases: empty table, all-NULL slice, single-row slice, ties, multi-partition storage.
            final RefTable edgeDescAll = loadTable(compiler, context, "SELECT sym, ts, d FROM edge_s ORDER BY ts DESC");
            final RefTable edgeDescA = loadTable(compiler, context, "SELECT ts, d FROM edge_s WHERE sym = 'a' ORDER BY ts DESC");
            final RefTable edgeDescSingle = loadTable(compiler, context, "SELECT ts, d FROM edge_s WHERE sym = 'single' ORDER BY ts DESC");
            for (String method : new String[]{"minmax(d, 10)", "lttb(d, 10)", "sdt(d, 0.5)", "m4(d, 12)", "uniform(10)", "cadence(3)"}) {
                final String qEmpty = "SELECT ts, d FROM (SELECT ts, d FROM empty_s ORDER BY ts DESC) SUBSAMPLE " + method;
                TestUtils.assertEquals(qEmpty, "ts\td\n", printBatch(compiler, context, qEmpty));

                final String qA = "SELECT ts, d FROM (SELECT ts, d FROM edge_s WHERE sym = 'a' ORDER BY ts DESC) SUBSAMPLE " + method;
                TestUtils.assertEquals(qA, evalSubsampleClause(edgeDescA, method, false), printBatch(compiler, context, qA));

                final String qSingle = "SELECT ts, d FROM (SELECT ts, d FROM edge_s WHERE sym = 'single' ORDER BY ts DESC) SUBSAMPLE " + method;
                TestUtils.assertEquals(qSingle, evalSubsampleClause(edgeDescSingle, method, false), printBatch(compiler, context, qSingle));

                final String qAll = "SELECT sym, ts, d FROM (SELECT sym, ts, d FROM edge_s ORDER BY ts DESC) SUBSAMPLE " + method;
                TestUtils.assertEquals(qAll, evalSubsampleClause(edgeDescAll, method, true), printBatch(compiler, context, qAll));
            }
        });
    }

    @Test
    public void testWindowEmptyTableAndSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP, g SYMBOL, x LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            final String streaming = "SELECT ts, x, row_number() OVER (PARTITION BY g ORDER BY ts) rn, lag(x) OVER (ORDER BY ts) l, sum(x) OVER (ORDER BY ts ROWS 1 PRECEDING) s FROM w";
            final String cached = "SELECT ts, x, rank() OVER (ORDER BY v DESC) r, lead(x) OVER (ORDER BY x) ld, count(*) OVER (PARTITION BY g) c FROM w";
            assertBatch(streaming, "ts\tx\trn\tl\ts\n", "ts");
            assertBatch(cached, "ts\tx\tr\tld\tc\n", "ts");
            execute("INSERT INTO w VALUES ('2024-01-01T00:00:00.000000Z', 'a', 7, 'p')");
            assertBatch(streaming, "ts\tx\trn\tl\ts\n2024-01-01T00:00:00.000000Z\t7\t1\tnull\t7.0\n", "ts");
            assertBatch(cached, "ts\tx\tr\tld\tc\n2024-01-01T00:00:00.000000Z\t7\t1\tnull\t1\n", "ts");
            assertBatch(streaming + " WHERE x > 7", "ts\tx\trn\tl\ts\n", "ts");
            assertBatch(cached + " WHERE x > 7", "ts\tx\tr\tld\tc\n", "ts");
        });
    }

    @Test
    public void testWindowFailuresReleaseEverything() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            // the second window fails to build after the first one and its partition keys are built
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String badRangeType = "SELECT row_number() OVER (PARTITION BY a_symbol ORDER BY ts), sum(a_int) OVER (PARTITION BY a_symbol ORDER BY a_string RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM all_types";
                assertException(
                        badRangeType,
                        badRangeType.indexOf("a_string"),
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type: STRING"
                );
                final String badPercentileFrame = "SELECT rank() OVER (ORDER BY a_int), percentile_cont(a_double, 0.5) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM all_types";
                assertException(
                        badPercentileFrame,
                        badPercentileFrame.indexOf("FOLLOWING"),
                        "frame end supports _number_ PRECEDING and CURRENT ROW only"
                );
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a sum over DECIMAL(76, 6) overflows at execution, while streaming and while computing retained rows
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT ts, sum(a_decimal256) OVER (ORDER BY ts) s FROM all_types",
                        "SELECT ts, sum(a_decimal256) OVER (ORDER BY a_int) s FROM all_types"
                }) {
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int execution = 0; execution < 2; execution++) {
                            // the sum of a retained row fails when it is read
                            final CairoException failure = Assert.assertThrows(sql, CairoException.class, () -> print(factory));
                            TestUtils.assertContains(failure.getFlyweightMessage(), "sum aggregation failed: an overflow occurred");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            final RefTable at = loadTable("SELECT ts, a_int, a_decimal64 FROM all_types");
            final int n = at.rowCount;
            final long[] intVals = at.longs("a_int");
            final int[][] pInt = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpLong(intVals[a], intVals[b], true));
            final int scale64 = ColumnType.getDecimalScale(at.types[at.col("a_decimal64")]);
            assertBatch("SELECT ts, sum(a_decimal64) OVER (ORDER BY a_int) s FROM all_types",
                    buildTable("ts\ts", n, at.text("ts"), RefWindow.decimalSum(n, pInt, RefWindow.Frame.running(), null, at.decimals("a_decimal64"), scale64)),
                    "ts");
        });
    }

    @Test
    public void testWindowFiniteCountBesideRunningAggregates() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 32_768;
            execute("""
                    CREATE TABLE counts AS (
                        SELECT (i % 32768)::INT k, CASE WHEN i / 32768 = 2 THEN 1.7976931348623157e308 * (i + 1)
                            WHEN (i / 32768) % 2 = 1 THEN (i % 32768)::DOUBLE + 0.25 END d,
                            CASE WHEN (i / 32768) % 3 = 0 THEN 1.0 END e, i::TIMESTAMP ts
                        FROM (SELECT x - 1 i FROM long_sequence(131072))
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM counts WINDOW w AS (PARTITION BY k ORDER BY ts)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String aggregate : new String[]{"sum", "ksum", "var_pop"}) {
                    final String wider = aggregate + "(d) OVER w";
                    final boolean variance = aggregate.equals("var_pop");
                    for (boolean countFirst : new boolean[]{true, false}) {
                        final String calls = countFirst ? "count(d) OVER w, " + wider : wider + ", count(d) OVER w";
                        try (RecordCursorFactory factory = select("SELECT k, " + calls + window)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                int rows = 0;
                                while (cursor.hasNext()) {
                                    final long count = (1 + rows++ / partitions) / 2;
                                    final double value = variance ? 0 : count * (record.getInt(0) + 0.25);
                                    final double projected = count == 0 ? Double.NaN : value;
                                    Assert.assertEquals(count, record.getLong(countFirst ? 1 : 2));
                                    Assert.assertEquals(Double.doubleToRawLongBits(projected), Double.doubleToRawLongBits(record.getDouble(countFirst ? 2 : 1)));
                                }
                                Assert.assertEquals(4 * partitions, rows);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // A bivariate state counts jointly finite pairs. A second column and a different frame need their own counters.
            final RefTable sub = loadTable("SELECT ts, k, d, e FROM counts WHERE k < 8");
            final int sn = sub.rowCount;
            final long[] sTs = sub.longs("ts");
            final long[] sK = sub.longs("k");
            final double[] sD = sub.doubles("d");
            final double[] sE = sub.doubles("e");
            final int[][] pDesc = RefWindow.partitionAndSort(sn, r -> sK[r], (a, b) -> Long.compare(sTs[b], sTs[a]));
            final String subSql = "SELECT ts, count(d) OVER w, avg(d) OVER w, stddev_samp(d) OVER w, corr(d,e) OVER w, count(e) OVER w,"
                    + " count(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
                    + " FROM counts WHERE k < 8 WINDOW w AS (PARTITION BY k ORDER BY ts DESC)";
            final String subExp = buildTable("ts\tcount\tavg\tstddev_samp\tcorr\tcount1\tcount2", sn,
                    sub.text("ts"),
                    RefWindow.countCol(sn, pDesc, RefWindow.Frame.running(), null, sub.nulls("d")),
                    RefWindow.avgDouble(sn, pDesc, RefWindow.Frame.running(), null, sD),
                    RefWindow.statDouble(sn, pDesc, RefWindow.Frame.running(), null, sD, "stddev_samp"),
                    RefWindow.bivariateDouble(sn, pDesc, RefWindow.Frame.running(), null, sD, sE, "corr"),
                    RefWindow.countCol(sn, pDesc, RefWindow.Frame.running(), null, sub.nulls("e")),
                    RefWindow.countCol(sn, pDesc, RefWindow.Frame.rows(-1, 0), null, sub.nulls("d")));
            assertBatchWithStatistics(subSql, subExp, "avg", "stddev_samp", "corr");
        });
    }

    @Test
    public void testWindowFollowupDecimalFamiliesMatchLegacy() throws Exception {
        // sum(), avg(), avg(x, scale), min() and max() over DECIMAL values of each width, with NULL, zero, the extremes
        // of each width and one step inside them, and over a column of NULLs alone, in every frame shape, partitioned or
        // not, streamed and over sorted rows, run on kernels and return exact DECIMAL window results; the shapes where
        // legacy returned wrong rows follow PostgreSQL, see testWindowFollowupDecimalWrongResultShapesFollowPostgres
        assertMemoryLeak(() -> {
            createWindowFollowupDecimalTable("dw", 3_000);
            final RefTable dw = loadTable("SELECT id, k, g, d8, d16, d32, d64, d128, d256, dn, ts FROM dw");
            final String[] windows = {"", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY g ORDER BY ts DESC"};
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
                    "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING",
                    "ROWS BETWEEN 2_147_483_000 PRECEDING AND 1_000 FOLLOWING"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            for (String window : windows) {
                final boolean isOrdered = window.contains("ORDER BY");
                final int[][] parts = partitionAndSortDecimalTable(dw, window);
                for (String frame : rows) {
                    assertBatchFollowupDecimalCalls("dw", dw, parts, window, frame);
                }
                if (window.endsWith("ORDER BY ts") || window.endsWith("ORDER BY ts DESC")) {
                    for (String frame : ranges) {
                        assertBatchFollowupDecimalCalls("dw", dw, parts, window, frame);
                    }
                }
                if (!isOrdered) {
                    assertBatchFollowupDecimalCalls("dw", dw, parts, window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge, and rings wrap
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                final int[][] partKTs = partitionAndSortDecimalTable(dw, "PARTITION BY k ORDER BY ts");
                for (String frame : new String[]{"ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING",
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING"}) {
                    assertBatchFollowupDecimalCalls("dw", dw, partKTs, "PARTITION BY k ORDER BY ts", frame);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // an empty table, and one row
            createWindowFollowupDecimalTable("dw_one", 1);
            final RefTable dwOne = loadTable("SELECT id, k, g, d8, d16, d32, d64, d128, d256, dn, ts FROM dw_one");
            assertBatchFollowupDecimalCalls("dw_one", dwOne, partitionAndSortDecimalTable(dwOne, "ORDER BY ts"),
                    "ORDER BY ts", "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW");
            assertBatchFollowupDecimalCalls("dw_one", dwOne, partitionAndSortDecimalTable(dwOne, ""), "", "");
            execute("CREATE TABLE dw_empty AS (SELECT * FROM dw WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            final RefTable dwEmpty = loadTable("SELECT id, k, g, d8, d16, d32, d64, d128, d256, dn, ts FROM dw_empty");
            assertBatchFollowupDecimalCalls("dw_empty", dwEmpty, partitionAndSortDecimalTable(dwEmpty, "PARTITION BY k ORDER BY ts"),
                    "PARTITION BY k ORDER BY ts", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW");
            assertBatchFollowupDecimalCalls("dw_empty", dwEmpty, partitionAndSortDecimalTable(dwEmpty, "PARTITION BY k"), "PARTITION BY k", "");
        });
    }

    @Test
    public void testWindowFollowupDecimalOverflowFailsLikeLegacy() throws Exception {
        // a sum of DECIMAL256 values past 76 digits fails at the call's argument: as a value adds to
        // a running, sliding or whole frame and to a time range, and as a sliding sum that a leaving value took past the
        // limit is written; a streamed window delivers the rows before the failing one and runs again after the failure;
        // avg() fails as its sum does, but divides a sliding sum that a leaving value took past the limit, and avg(x,
        // scale) fails when rescaling overflows
        assertMemoryLeak(() -> {
            final String big = "9" + "0".repeat(75) + "m";
            final String bigPlain = big.substring(0, 76);
            final String thirdPlain = "3" + "0".repeat(75);
            execute("CREATE TABLE ov (id INT, v DECIMAL(76, 0), f DECIMAL(6, 6), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ov VALUES (1, " + big + ", 0.5m, '2024-01-01T00:00:01'), (2, " + big + ", NULL, '2024-01-01T00:00:02'), "
                    + "(3, -" + big + ", 0.25m, '2024-01-01T00:00:03'), (4, NULL, NULL, '2024-01-01T00:00:04')");
            final String sumOverflow = "sum aggregation failed: an overflow occurred";
            final String avgOverflow = "avg aggregation failed: an overflow occurred";
            final String[][] failures = {
                    {"SELECT id, sum(v) OVER (ORDER BY ts) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER () s FROM ov WHERE id < 3", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts ROWS 1 PRECEDING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts RANGE 10 SECOND PRECEDING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY id) s FROM ov", sumOverflow},
                    {"SELECT id, avg(v) OVER (ORDER BY ts) a FROM ov", avgOverflow},
                    {"SELECT id, avg(v, 0) OVER (ORDER BY ts) a FROM ov", avgOverflow},
                    {"SELECT id, avg(f, 76) OVER (ORDER BY ts) a FROM ov", "avg aggregation failed: "}
            };
            for (String[] failure : failures) {
                final String sql = failure[0];
                TestUtils.assertContains(sql, batchFailureWithPosition(sql), failure[1]);
            }
            // the streamed window delivers the first row, fails at the argument at the second, and fails alike again
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, sum(v) OVER (ORDER BY ts) s FROM ov")) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getInt(0));
                        try {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), sumOverflow);
                            Assert.assertEquals(15, e.getPosition());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // the sum of all rows is 9e75: only a sum that has no 76 digits itself fails, not one of some of its values
            assertBatch("SELECT id, sum(v) OVER () s FROM ov", "id\ts\n1\t" + bigPlain + "\n2\t" + bigPlain
                    + "\n3\t" + bigPlain + "\n4\t" + bigPlain + "\n", null);
            // a sliding frame of 9e75 and 9e75 has the average 9e75 also as its second value joins
            assertBatch("SELECT id, avg(v, 0) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM ov", "id\ta\n1\t" + bigPlain + "\n2\t"
                    + bigPlain + "\n3\t" + thirdPlain + "\n4\t0\n", null);
            // in the order of id descending, the running sums are NULL, -9e75, 0 and 9e75, within 76 digits
            assertBatch("SELECT id, sum(v) OVER (ORDER BY id DESC) s, avg(v) OVER (ORDER BY id DESC) a FROM ov",
                    "id\ts\ta\n1\t" + bigPlain + "\t" + thirdPlain + "\n2\t0\t0\n3\t-" + bigPlain + "\t-" + bigPlain + "\n4\t\t\n", null);
            // the frame of rows 2 to 4 sums 9e75 + 9e75 once row 1's -9e75 left it: the sum fails as it is written, the
            // average of the two values is 9e75
            execute("CREATE TABLE ov2 (id INT, v DECIMAL(76, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ov2 VALUES (1, -" + big + ", '2024-01-01T00:00:01'), (2, " + big + ", '2024-01-01T00:00:02'), "
                    + "(3, " + big + ", '2024-01-01T00:00:03'), (4, NULL, '2024-01-01T00:00:04')");
            final String sliding = "SELECT id, sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s FROM ov2";
            TestUtils.assertContains(sliding, batchFailureWithPosition(sliding), sumOverflow);
            final String slidingAvg = "SELECT id, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM ov2";
            assertBatch(slidingAvg, "id\ta\n1\t-" + bigPlain + "\n2\t0\n3\t" + thirdPlain + "\n4\t" + bigPlain + "\n", null);
            Assert.assertEquals(0, windowKernelCachedWindows(slidingAvg, QueryEngine.BATCH));
        });
    }

    @Test
    public void testWindowFollowupDecimalRescaleToNarrowerTypeStreams() throws Exception {
        // avg(x, scale) into a narrower DECIMAL than its values', DECIMAL8 of DECIMAL16 values and DECIMAL64 of DECIMAL128
        // ones, streams its rows on the batch engine and matches HALF_EVEN averages of scale 0 both streamed and sorted
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dn (id INT, v DECIMAL(4, 2), w DECIMAL(20, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dn VALUES (1, 12.34m, 123.45m, '2024-01-01T00:00:01'), (2, NULL, -0.05m, '2024-01-01T00:00:02'),
                    (3, -0.50m, 99999999999999999.99m, '2024-01-01T00:00:03'), (4, 99.99m, NULL, '2024-01-01T00:00:04')""");
            final String expected = """
                    id\ta\tb
                    1\t12\t123
                    2\t12\t62
                    3\t0\t33333333333333374
                    4\t50\t33333333333333374
                    """;
            final String sortedSql = "SELECT id, avg(v, 0) OVER (ORDER BY id ROWS 1 PRECEDING) a, avg(w, 0) OVER (ORDER BY id) b FROM dn";
            final String sql = "SELECT id, avg(v, 0) OVER (ORDER BY ts ROWS 1 PRECEDING) a, avg(w, 0) OVER (ORDER BY ts) b FROM dn";
            assertBatch(sortedSql, expected, null);
            assertBatch(sql, expected, null);
            Assert.assertEquals(0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
        });
    }

    @Test
    public void testWindowFollowupDecimalWrongResultShapesFollowPostgres() throws Exception {
        // design D4: PostgreSQL semantics for W1 and W3 on DECIMAL frame aggregates: sums keep the scale,
        // averages round HALF_EVEN, and avg(w, 2) divides into scale 2
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dd (id INT, p SYMBOL, v DECIMAL(10, 2), w DECIMAL(40, 3), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dd VALUES
                    (1, 'a', 1.50m, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 2.000m, '2024-01-01T00:00:02'),
                    (3, 'a', 3.25m, -1.500m, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 5.00m, 4.250m, '2024-01-01T00:00:05'), (6, 'a', -6.75m, 0.000m, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row
            final StringSink rows = new StringSink();
            rows.put("id\ts\ta\tmi\tma\tsw\taw\n");
            for (int id = 1; id <= 6; id++) {
                rows.put(id).put("\t3.00\t0.75\t-6.75\t5.00\t4.750\t1.19\n");
            }
            final String w1 = """
                    SELECT id, sum(v) OVER w s, avg(v) OVER w a, min(v) OVER w mi, max(v) OVER w ma, sum(w) OVER w sw, avg(w, 2) OVER w aw
                    FROM dd WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            assertBatch(w1, rows.toString(), null);
            Assert.assertEquals(1, windowKernelCachedWindows(w1, QueryEngine.BATCH));
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertBatch("""
                    SELECT id, sum(v) OVER w s, avg(v) OVER w a, min(v) OVER w mi, max(v) OVER w ma, sum(w) OVER w sw, avg(w, 2) OVER w aw
                    FROM dd WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\ts\ta\tmi\tma\tsw\taw
                    1\t-3.50\t-1.75\t-6.75\t3.25\t-1.500\t-0.75
                    2\t5.00\t5.00\t5.00\t5.00\t4.250\t4.25
                    3\t-5.25\t-2.62\t-6.75\t1.50\t0.000\t0.00
                    4\t-2.00\t-0.67\t-6.75\t3.25\t-1.500\t-0.75
                    5\t\t\t\t\t2.000\t2.00
                    6\t4.75\t2.38\t1.50\t3.25\t-1.500\t-1.50
                    """, null);
        });
    }

    @Test
    public void testWindowFollowupEmaKeepsUnselectedDesignatedTimestamp() throws Exception {
        // a moving average that decays over time reads the designated timestamps of its rows, which the window's input
        // keeps whether or not the query reads them otherwise: in a window over sorted rows, after a filter, beside a
        // computed column, under a sub-query that drops the timestamp and in a streamed window
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ema VALUES (1, 2, 10.0, 1.0, '2024-01-01T00:00:01'), (2, 1, 20.0, 2.0, '2024-01-01T00:00:03'), "
                    + "(3, 3, 40.0, 4.0, '2024-01-01T00:00:06')");
            // in the order of g: 20.0 sets the average, 10.0 comes 2 seconds earlier and takes the full weight, then 40.0
            // comes 5 seconds after it, at the weight 1 - exp(-5) of a time constant of one second; the volume-weighted
            // average weighs the numerator and the denominator alike
            final double a = 1.0 - StrictMath.exp(-5.0);
            final double e3 = a * 40.0 + (1.0 - a) * 10.0;
            final double w3 = (a * 40.0 * 4.0 + (1.0 - a) * 10.0) / (a * 4.0 + (1.0 - a) * 1.0);
            final String expected = "x\te\tw\n"
                    + "1\t10.0\t10.0\n"
                    + "2\t20.0\t20.0\n"
                    + "3\t" + formatDouble(e3) + "\t" + formatDouble(w3) + "\n";
            final String calls = "avg(d, 'second', 1) OVER (ORDER BY g) e, avg(d, 'second', 1, v) OVER (ORDER BY g) w";
            for (String sql : new String[]{
                    "SELECT x, " + calls + " FROM ema",
                    "SELECT x, " + calls + " FROM ema WHERE d > 0",
                    "SELECT x, e, w FROM (SELECT x, ts, " + calls + " FROM ema)",
                    "SELECT x, e, w FROM (SELECT x, " + calls + " FROM ema) ORDER BY x"
            }) {
                assertBatchWithStatistics(sql, expected, "e", "w");
            }
            // a computed column evaluates under the window with the columns it reads, also one named as the timestamp
            for (String name : new String[]{"y", "ts"}) {
                final String expectedComputed = name + "\te\n"
                        + "2\t10.0\n"
                        + "3\t20.0\n"
                        + "4\t" + formatDouble(e3) + "\n";
                final String computed = "SELECT x + 1 " + name + ", avg(d, 'second', 1) OVER (ORDER BY g) e FROM ema";
                assertBatchWithStatistics(computed, expectedComputed, "e");
            }
            // partitioned, and streamed in the timestamp's order, the distances follow each partition's rows
            final String expectedPart = "x\te\n"
                    + "1\t10.0\n"
                    + "2\t20.0\n"
                    + "3\t" + formatDouble(e3) + "\n";
            final String partSorted = "SELECT x, avg(d, 'second', 1) OVER (PARTITION BY x % 2 ORDER BY g) e FROM ema";
            final String partStreamed = "SELECT x, avg(d, 'second', 1) OVER (PARTITION BY x % 2 ORDER BY ts) e FROM ema";
            assertBatchWithStatistics(partSorted, expectedPart, "e");
            assertBatchWithStatistics(partStreamed, expectedPart, "e");
            Assert.assertEquals(0, windowKernelCachedWindows(partStreamed, QueryEngine.BATCH));
        });
    }

    @Test
    public void testWindowFollowupEmaWithoutDesignatedTimestampFailsAtItsKind() throws Exception {
        // a moving average that decays over time is defined over the distances of the designated timestamps of its rows,
        // as a RANGE frame of a time is: over rows without a designated timestamp the batch engine fails the call at
        // its kind, whether the table has none, the query names none or a sub-query drops it (legacy's function fails
        // reading the column at index -1, design Appendix A, W6)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE plain (x INT, g INT, d DOUBLE, ts TIMESTAMP)");
            execute("INSERT INTO plain VALUES (1, 2, 10.0, '2024-01-01T00:00:01'), (2, 1, 20.0, '2024-01-01T00:00:03')");
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT x, avg(d, 'second', 1) OVER (ORDER BY ts) e FROM plain", 17,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(d, 'minute', 2, d) OVER (PARTITION BY g ORDER BY x) e FROM plain", 17,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(x::DOUBLE, 'hour', 1) OVER (ORDER BY x) FROM long_sequence(3)", 25,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(d, 'day', 1) OVER (ORDER BY g) e FROM (SELECT x, g, d FROM ema)", 17,
                        "a moving average that decays over time requires a designated timestamp");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a fixed alpha reads no timestamp: in the order of g, 20.0 sets the average, then 10.0 halves the distance
            assertBatch("SELECT x, avg(d, 'alpha', 0.5) OVER (ORDER BY g) e FROM plain", """
                    x\te
                    1\t15.0
                    2\t20.0
                    """, null);
        });
    }

    @Test
    public void testWindowFollowupMultiPercentileMatchesLegacy() throws Exception {
        // percentile_cont(), percentile_disc() and their quantile_ aliases of a list of percentiles return a DOUBLE[] of a
        // value per percentile of each partition's finite values on kernels: over infinities, ties of -0.0 and 0.0,
        // NULLs, a partition without finite values, which is NULL, repeated percentiles and the bounds 0 and 1, in a CTE
        // and under a filter; a NULL list and a percentile out of range fail once a partition holds a value
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, y, s, v, d, f FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] k = wk.longs("k");
            final String[] y = wk.text("y");
            final boolean[] yNull = wk.nulls("y");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final double[] d = wk.doubles("d");
            final double[] f = wk.doubles("f");
            final double[] vD = wk.doubles("v");
            final double[] specialVals = new double[n];
            final double[] sparseVals = new double[n];
            for (int r = 0; r < n; r++) {
                final int rem = (int) (id[r] % 17);
                final double sp = switch (rem) {
                    case 0 -> Double.POSITIVE_INFINITY;
                    case 1 -> 1.7976931348623157e308;
                    case 2 -> -0.0;
                    case 3 -> 0.0;
                    default -> d[r];
                };
                specialVals[r] = sp;
                sparseVals[r] = k[r] == 3 ? Double.NaN : sp;
            }
            final String special = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN 1.7976931348623157e308 WHEN 2 THEN -0.0 WHEN 3 THEN 0.0 ELSE d END";
            for (String window : new String[]{"", "PARTITION BY k", "PARTITION BY y", "PARTITION BY s, k % 3"}) {
                final int[][] parts = switch (window) {
                    case "" -> RefWindow.partition(n, null);
                    case "PARTITION BY k" -> RefWindow.partition(n, r -> k[r]);
                    case "PARTITION BY y" -> RefWindow.partition(n, r -> yNull[r] ? null : y[r]);
                    case "PARTITION BY s, k % 3" ->
                            RefWindow.partition(n, r -> (sNull[r] ? "<NULL>" : "V:" + s[r]) + "|" + (k[r] % 3));
                    default -> throw new IllegalArgumentException(window);
                };
                final String over = " OVER (" + window + ") + 0.0 ";
                final String sql = "SELECT id, percentile_cont(d, ARRAY[0.0, 0.25, 0.5, 0.999, 1.0])" + over + "pc, percentile_disc(" + special
                        + ", ARRAY[1.0, 0.0, 0.07])" + over + "pd, quantile_cont(f, ARRAY[0.5])" + over + "qc, quantile_disc(d, ARRAY[0.3, 0.3])" + over
                        + "qd, percentile_cont(CASE WHEN k = 3 THEN NULL ELSE " + special + " END, ARRAY[0.5, 0.75])" + over + "sparse, "
                        + "percentile_disc(v, ARRAY[0.5])" + over + "pv FROM wk";
                final String expected = buildTable("id\tpc\tpd\tqc\tqd\tsparse\tpv", n,
                        wk.text("id"),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, d, new double[]{0.0, 0.25, 0.5, 0.999, 1.0}, true, true),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, specialVals, new double[]{1.0, 0.0, 0.07}, false, true),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, f, new double[]{0.5}, true, true),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, d, new double[]{0.3, 0.3}, false, true),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, sparseVals, new double[]{0.5, 0.75}, true, true),
                        RefWindow.percentileArray(n, parts, RefWindow.Frame.whole(), null, vD, new double[]{0.5}, false, true));
                assertBatchExact(sql, expected);
            }
            // CTE with pre-filter (id % 3 = 0) and outer filter (k > 2)
            final IntList mod3 = new IntList();
            for (int r = 0; r < n; r++) {
                if (id[r] % 3 == 0) {
                    mod3.add(r);
                }
            }
            final int m = mod3.size();
            final double[] subD = new double[m];
            final long[] subK = new long[m];
            final String[] subId = new String[m];
            for (int i = 0; i < m; i++) {
                final int r = mod3.getQuick(i);
                subD[i] = d[r];
                subK[i] = k[r];
                subId[i] = wk.text("id")[r];
            }
            final String[] subP = RefWindow.percentileArray(m, RefWindow.partition(m, r -> subK[r]), RefWindow.Frame.whole(), null, subD, new double[]{0.5, 0.1}, true);
            final StringBuilder cteExp = new StringBuilder("id\tp\n");
            for (int i = 0; i < m; i++) {
                if (subK[i] > 2) {
                    cteExp.append(subId[i]).append('\t').append(subP[i]).append('\n');
                }
            }
            assertBatchExact("WITH c AS (SELECT id, k, percentile_cont(d, ARRAY[0.5, 0.1]) OVER (PARTITION BY k) p FROM wk WHERE id % 3 = 0) "
                    + "SELECT id, p FROM c WHERE k > 2", cteExp.toString());
            final String[][] invalidPercentiles = {
                    {"SELECT id, percentile_cont(d, NULL::DOUBLE[]) OVER (PARTITION BY k) FROM wk", "percentile array must not be NULL", "id\tpercentile_cont\n"},
                    {"SELECT id, percentile_disc(d, ARRAY[0.5, 1.5]) OVER () FROM wk", "invalid percentile [expected=range(0.0, 1.0), actual=1.5]", "id\tpercentile_disc\n"},
                    {"SELECT id, quantile_cont(d, ARRAY[-0.1]) OVER (PARTITION BY y) FROM wk", "invalid percentile [expected=range(0.0, 1.0), actual=-0.1]", "id\tquantile_cont\n"}
            };
            for (String[] entry : invalidPercentiles) {
                TestUtils.assertContains(entry[0], batchFailureWithPosition(entry[0]), entry[1]);
                assertBatchExact(entry[0] + " WHERE id < 0", entry[2]);
            }
        });
    }

    @Test
    public void testWindowFollowupSubsampleFailsLikeLegacy() throws Exception {
        // a keep flag over a window ordered descending fails as it compiles, over timestamps that do not ascend in the
        // window's order as it runs, over a target or a stride that a bind variable sets out of range or a seed it leaves
        // unset at the argument, and a SUBSAMPLE over more rows than the configured maximum fails; the window runs again
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS, 5L);
            execute("CREATE TABLE sf AS (SELECT x id, rnd_double() d, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertBatchFails("SELECT id, m4(ts, d, 4) OVER (ORDER BY id DESC) FROM sf", "m4() requires ascending ORDER BY");
            assertBatchFails("SELECT id, sdt(ts, d, 0.1) OVER (ORDER BY id, d DESC) FROM sf", "sdt() requires ascending ORDER BY");
            assertBatchFails("SELECT id, lttb(ts, d, 3) OVER (ORDER BY d) FROM sf", "lttb() requires the timestamp argument in ascending ORDER BY order");
            assertBatchFails("SELECT sdt(CASE WHEN id=4 THEN 'bad_keep_timestamp' ELSE ts::STRING END, d, 0.5)"
                    + " OVER (ORDER BY ts) FROM sf WHERE id<6 LIMIT 2", "bad_keep_timestamp");
            assertBatchFails("SELECT ts, d FROM sf SUBSAMPLE uniform(2)", "SUBSAMPLE input exceeds maximum of 5 rows (raise cairo.sql.subsample.max.rows)");
            assertBatchFails("SELECT ts, d FROM sf SUBSAMPLE minmax(d, 2)", "SUBSAMPLE input exceeds maximum of 5 rows (raise cairo.sql.subsample.max.rows)");
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            assertBatchFails("SELECT id, uniform($1) OVER (ORDER BY ts) FROM sf", "target points must be at least 2");
            bindVariableService.setLong(0, 0);
            assertBatchFails("SELECT id, cadence($1, 7) OVER (ORDER BY ts) FROM sf", "stride must be at least 1");
            bindVariableService.setLong(0, 3);
            bindVariableService.setLong(1, Numbers.LONG_NULL);
            assertBatchFails("SELECT id, cadence($1, $2) OVER (ORDER BY ts) FROM sf", "seed must be set");
            final String[] sfIds = {"1", "2", "3", "4", "5"};
            final String[] sfCadence = RefWindow.subsampleCadence(5, RefWindow.partition(5, null), 3, 7L);
            assertBatchExact("SELECT id, cadence($1, 7) OVER (ORDER BY ts) c FROM sf WHERE id < 6",
                    buildTable("id\tc", 5, sfIds, sfCadence));
        });
    }

    @Test
    public void testWindowFollowupSubsampleMatchesLegacy() throws Exception {
        // the keep flags of SUBSAMPLE run on kernels and return exact subsample results: m4, minmax, lttb with and without
        // a gap, uniform, cadence with and without a seed and sdt, as SUBSAMPLE clauses and as window calls, over NULL
        // values, infinities and integral values, a series of no more points than the target, sdt partitioned and with
        // IGNORE NULLS, timestamp arguments of other types, and targets, strides and seeds that bind variables change
        // between executions of one factory
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ss AS (SELECT x id, (x % 3)::INT k, CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 END d, "
                    + "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long(-1_000, 1_000, 0) END l, CASE WHEN x % 17 = 0 THEN x * 1e308 * 10 ELSE rnd_double() END f, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final RefTable ss = loadTable("SELECT id, k, d, l, f, ts FROM ss");
            final int n = ss.rowCount;
            final long[] ts = ss.longs("ts");
            final long[] k = ss.longs("k");
            final double[] d = ss.doubles("d");
            final double[] lD = ss.doubles("l");
            final double[] f = ss.doubles("f");
            final int[][] all = RefWindow.partition(n, null);
            final int[][] byK = RefWindow.partition(n, r -> k[r]);

            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE m4(d, 100)",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleM4OrMinMax(n, all, ts, d, 100, true)));
            assertBatchExact("SELECT ts, l FROM ss SUBSAMPLE minmax(l, 50)",
                    filterByFlags("ts\tl", ss.text("ts"), ss.text("l"), RefWindow.subsampleM4OrMinMax(n, all, ts, lD, 50, false)));
            assertBatchExact("SELECT ts, f FROM ss SUBSAMPLE lttb(f, 200)",
                    filterByFlags("ts\tf", ss.text("ts"), ss.text("f"), RefWindow.subsampleLttb(n, all, ts, f, 200, 0)));
            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE lttb(d, 30, '30m')",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleLttb(n, all, ts, d, 30, 30L * 60 * 1_000_000L)));
            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE uniform(333)",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleUniform(n, all, 333)));
            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE cadence(7)",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleCadence(n, all, 7, null)));
            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE cadence(7, 42)",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleCadence(n, all, 7, 42L)));
            assertBatchExact("SELECT ts, d FROM ss SUBSAMPLE sdt(d, 5.0)",
                    filterByFlags("ts\td", ss.text("ts"), ss.text("d"), RefWindow.subsampleSdt(n, all, ts, d, 5.0, false)));
            assertBatchExact("SELECT ts, l FROM ss SUBSAMPLE sdt(l, 0)",
                    filterByFlags("ts\tl", ss.text("ts"), ss.text("l"), RefWindow.subsampleSdt(n, all, ts, lD, 0.0, false)));
            // WHERE k = 1 SUBSAMPLE m4(d, 10_000)
            final IntList k1Idx = new IntList();
            for (int r = 0; r < n; r++) {
                if (k[r] == 1) {
                    k1Idx.add(r);
                }
            }
            final int nk1 = k1Idx.size();
            final long[] k1Ts = new long[nk1];
            final double[] k1D = new double[nk1];
            final String[] k1TsT = new String[nk1];
            final String[] k1DT = new String[nk1];
            for (int i = 0; i < nk1; i++) {
                final int r = k1Idx.getQuick(i);
                k1Ts[i] = ts[r];
                k1D[i] = d[r];
                k1TsT[i] = ss.text("ts")[r];
                k1DT[i] = ss.text("d")[r];
            }
            assertBatchExact("SELECT ts, d FROM ss WHERE k = 1 SUBSAMPLE m4(d, 10_000)",
                    filterByFlags("ts\td", k1TsT, k1DT, RefWindow.subsampleM4OrMinMax(nk1, RefWindow.partition(nk1, null), k1Ts, k1D, 10_000, true)));
            assertBatchExact("SELECT ts, d FROM ss WHERE id < 0 SUBSAMPLE lttb(d, 3)", "ts\td\n");
            assertBatchExact("SELECT id, sdt(ts, d, 2.0) OVER (PARTITION BY k ORDER BY ts) a, sdt(ts, d, 2.0) IGNORE NULLS OVER (ORDER BY ts) b, "
                            + "m4(ts, f, 20) OVER (ORDER BY ts) c, uniform(3) OVER (ORDER BY ts) u FROM ss",
                    buildTable("id\ta\tb\tc\tu", n,
                            ss.text("id"),
                            RefWindow.subsampleSdt(n, byK, ts, d, 2.0, false),
                            RefWindow.subsampleSdt(n, all, ts, d, 2.0, true),
                            RefWindow.subsampleM4OrMinMax(n, all, ts, f, 20, true),
                            RefWindow.subsampleUniform(n, all, 3)));
            // sub-range WHERE id < 2_000 (first 1_999 rows); text timestamp args yield nanoseconds
            final int n2 = 1_999;
            final int[][] all2 = RefWindow.partition(n2, null);
            final long[] ts2 = Arrays.copyOf(ts, n2);
            final long[] ts2Nanos = new long[n2];
            for (int r = 0; r < n2; r++) {
                ts2Nanos[r] = ts2[r] * 1_000L;
            }
            final double[] d2 = Arrays.copyOf(d, n2);
            final double[] lD2 = Arrays.copyOf(lD, n2);
            final double[] f2 = Arrays.copyOf(f, n2);
            final String[] id2 = Arrays.copyOf(ss.text("id"), n2);
            assertBatchExact("SELECT id, lttb(CASE WHEN id>0 THEN ts::STRING END, d, 10) OVER (ORDER BY ts) a,"
                            + " m4(CASE WHEN id>0 THEN ts::VARCHAR END, f, 7) OVER (ORDER BY ts) b,"
                            + " minmax((CASE WHEN id>0 THEN ts::STRING END)::SYMBOL, l, 9) OVER (ORDER BY ts) c,"
                            + " sdt(CASE WHEN id>0 THEN ts::VARCHAR END, d, 0.5) OVER (ORDER BY ts) e FROM ss WHERE id<2_000",
                    buildTable("id\ta\tb\tc\te", n2,
                            id2,
                            RefWindow.subsampleLttb(n2, all2, ts2Nanos, d2, 10, 0),
                            RefWindow.subsampleM4OrMinMax(n2, all2, ts2Nanos, f2, 7, true),
                            RefWindow.subsampleM4OrMinMax(n2, all2, ts2Nanos, lD2, 9, false),
                            RefWindow.subsampleSdt(n2, all2, ts2Nanos, d2, 0.5, false)));
            // a timestamp argument of another type, which the keep flag reads as a TIMESTAMP (micros)
            assertBatchExact("SELECT id, lttb(ts::LONG, d, 10, '30m') OVER (ORDER BY ts) a, m4(ts::LONG::INT, d, 7) OVER (ORDER BY ts) b, "
                            + "minmax(ts::DATE, l, 9) OVER (ORDER BY ts) c, sdt(ts::LONG, d, 1.5) OVER (ORDER BY ts) e FROM ss WHERE id < 2_000",
                    buildTable("id\ta\tb\tc\te", n2,
                            id2,
                            RefWindow.subsampleLttb(n2, all2, ts2, d2, 10, 30L * 60 * 1_000_000L),
                            RefWindow.subsampleM4OrMinMax(n2, all2, ts2, d2, 7, true),
                            RefWindow.subsampleM4OrMinMax(n2, all2, ts2, lD2, 9, false),
                            RefWindow.subsampleSdt(n2, all2, ts2, d2, 1.5, false)));
            // one factory, executed with bind values that change between executions
            final String sql = "SELECT id, uniform($1) OVER (ORDER BY ts) u, cadence($2, $3) OVER (ORDER BY ts) c, lttb(ts, d, $1) OVER (ORDER BY ts) t FROM ss";
            final long[][] values = {{10, 7, 42}, {2, 1, 0}, {4_999, 6, -1}, {100, 7_000, 3}};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql)) {
                for (long[] value : values) {
                    bindVariableService.setLong(0, value[0]);
                    bindVariableService.setLong(1, value[1]);
                    bindVariableService.setLong(2, value[2]);
                    final String expectedBind = buildTable("id\tu\tc\tt", n,
                            ss.text("id"),
                            RefWindow.subsampleUniform(n, all, (int) value[0]),
                            RefWindow.subsampleCadence(n, all, value[1], value[2]),
                            RefWindow.subsampleLttb(n, all, ts, d, (int) value[0], 0));
                    TestUtils.assertEquals(expectedBind, print(batch));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // cadence(stride, NULL) draws its offset from the execution's random sequence, once per execution, which reading the
            // rows from the top again keeps
            final String random = "SELECT id, cadence(9, NULL) OVER (ORDER BY ts) c FROM ss";
            final long randomOffset = new Rnd(1, 2).nextInt(9);
            final String expectedRandom = buildTable("id\tc", n,
                    ss.text("id"),
                    RefWindow.subsampleCadenceWithOffset(n, all, 9, randomOffset));
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(random)) {
                sqlExecutionContext.setRandom(new Rnd(1, 2));
                try (RecordCursor cursor = batch.getCursor(sqlExecutionContext)) {
                    // the rows read again from the top keep the offset of the execution
                    for (int pass = 0; pass < 2; pass++) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                        TestUtils.assertEquals(expectedRandom, actual);
                        cursor.toTop();
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testWindowFrameCellErrorsFailLikeLegacy() throws Exception {
        // an argument that fails at a row fails the window, streamed after the rows before it, and
        // the window runs again after the failure; an invalid percentile fails a partition of values only
        assertMemoryLeak(() -> {
            createWindowKernelTable(20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String[] failures = {
                    "SELECT sum(" + failsAt1000 + ") OVER (ORDER BY ts ROWS 3 PRECEDING) FROM wk",
                    "SELECT max(" + failsAt1000 + ") OVER (PARTITION BY k ORDER BY ts RANGE 5 SECOND PRECEDING) FROM wk",
                    "SELECT stddev(d) OVER (PARTITION BY k ORDER BY g ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING), corr(d, " + failsAt1000 + ") OVER (PARTITION BY k) FROM wk",
                    "SELECT avg(" + failsAt1000 + ", 'alpha', 0.5) OVER (ORDER BY ts) FROM wk",
                    "SELECT percentile_disc(" + failsAt1000 + ", 0.5) OVER (PARTITION BY k) FROM wk"
            };
            for (String sql : failures) {
                TestUtils.assertContains(sql, batchFailureWithPosition(sql), "inconvertible value: x [CHAR -> INT]");
            }
            // a streamed window delivers the rows before the failing one
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, sum(" + failsAt1000 + ") OVER (ORDER BY ts ROWS 3 PRECEDING) s FROM wk");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rows = 0;
                try {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++rows, cursor.getRecord().getLong(0));
                    }
                    Assert.fail();
                } catch (CairoException | ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                }
                Assert.assertEquals(999, rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // a percentile out of range fails at its position once a partition holds a value, and not over no values
            for (String sql : new String[]{"SELECT percentile_cont(d, 1.5) OVER (PARTITION BY k) FROM wk", "SELECT percentile_disc(v, -0.5) OVER () FROM wk"}) {
                TestUtils.assertContains(sql, batchFailureWithPosition(sql), "invalid percentile [expected=range(0.0, 1.0)");
            }
            assertBatchExact("SELECT id, percentile_cont(d, 1.5) OVER (PARTITION BY k) p FROM wk WHERE id < 0", "id\tp\n");
            final RefTable wk = loadTable("SELECT id, k, v, d, ts FROM wk");
            final int n = wk.rowCount;
            final long[] k = wk.longs("k");
            final String expected = buildTable("id\ts\tm", n,
                    wk.text("id"),
                    RefWindow.sumDouble(n, RefWindow.partition(n, null), RefWindow.Frame.rows(-3, 0), null, wk.doubles("d")),
                    RefWindow.minMaxLong(n, RefWindow.partition(n, r -> k[r]), RefWindow.Frame.whole(), null, wk.longs("v"), true));
            assertBatchExact("SELECT id, sum(d) OVER (ORDER BY ts ROWS 3 PRECEDING) s, max(v) OVER (PARTITION BY k) m FROM wk", expected);
        });
    }

    @Test
    public void testWindowFrameContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, g, s, y, v, d, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final String[] y = wk.text("y");
            final boolean[] yNull = wk.nulls("y");
            final long[] v = wk.longs("v");
            final double[] vD = wk.doubles("v");
            final double[] d = wk.doubles("d");
            final long[] ts = wk.longs("ts");
            final int[][] all = RefWindow.partition(n, null);
            final int[][] byK = RefWindow.partition(n, r -> k[r]);

            bindVariableService.clear();
            bindVariableService.setLong(0, 3);

            // 1. subquery with outer filter on window output
            {
                final String[] sumD = RefWindow.sumDouble(n, all, RefWindow.Frame.rows(-5, 0), null, d);
                final String[] maxV = RefWindow.minMaxLong(n, byK, RefWindow.Frame.running(), null, v, true);
                final StringBuilder sb = new StringBuilder("id\ts\tm\n");
                for (int r = 0; r < n; r++) {
                    if (!"null".equals(maxV[r]) && Long.parseLong(maxV[r]) > 0) {
                        sb.append(wk.text("id")[r]).append('\t').append(sumD[r]).append('\t').append(maxV[r]).append('\n');
                    }
                }
                assertBatchExact("SELECT * FROM (SELECT id, sum(d) OVER (ORDER BY ts ROWS 5 PRECEDING) s, max(v) OVER (PARTITION BY k ORDER BY ts) m FROM wk) WHERE m > 0", sb.toString());
            }
            // 2. CTE with outer filter on window output
            {
                final int[][] byKGDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[b], g[a]));
                final String[] avgD = RefWindow.avgDouble(n, byKGDesc, RefWindow.Frame.rows(-2, 2), null, d);
                final StringBuilder sb = new StringBuilder("id\tk\ta\n");
                for (int r = 0; r < n; r++) {
                    if (!"null".equals(avgD[r]) && Double.parseDouble(avgD[r]) > 0.0) {
                        sb.append(wk.text("id")[r]).append('\t').append(wk.text("k")[r]).append('\t').append(avgD[r]).append('\n');
                    }
                }
                assertBatchExact("WITH w AS (SELECT id, k, avg(d) OVER (PARTITION BY k ORDER BY g DESC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) a FROM wk) SELECT * FROM w WHERE a > 0", sb.toString());
            }
            // 3. ORDER BY c DESC, id LIMIT 10
            {
                final String[] cnt = RefWindow.countStar(n, all, RefWindow.Frame.timeRange(-3_000_000L, 0, false), ts);
                final long[] cntL = new long[n];
                for (int r = 0; r < n; r++) {
                    cntL[r] = Long.parseLong(cnt[r]);
                }
                final int[] order = RefWindow.sortedOrder(n, (a, b) -> {
                    final int c = Long.compare(cntL[b], cntL[a]);
                    return c != 0 ? c : Long.compare(id[a], id[b]);
                });
                final int[] top10 = Arrays.copyOf(order, 10);
                assertBatchExact("SELECT id, count(*) OVER (ORDER BY ts RANGE 3 SECOND PRECEDING) c FROM wk ORDER BY c DESC, id LIMIT 10",
                        buildTableOrdered("id\tc", top10, wk.text("id"), cnt));
            }
            // 4. negative LIMIT -7
            {
                final int[][] byGId = RefWindow.partitionAndSort(n, null, (a, b) -> {
                    final int c = Long.compare(g[a], g[b]);
                    return c != 0 ? c : Long.compare(id[a], id[b]);
                });
                final String[] sd = RefWindow.statDouble(n, byGId, RefWindow.Frame.rows(-7, 0), null, d, "stddev_samp");
                final int[] tail7 = new int[7];
                for (int i = 0; i < 7; i++) {
                    tail7[i] = n - 7 + i;
                }
                assertBatchWithStatistics("SELECT id, stddev(d) OVER (ORDER BY g, id ROWS 7 PRECEDING) sd FROM wk LIMIT -7",
                        buildTableOrdered("id\tsd", tail7, wk.text("id"), sd), "sd");
            }
            // 5. WHERE s = 'a' AND id > $1 ($1 = 3)
            {
                final IntList filt = new IntList();
                for (int r = 0; r < n; r++) {
                    if (!sNull[r] && "a".equals(s[r]) && id[r] > 3) {
                        filt.add(r);
                    }
                }
                final int m = filt.size();
                final long[] subV = new long[m];
                final String[] subId = new String[m];
                for (int i = 0; i < m; i++) {
                    final int r = filt.getQuick(i);
                    subV[i] = v[r];
                    subId[i] = wk.text("id")[r];
                }
                final String[] mi = RefWindow.minMaxLong(m, RefWindow.partition(m, null), RefWindow.Frame.rows(-2, 0), null, subV, false);
                assertBatchExact("SELECT id, min(v) OVER (PARTITION BY s ORDER BY ts ROWS 2 PRECEDING) mi FROM wk WHERE s = 'a' AND id > $1",
                        buildTable("id\tmi", m, subId, mi));
            }
            // 6. UNION ALL of two windowed branches
            {
                final int n1 = 99;
                final double[] d1 = Arrays.copyOf(d, n1);
                final String[] s1 = Arrays.copyOf(s, n1);
                final boolean[] s1Null = Arrays.copyOf(sNull, n1);
                final int[][] p1 = RefWindow.partitionAndSort(n1, r -> s1Null[r] ? null : s1[r], (a, b) -> RefWindow.cmpDouble(d1[a], d1[b], true));
                final String[] ks1 = RefWindow.ksumDouble(n1, p1, RefWindow.Frame.running(), null, d1);
                final int n2 = 10;
                final double[] d2 = new double[n2];
                final long[] v2 = new long[n2];
                final String[] id2 = new String[n2];
                for (int i = 0; i < n2; i++) {
                    final int r = 4_990 + i;
                    d2[i] = d[r];
                    v2[i] = v[r];
                    id2[i] = wk.text("id")[r];
                }
                final int[][] p2 = RefWindow.partitionAndSort(n2, null, (a, b) -> RefWindow.cmpLong(v2[a], v2[b], true));
                final String[] vp2 = RefWindow.statDouble(n2, p2, RefWindow.Frame.running(), null, d2, "var_pop");
                final StringBuilder sb = new StringBuilder("id\tks\n");
                for (int i = 0; i < n1; i++) {
                    sb.append(wk.text("id")[i]).append('\t').append(ks1[i]).append('\n');
                }
                for (int i = 0; i < n2; i++) {
                    sb.append(id2[i]).append('\t').append(vp2[i]).append('\n');
                }
                assertBatchWithStatistics("SELECT id, ksum(d) OVER (PARTITION BY s ORDER BY d) ks FROM wk WHERE id < 100 UNION ALL SELECT id, var_pop(d) OVER (ORDER BY v) FROM wk WHERE id > 4_990",
                        sb.toString(), "ks");
            }
            // 7. JOIN with windowed subquery
            {
                final String[] sumV = RefWindow.sumDouble(n, byK, RefWindow.Frame.running(), null, vD);
                final StringBuilder sb = new StringBuilder("id\ts\tv\n");
                for (int r = 0; r < n; r++) {
                    if (!"null".equals(sumV[r]) && Double.parseDouble(sumV[r]) > 0.0) {
                        sb.append(wk.text("id")[r]).append('\t').append(sumV[r]).append('\t').append(wk.text("v")[r]).append('\n');
                    }
                }
                assertBatchExact("SELECT a.id, a.s, b.v FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM wk) a JOIN wk b ON a.id = b.id WHERE a.s > 0", sb.toString());
            }
            // 8. GROUP BY over windowed covar_samp
            {
                final String[] cov = RefWindow.bivariateDouble(n, byK, RefWindow.Frame.running(), null, d, vD, "covar_samp");
                final double[] maxC = new double[7];
                final boolean[] hasC = new boolean[7];
                final long[] cntC = new long[7];
                for (int r = 0; r < n; r++) {
                    final int ki = (int) k[r];
                    cntC[ki]++;
                    if (!"null".equals(cov[r])) {
                        final double cv = Double.parseDouble(cov[r]);
                        if (!hasC[ki] || Double.compare(cv, maxC[ki]) > 0) {
                            maxC[ki] = cv;
                            hasC[ki] = true;
                        }
                    }
                }
                final StringBuilder sb = new StringBuilder("k\tm\tn\n");
                for (int ki = 0; ki < 7; ki++) {
                    sb.append(ki).append('\t').append(hasC[ki] ? formatDouble(maxC[ki]) : "null").append('\t').append(cntC[ki]).append('\n');
                }
                assertBatchWithStatistics("SELECT k, max(c) m, count() n FROM (SELECT k, covar_samp(d, v) OVER (PARTITION BY k ORDER BY ts) c FROM wk) ORDER BY k",
                        sb.toString(), "m");
            }
            // 9. EMA + percentile_disc with WHERE id % 3 = 0
            {
                final IntList mod3 = new IntList();
                for (int r = 0; r < n; r++) {
                    if (id[r] % 3 == 0) {
                        mod3.add(r);
                    }
                }
                final int m = mod3.size();
                final long[] subK = new long[m];
                final String[] subY = new String[m];
                final boolean[] subYNull = new boolean[m];
                final double[] subD = new double[m];
                final String[] subId = new String[m];
                for (int i = 0; i < m; i++) {
                    final int r = mod3.getQuick(i);
                    subK[i] = k[r];
                    subY[i] = y[r];
                    subYNull[i] = yNull[r];
                    subD[i] = d[r];
                    subId[i] = wk.text("id")[r];
                }
                final String[] e = RefWindow.ema(m, RefWindow.partition(m, r -> subK[r]), subD, null, null, "period", 7.0);
                final String[] p = RefWindow.percentile(m, RefWindow.partition(m, r -> subYNull[r] ? null : subY[r]), RefWindow.Frame.whole(), null, subD, 0.9, false);
                assertBatchWithStatistics("SELECT id, avg(d, 'period', 7) OVER (PARTITION BY k ORDER BY ts) e, percentile_disc(d, 0.9) OVER (PARTITION BY y) p FROM wk WHERE id % 3 = 0",
                        buildTable("id\te\tp", m, subId, e, p), "e");
            }
            // 10. empty filter
            assertBatchExact("SELECT id, sum(d) OVER () s, count() OVER () c, max(d) OVER () m, avg(d, 'alpha', 0.5) OVER (ORDER BY ts) e FROM wk WHERE id < 0",
                    "id\ts\tc\tm\te\n");
            // the empty table and a single row
            execute("CREATE TABLE wf_one AS (SELECT * FROM wk WHERE id = 1) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE wf_none AS (SELECT * FROM wk WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            final String oneNoneTpl = "SELECT id, sum(d) OVER (ORDER BY ts ROWS 3 PRECEDING) a, avg(v) OVER (ORDER BY g) b, count(*) OVER () c, "
                    + "max(d) OVER (ORDER BY ts RANGE 2 SECOND PRECEDING) d1, stddev_pop(d) OVER (ORDER BY ts) e, min(v) OVER (ORDER BY g ROWS BETWEEN 1 PRECEDING AND 3 FOLLOWING) f, "
                    + "corr(d, v) OVER () h, percentile_cont(d, 0.5) OVER () i, avg(d, 'alpha', 0.5) OVER (ORDER BY ts) j FROM ";
            final RefTable one = loadTable("SELECT id, g, v, d, ts FROM wf_one");
            final int[][] onePart = RefWindow.partition(1, null);
            final String oneExp = buildTable("id\ta\tb\tc\td1\te\tf\th\ti\tj", 1,
                    one.text("id"),
                    RefWindow.sumDouble(1, onePart, RefWindow.Frame.rows(-3, 0), null, one.doubles("d")),
                    RefWindow.avgDouble(1, onePart, RefWindow.Frame.running(), null, one.doubles("v")),
                    RefWindow.countStar(1, onePart, RefWindow.Frame.whole(), null),
                    RefWindow.minMaxDouble(1, onePart, RefWindow.Frame.timeRange(-2_000_000L, 0, false), one.longs("ts"), one.doubles("d"), true),
                    RefWindow.statDouble(1, onePart, RefWindow.Frame.running(), null, one.doubles("d"), "stddev_pop"),
                    RefWindow.minMaxLong(1, onePart, RefWindow.Frame.rows(-1, 3), null, one.longs("v"), false),
                    RefWindow.bivariateDouble(1, onePart, RefWindow.Frame.whole(), null, one.doubles("d"), one.doubles("v"), "corr"),
                    RefWindow.percentile(1, onePart, RefWindow.Frame.whole(), null, one.doubles("d"), 0.5, true),
                    RefWindow.ema(1, onePart, one.doubles("d"), null, null, "alpha", 0.5));
            assertBatchExact(oneNoneTpl + "wf_one", oneExp);
            assertBatchExact(oneNoneTpl + "wf_none", "id\ta\tb\tc\td1\te\tf\th\ti\tj\n");
        });
    }

    @Test
    public void testWindowFrameEmaDecaysOverDesignatedTimestamps() throws Exception {
        // a moving average that decays over time reads the designated timestamps in the window's order, also of a
        // window over sorted rows; over rows without a designated timestamp the batch engine rejects the call at its
        // kind, see testWindowFollowupEmaWithoutDesignatedTimestampFailsAtItsKind
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ema VALUES (1, 2, 10.0, '2024-01-01T00:00:01'), (2, 1, 20.0, '2024-01-01T00:00:03'), (3, 3, 40.0, '2024-01-01T00:00:06')");
            // in the order of g: 20.0 sets the average, 10.0 comes 2 seconds earlier and takes the full weight, then
            // 40.0 comes 5 seconds after it, at the weight 1 - exp(-5) of a time constant of one second
            final double a = 1.0 - StrictMath.exp(-5.0);
            final double e3 = a * 40.0 + (1.0 - a) * 10.0;
            final String expected = "x\tts\te\n"
                    + "1\t2024-01-01T00:00:01.000000Z\t10.0\n"
                    + "2\t2024-01-01T00:00:03.000000Z\t20.0\n"
                    + "3\t2024-01-01T00:00:06.000000Z\t" + formatDouble(e3) + "\n";
            final String sql = "SELECT x, ts, avg(d, 'second', 1) OVER (ORDER BY g) e FROM ema";
            assertBatch(sql, expected, "ts");
            Assert.assertEquals(1, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT x, avg(x::DOUBLE, 'second', 1) OVER (ORDER BY x) FROM long_sequence(3)", 25,
                        "a moving average that decays over time requires a designated timestamp");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowFrameFamiliesRunOnKernelsAndMatchLegacy() throws Exception {
        // every frame aggregate over every frame shape and argument type it reads runs on batch window kernels
        // and matches the independent reference model; the shapes where legacy returned wrong rows have their own test
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, g, s, y, v, i, d, f, m, n, nn, e8, e64, e128, e256, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] v = wk.longs("v");
            final double[] d = wk.doubles("d");
            final double[] specialVals = new double[n];
            final double[] exactVals = new double[n];
            final boolean[] specialNull = new boolean[n];
            final long[] extremeVals = new long[n];
            final double[] sparseD = new double[n];
            for (int r = 0; r < n; r++) {
                final int rem17 = (int) (id[r] % 17);
                specialVals[r] = switch (rem17) {
                    case 0 -> Double.POSITIVE_INFINITY;
                    case 1 -> Double.NEGATIVE_INFINITY;
                    case 2 -> 1.7976931348623157e308;
                    case 3 -> 4.9e-324;
                    case 4 -> -0.0;
                    case 5 -> 1e17;
                    default -> d[r];
                };
                exactVals[r] = switch (rem17) {
                    case 0 -> Double.POSITIVE_INFINITY;
                    case 1 -> Double.NEGATIVE_INFINITY;
                    case 4 -> -0.0;
                    default -> d[r];
                };
                specialNull[r] = !Numbers.isFinite(specialVals[r]);
                extremeVals[r] = switch ((int) (id[r] % 13)) {
                    case 0 -> 9_223_372_036_854_775_807L;
                    case 1 -> -9_223_372_036_854_775_807L;
                    case 2 -> 9_223_372_036_854_775_806L;
                    case 3 -> -9_223_372_036_854_775_806L;
                    default -> v[r];
                };
                sparseD[r] = id[r] % 4 == 0 ? d[r] : Double.NaN;
            }
            final String[] windows = {
                    "", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY s ORDER BY g",
                    "PARTITION BY s, k % 3 ORDER BY d DESC", "ORDER BY ts DESC", "PARTITION BY y ORDER BY ts DESC"
            };
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
                    "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 10_000 PRECEDING AND 5_000 FOLLOWING",
                    "ROWS BETWEEN 2_147_483_000 PRECEDING AND 1_000 FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND PRECEDING"
            };
            for (String window : windows) {
                final boolean isPartitioned = window.startsWith("PARTITION");
                final boolean isOrdered = window.contains("ORDER BY");
                final int[][] parts = partitionAndSortWk(wk, window);
                for (String frame : rows) {
                    assertBatchWindowFrameCalls(wk, parts, specialVals, exactVals, specialNull, extremeVals, sparseD, window, frame);
                }
                if (window.endsWith("ORDER BY ts") || window.endsWith("ORDER BY ts DESC")) {
                    for (String frame : ranges) {
                        assertBatchWindowFrameCalls(wk, parts, specialVals, exactVals, specialNull, extremeVals, sparseD, window, frame);
                    }
                    if (isPartitioned) {
                        assertBatchWindowFrameCalls(wk, parts, specialVals, exactVals, specialNull, extremeVals, sparseD, window,
                                "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                    }
                }
                if (!isOrdered) {
                    assertBatchWindowFrameCalls(wk, parts, specialVals, exactVals, specialNull, extremeVals, sparseD, window,
                            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
                    assertBatchWindowFrameCalls(wk, parts, specialVals, exactVals, specialNull, extremeVals, sparseD, window,
                            "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge, and rings wrap
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                final int[][] partKTs = partitionAndSortWk(wk, "PARTITION BY k ORDER BY ts");
                final int[][] partTs = partitionAndSortWk(wk, "ORDER BY ts");
                for (String frame : new String[]{"ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING",
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                        "ROWS BETWEEN 9 PRECEDING AND CURRENT ROW"}) {
                    assertBatchWindowFrameCalls(wk, partKTs, specialVals, exactVals, specialNull, extremeVals, sparseD, "PARTITION BY k ORDER BY ts", frame);
                    assertBatchWindowFrameCalls(wk, partTs, specialVals, exactVals, specialNull, extremeVals, sparseD, "ORDER BY ts", frame);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowFrameParallelPartitionsMatchLegacy() throws Exception {
        // the drivers evaluate partitions of a materialized window's rows, each with kernels of its own, into the
        // window's result columns
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wk AS (SELECT x id, (x % 97)::INT k, (x % 5)::INT g, rnd_long() v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() END d, timestamp_sequence(0, 1_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final RefTable wk = loadTable(compiler, context, "SELECT id, k, g, v, d, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final long[] v = wk.longs("v");
            final double[] vD = wk.doubles("v");
            final double[] d = wk.doubles("d");

            final IntList mod3Idx = new IntList();
            for (int r = 0; r < n; r++) {
                if (id[r] % 3 > 0) {
                    mod3Idx.add(r);
                }
            }
            final int m = mod3Idx.size();
            final long[] mId = new long[m];
            final String[] mIdT = new String[m];
            final long[] mK = new long[m];
            final long[] mG = new long[m];
            final long[] mV = new long[m];
            final double[] mVD = new double[m];
            final double[] mD = new double[m];
            for (int i = 0; i < m; i++) {
                final int r = mod3Idx.getQuick(i);
                mId[i] = id[r];
                mIdT[i] = wk.text("id")[r];
                mK[i] = k[r];
                mG[i] = g[r];
                mV[i] = v[r];
                mVD[i] = vD[r];
                mD[i] = d[r];
            }

            final int[][] mByKGIdDesc = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> {
                final int c = Long.compare(mG[a], mG[b]);
                return c != 0 ? c : Long.compare(mId[b], mId[a]);
            });
            // 1. statistics over running frame
            {
                final String sql = "SELECT id,var_pop(d) OVER w a,stddev_samp(d) OVER w b,var_samp(d) OVER w c,stddev_pop(d) OVER w sd, "
                        + "corr(d,d) OVER w r,covar_pop(d,d) OVER w cp,covar_samp(d,d) OVER w cs FROM wk WHERE id % 3 > 0 "
                        + "WINDOW w AS (PARTITION BY k ORDER BY g,id DESC ROWS UNBOUNDED PRECEDING)";
                final String exp = buildTable("id\ta\tb\tc\tsd\tr\tcp\tcs", m,
                        mIdT,
                        RefWindow.statDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, "var_pop"),
                        RefWindow.statDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, "stddev_samp"),
                        RefWindow.statDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, "var_samp"),
                        RefWindow.statDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, "stddev_pop"),
                        RefWindow.bivariateDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, mD, "corr"),
                        RefWindow.bivariateDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, mD, "covar_pop"),
                        RefWindow.bivariateDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD, mD, "covar_samp"));
                assertRowsWithStatistics(sql, exp, printBatch(compiler, context, sql), "a", "b", "c", "sd", "r", "cp", "cs");
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // 2. avg/sum over running frame
            {
                final String sql = "SELECT id, avg(d) OVER w a, sum(d) OVER w s FROM wk WHERE id % 3 > 0 "
                        + "WINDOW w AS (PARTITION BY k ORDER BY g, id DESC ROWS UNBOUNDED PRECEDING)";
                final String exp = buildTable("id\ta\ts", m,
                        mIdT,
                        RefWindow.avgDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD),
                        RefWindow.sumDouble(m, mByKGIdDesc, RefWindow.Frame.running(), null, mD));
                assertRowsWithStatistics(sql, exp, printBatch(compiler, context, sql), "a", "s");
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // 3. avg/sum over sliding 7..2 preceding frame
            {
                final String sql = "SELECT id, avg(d) OVER w a, sum(d) OVER w s FROM wk WHERE id % 3 > 0 "
                        + "WINDOW w AS (PARTITION BY k ORDER BY g, id DESC ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING)";
                final String exp = buildTable("id\ta\ts", m,
                        mIdT,
                        RefWindow.avgDouble(m, mByKGIdDesc, RefWindow.Frame.rows(-7, -2), null, mD),
                        RefWindow.sumDouble(m, mByKGIdDesc, RefWindow.Frame.rows(-7, -2), null, mD));
                assertRowsWithStatistics(sql, exp, printBatch(compiler, context, sql), "a", "s");
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // 4. multiple parallel windows over full table
            {
                final String sql = "SELECT id, sum(d) OVER (PARTITION BY k ORDER BY g ROWS 5 PRECEDING) s, max(v) OVER (PARTITION BY k ORDER BY g DESC ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) m, "
                        + "stddev(d) OVER (PARTITION BY k) sd, count(*) OVER (PARTITION BY k ORDER BY d) c FROM wk";
                final int[][] pG = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[a], g[b]));
                final int[][] pGDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[b], g[a]));
                final int[][] pWhole = RefWindow.partition(n, r -> k[r]);
                final int[][] pD = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> RefWindow.cmpDouble(d[a], d[b], true));
                final String exp = buildTable("id\ts\tm\tsd\tc", n,
                        wk.text("id"),
                        RefWindow.sumDouble(n, pG, RefWindow.Frame.rows(-5, 0), null, d),
                        RefWindow.minMaxLong(n, pGDesc, RefWindow.Frame.rows(-3, 2), null, v, true),
                        RefWindow.statDouble(n, pWhole, RefWindow.Frame.whole(), null, d, "stddev_samp"),
                        RefWindow.countStar(n, pD, RefWindow.Frame.running(), null));
                assertRowsWithStatistics(sql, exp, printBatch(compiler, context, sql), "s", "sd");
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // 5. multiple parallel windows over filtered rows
            {
                final String sql = "SELECT id, avg(d) OVER (PARTITION BY k ORDER BY id DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a, corr(d, v) OVER (PARTITION BY k ORDER BY g) co, "
                        + "percentile_cont(d, 0.25) OVER (PARTITION BY k) p, avg(d, 'period', 4) OVER (PARTITION BY k ORDER BY v) e FROM wk WHERE id % 3 > 0";
                final int[][] pIdDesc = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> Long.compare(mId[b], mId[a]));
                final int[][] pG = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> Long.compare(mG[a], mG[b]));
                final int[][] pWhole = RefWindow.partition(m, r -> mK[r]);
                final int[][] pV = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> RefWindow.cmpLong(mV[a], mV[b], true));
                final String exp = buildTable("id\ta\tco\tp\te", m,
                        mIdT,
                        RefWindow.avgDouble(m, pIdDesc, RefWindow.Frame.running(), null, mD),
                        RefWindow.bivariateDouble(m, pG, RefWindow.Frame.running(), null, mD, mVD, "corr"),
                        RefWindow.percentile(m, pWhole, RefWindow.Frame.whole(), null, mD, 0.25, true),
                        RefWindow.ema(m, pV, mD, null, null, "period", 4.0));
                assertRowsWithStatistics(sql, exp, printBatch(compiler, context, sql), "a", "co", "p", "e");
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // design D4, W3: the frame of the partition but the current row, over the drivers' partitions of the rows,
            // computed directly in Java from exact integer values e = id % 1_000, k = id % 97
            final String excluding = "SELECT * FROM (SELECT id, sum(e) OVER w s, count(*) OVER w c, max(e) OVER w m, min(e) OVER w mi, avg(e) OVER w a "
                    + "FROM (SELECT id, k, (id % 1_000)::DOUBLE e FROM wk) WINDOW w AS (PARTITION BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW "
                    + "EXCLUDE CURRENT ROW)) ORDER BY id";
            final long[] sumK = new long[97];
            final long[] cntK = new long[97];
            final long[] max1 = new long[97];
            final long[] max2 = new long[97];
            final long[] min1 = new long[97];
            final long[] min2 = new long[97];
            Arrays.fill(max1, Long.MIN_VALUE);
            Arrays.fill(max2, Long.MIN_VALUE);
            Arrays.fill(min1, Long.MAX_VALUE);
            Arrays.fill(min2, Long.MAX_VALUE);
            for (int x = 1; x <= 40_000; x++) {
                final int ki = x % 97;
                final long e = x % 1_000;
                sumK[ki] += e;
                cntK[ki]++;
                if (e >= max1[ki]) {
                    max2[ki] = max1[ki];
                    max1[ki] = e;
                } else if (e > max2[ki]) {
                    max2[ki] = e;
                }
                if (e <= min1[ki]) {
                    min2[ki] = min1[ki];
                    min1[ki] = e;
                } else if (e < min2[ki]) {
                    min2[ki] = e;
                }
            }
            final StringBuilder expectedW3 = new StringBuilder("id\ts\tc\tm\tmi\ta\n");
            for (int x = 1; x <= 40_000; x++) {
                final int ki = x % 97;
                final long e = x % 1_000;
                final long s = sumK[ki] - e;
                final long c = cntK[ki] - 1;
                final long mx = e == max1[ki] ? max2[ki] : max1[ki];
                final long mn = e == min1[ki] ? min2[ki] : min1[ki];
                expectedW3.append(x).append('\t').append((double) s).append('\t').append(c)
                        .append('\t').append((double) mx).append('\t').append((double) mn)
                        .append('\t').append((double) s / (double) c).append('\n');
            }
            final String actualW3 = printBatch(compiler, context, excluding);
            TestUtils.assertContains(excluding, explainBatch(compiler, context, excluding), "Cached Window");
            TestUtils.assertEquals(expectedW3.toString(), actualW3);
        });
    }

    @Test
    public void testWindowFrameRangeBoundsOfDifferentUnitsMatchLegacy() throws Exception {
        // the shape of a RANGE frame follows its bounds in the designated timestamp's units: 10 MINUTE PRECEDING AND 30
        // SECOND PRECEDING holds rows, which read the timestamps, and 30 SECOND PRECEDING AND 1 MINUTE PRECEDING holds
        // none; streamed, and sorted backward
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, s, v, d, ts FROM wk");
            final int n = wk.rowCount;
            final long[] k = wk.longs("k");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final long[] v = wk.longs("v");
            final String[] vT = wk.text("v");
            final boolean[] vNull = wk.nulls("v");
            final double[] d = wk.doubles("d");
            final String[] dT = wk.text("d");
            final boolean[] dNull = wk.nulls("d");
            final long[] ts = wk.longs("ts");
            for (String window : new String[]{"PARTITION BY k ORDER BY ts", "ORDER BY ts", "PARTITION BY s ORDER BY ts DESC"}) {
                final int[][] parts = switch (window) {
                    case "PARTITION BY k ORDER BY ts" ->
                            RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[a], ts[b]));
                    case "ORDER BY ts" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
                    case "PARTITION BY s ORDER BY ts DESC" ->
                            RefWindow.partitionAndSort(n, r -> sNull[r] ? null : s[r], (a, b) -> Long.compare(ts[b], ts[a]));
                    default -> throw new IllegalArgumentException(window);
                };
                final int[][] partsBackward = window.equals("PARTITION BY s ORDER BY ts DESC")
                        ? RefWindow.partitionAndSort(n, r -> sNull[r] ? null : s[r], (a, b) -> {
                    final int c = Long.compare(ts[b], ts[a]);
                    return c != 0 ? c : Integer.compare(b, a);
                })
                        : parts;
                for (String frame : new String[]{"RANGE BETWEEN 10 MINUTE PRECEDING AND 30 SECOND PRECEDING",
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND 30 SECOND PRECEDING", "RANGE BETWEEN 30 SECOND PRECEDING AND 1 MINUTE PRECEDING",
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"}) {
                    final String over = " OVER (" + window + ' ' + frame + ")";
                    final String sql = "SELECT id, first_value(v)" + over + " f, last_value(d) IGNORE NULLS" + over + " l, nth_value(v, 2)" + over
                            + " n, sum(d)" + over + " s, count(*)" + over + " c, max(v)" + over + " m, stddev(d)" + over + " sd FROM wk";
                    final RefWindow.Frame rf = RefWindow.Frame.parse(frame, true);
                    final boolean isBackwardScan = isBackwardRangeScan(window, rf);
                    final int[][] useParts = isBackwardScan ? partsBackward : parts;
                    final String[] cId = wk.text("id");
                    final String[] cF = RefWindow.firstValue(n, useParts, rf, ts, false, vNull, vT, "null");
                    final String[] cL = RefWindow.lastValue(n, useParts, rf, ts, true, dNull, dT, "null");
                    final String[] cN = RefWindow.nthValue(n, useParts, rf, ts, 2, false, vNull, vT, "null");
                    final String[] cS = RefWindow.sumDouble(n, useParts, rf, ts, d);
                    final String[] cC = RefWindow.countStar(n, useParts, rf, ts);
                    final String[] cM = RefWindow.minMaxLong(n, useParts, rf, ts, v, true);
                    final String[] cSd = RefWindow.statDouble(n, useParts, rf, ts, d, "stddev_samp");
                    final String expected = isBackwardScan
                            ? buildTableOrdered("id\tf\tl\tn\ts\tc\tm\tsd", reverseOrder(n), cId, cF, cL, cN, cS, cC, cM, cSd)
                            : buildTable("id\tf\tl\tn\ts\tc\tm\tsd", n, cId, cF, cL, cN, cS, cC, cM, cSd);
                    assertBatchWithStatistics(sql, expected, "sd");
                }
            }
        });
    }

    @Test
    public void testWindowFrameSpecialFamiliesMatchLegacy() throws Exception {
        // the moving averages over every kind of alpha, streamed and over sorted rows, and the percentiles over whole
        // partitions of every type they read, with ties of -0.0 and 0.0, run on batch kernels and match the reference model
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, g, s, y, v, i, d, f, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final String[] y = wk.text("y");
            final boolean[] yNull = wk.nulls("y");
            final long[] vL = wk.longs("v");
            final long[] iL = wk.longs("i");
            final double[] vD = wk.doubles("v");
            final double[] d = wk.doubles("d");
            final double[] f = wk.doubles("f");
            final long[] ts = wk.longs("ts");
            final double[] specialVals = new double[n];
            final double[] sparseD = new double[n];
            for (int r = 0; r < n; r++) {
                specialVals[r] = switch ((int) (id[r] % 17)) {
                    case 0 -> Double.POSITIVE_INFINITY;
                    case 1 -> 1.7976931348623157e308;
                    case 2 -> -0.0;
                    case 3 -> 0.0;
                    default -> d[r];
                };
                sparseD[r] = id[r] % 4 == 0 ? d[r] : Double.NaN;
            }
            final String special = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN 1.7976931348623157e308 WHEN 2 THEN -0.0 WHEN 3 THEN 0.0 ELSE d END";
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", "PARTITION BY y ORDER BY g, id", "ORDER BY ts DESC"}) {
                final int[][] parts = switch (window) {
                    case "ORDER BY ts" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
                    case "PARTITION BY k ORDER BY ts" ->
                            RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[a], ts[b]));
                    case "PARTITION BY y ORDER BY g, id" ->
                            RefWindow.partitionAndSort(n, r -> yNull[r] ? null : y[r], (a, b) -> {
                                final int c = Long.compare(g[a], g[b]);
                                return c != 0 ? c : Long.compare(id[a], id[b]);
                            });
                    case "ORDER BY ts DESC" ->
                            RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[b], ts[a]));
                    default -> throw new IllegalArgumentException(window);
                };
                final String over = " OVER (" + window + ") ";
                final StringSink calls = new StringSink();
                calls.put("avg(d, 'alpha', 0.25)").put(over).put("ea, avg(").put(special).put(", 'period', 9)").put(over).put("ep, avg(f, 'alpha', 1)").put(over)
                        .put("e1, avg(d, 'alpha', 0.5, f)").put(over).put("va, avg(").put(special).put(", 'period', 3, v::DOUBLE)").put(over)
                        .put("vp, avg(d, 'period', 0.5)").put(over).put("eh");
                final List<String[]> cols = new ArrayList<>();
                cols.add(wk.text("id"));
                cols.add(wk.text("ts"));
                cols.add(RefWindow.ema(n, parts, d, null, null, "alpha", 0.25));
                cols.add(RefWindow.ema(n, parts, specialVals, null, null, "period", 9.0));
                cols.add(RefWindow.ema(n, parts, f, null, null, "alpha", 1.0));
                cols.add(RefWindow.ema(n, parts, d, f, null, "alpha", 0.5));
                cols.add(RefWindow.ema(n, parts, specialVals, vD, null, "period", 3.0));
                cols.add(RefWindow.ema(n, parts, d, null, null, "period", 0.5));
                final StringBuilder header = new StringBuilder("id\tts\tea\tep\te1\tva\tvp\teh");
                final Object[][] units = {
                        {"'microsecond', 500_000", "microsecond", 500_000.0},
                        {"'second', 3", "second", 3.0},
                        {"'minute', 1", "minute", 1.0},
                        {"'hour', 2", "hour", 2.0}
                };
                for (Object[] u : units) {
                    final String unitSql = (String) u[0];
                    final String unitKind = (String) u[1];
                    final double unitVal = (double) u[2];
                    final String suffix = unitSql.substring(1, 4);
                    calls.put(", avg(d, ").put(unitSql).put(')').put(over).put("et_").put(suffix);
                    calls.put(", avg(").put(special).put(", ").put(unitSql).put(", f)").put(over).put("vt_").put(suffix);
                    header.append("\tet_").append(suffix).append("\tvt_").append(suffix);
                    cols.add(RefWindow.ema(n, parts, d, null, ts, unitKind, unitVal));
                    cols.add(RefWindow.ema(n, parts, specialVals, f, ts, unitKind, unitVal));
                }
                assertBatchWithStatistics("SELECT id, ts, " + calls + " FROM wk",
                        buildTable(header.toString(), n, cols.toArray(new String[0][])),
                        "ea", "ep", "e1", "va", "vp", "eh", "et_", "vt_");
            }
            final String[] allNullCol = new String[n];
            Arrays.fill(allNullCol, "null");
            for (String window : new String[]{"", "PARTITION BY k", "PARTITION BY y", "PARTITION BY s, k % 3"}) {
                final int[][] parts = switch (window) {
                    case "" -> RefWindow.partition(n, null);
                    case "PARTITION BY k" -> RefWindow.partition(n, r -> k[r]);
                    case "PARTITION BY y" -> RefWindow.partition(n, r -> yNull[r] ? null : y[r]);
                    case "PARTITION BY s, k % 3" ->
                            RefWindow.partition(n, r -> (sNull[r] ? "<NULL>" : "V:" + s[r]) + "|" + (k[r] % 3));
                    default -> throw new IllegalArgumentException(window);
                };
                final String over = " OVER (" + window + ") ";
                final StringSink calls = new StringSink();
                final StringBuilder header = new StringBuilder("id");
                final List<String[]> cols = new ArrayList<>();
                cols.add(wk.text("id"));
                for (String p : new String[]{"0.0", "0.3", "0.5", "0.999", "1.0"}) {
                    final double pf = Double.parseDouble(p);
                    final String name = p.replace('.', '_');
                    calls.put("percentile_cont(d, ").put(p).put(')').put(over).put("+ 0.0 pc").put(name).put(", percentile_disc(").put(special).put(", ").put(p).put(')').put(over)
                            .put("+ 0.0 pd").put(name).put(", percentile_disc(v, ").put(p).put(')').put(over).put("pl").put(name).put(", quantile_cont(f, ").put(p).put(')')
                            .put(over).put("qc").put(name).put(", quantile_disc(i, ").put(p).put(')').put(over).put("qd").put(name).put(", ");
                    header.append("\tpc").append(name).append("\tpd").append(name).append("\tpl").append(name).append("\tqc").append(name).append("\tqd").append(name);
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.percentile(n, parts, RefWindow.Frame.whole(), null, d, pf, true)));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.percentile(n, parts, RefWindow.Frame.whole(), null, specialVals, pf, false)));
                    cols.add(RefWindow.percentileDiscLong(n, parts, RefWindow.Frame.whole(), null, vL, pf));
                    cols.add(RefWindow.percentile(n, parts, RefWindow.Frame.whole(), null, f, pf, true));
                    cols.add(RefWindow.percentileDiscLong(n, parts, RefWindow.Frame.whole(), null, iL, pf));
                }
                calls.put("percentile_cont(CASE WHEN id % 4 = 0 THEN d END, 0.5)").put(over).put("+ 0.0 sparse, percentile_cont(d, 0.5) OVER (").put(window)
                        .put(" ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) empty");
                header.append("\tsparse\tempty");
                cols.add(RefWindow.canonicalizeNegZero(RefWindow.percentile(n, parts, RefWindow.Frame.whole(), null, sparseD, 0.5, true)));
                cols.add(allNullCol);
                assertBatchExact("SELECT id, " + calls + " FROM wk", buildTable(header.toString(), n, cols.toArray(new String[0][])));
            }
            // batches of one to seven rows end batches at every row of a streamed average
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                final String smallSql = "SELECT id, ts, avg(d, 'alpha', 0.3) OVER (PARTITION BY k ORDER BY ts) a, avg(d, 'second', 2, f) OVER (ORDER BY ts) b FROM wk";
                final String smallExp = buildTable("id\tts\ta\tb", n,
                        wk.text("id"),
                        wk.text("ts"),
                        RefWindow.ema(n, RefWindow.partition(n, r -> k[r]), d, null, null, "alpha", 0.3),
                        RefWindow.ema(n, RefWindow.partition(n, null), d, f, ts, "second", 2.0));
                assertBatchWithStatistics(smallSql, smallExp, "a", "b");
                Assert.assertEquals(0, windowKernelCachedWindows(smallSql, QueryEngine.BATCH));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowFrameWholePartitionKeepsNoValues() throws Exception {
        // an aggregate of whole partitions keeps a state for each partition, and of a row the number of its partition, 4
        // bytes, while any other frame keeps the key and the value of each row, 12 bytes, and more to sort the rows
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 33);
            try {
                for (String function : new String[]{"count(d)", "max(d)", "sum(d)", "stddev(d)"}) {
                    final long[] whole = new long[2];
                    final long[] runs = new long[2];
                    for (int t = 0; t < 2; t++) {
                        final int rows = 40_000 * (t + 1);
                        execute("CREATE TABLE IF NOT EXISTS wl" + rows + " AS (SELECT x id, (x % 16)::INT k, rnd_double() d FROM long_sequence(" + rows + "))");
                        whole[t] = windowFrameHeldBytes("SELECT " + function + " OVER (PARTITION BY k) FROM wl" + rows);
                        runs[t] = windowFrameHeldBytes("SELECT " + function + " OVER (PARTITION BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM wl" + rows);
                    }
                    Assert.assertTrue(function + ": " + (whole[1] - whole[0]), whole[1] - whole[0] <= 4 * 40_000);
                    Assert.assertTrue(function + ": " + (runs[1] - runs[0]), runs[1] - runs[0] >= 12 * 40_000);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testWindowFrameWrongResultShapesFollowPostgres() throws Exception {
        // design D4: PostgreSQL semantics for W1, W3, sliding sum recovery and W4 on frame aggregates, verified by hand
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d4 (id INT, p SYMBOL, v LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO d4 VALUES
                    (1, 'a', 10, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 1.0, '2024-01-01T00:00:02'),
                    (3, 'a', 30, 3.0, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 50, 5.0, '2024-01-01T00:00:05'), (6, 'a', 60, NULL, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row
            final String w1 = """
                    SELECT id, sum(d) OVER w s, avg(d) OVER w a, ksum(d) OVER w ks, count(d) OVER w cd, count(*) OVER w c, min(v) OVER w mi,
                    max(v) OVER w ma, var_samp(d) OVER w vs, var_pop(d) OVER w vp, stddev_samp(d) OVER w sd, covar_pop(d, v) OVER w cp, corr(d, v) OVER w co
                    FROM d4 WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            final StringSink rows = new StringSink();
            rows.put("id\ts\ta\tks\tcd\tc\tmi\tma\tvs\tvp\tsd\tcp\tco\n");
            for (int id = 1; id <= 6; id++) {
                rows.put(id).put("\t9.0\t3.0\t9.0\t3\t6\t10\t60\t4.0\t2.6666666666666665\t2.0\t10.0\t1.0\n");
            }
            assertBatch(w1, rows.toString(), null);
            Assert.assertEquals(1, windowKernelCachedWindows(w1, QueryEngine.BATCH));
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertBatch("""
                    SELECT id, sum(d) OVER w s, ksum(d) OVER w ks, avg(v) OVER w a, count(*) OVER w c, count(v) OVER w cv, min(v) OVER w mi,
                    max(v) OVER w ma, var_samp(v) OVER w vs
                    FROM d4 WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\ts\tks\ta\tc\tcv\tmi\tma\tvs
                    1\t3.0\t3.0\t45.0\t3\t2\t30\t60\t450.0
                    2\t5.0\t5.0\t50.0\t1\t1\t50\t50\tnull
                    3\tnull\tnull\t35.0\t3\t2\t10\t60\t1250.0
                    4\t3.0\t3.0\t33.333333333333336\t3\t3\t10\t60\t633.3333333333333
                    5\t1.0\t1.0\tnull\t1\t0\tnull\tnull\tnull
                    6\t3.0\t3.0\t20.0\t3\t2\t10\t30\t200.0
                    """, null);
            // a sliding sum forgets the values that left the frame: one whose sum with another has no DOUBLE, and one next to
            // which smaller values round away
            assertBatch("""
                    SELECT x, sum(d) OVER w s, ksum(d) OVER w ks, avg(d) OVER w a, var_pop(d) OVER w vp
                    FROM (
                        SELECT x, x::TIMESTAMP ts, CASE x WHEN 1 THEN 1.0 WHEN 2 THEN 1.7976931348623157e308 WHEN 3 THEN 1.7976931348623157e308
                            WHEN 4 THEN 2.0 WHEN 5 THEN 1e17 WHEN 6 THEN 3.0 ELSE 4.0 END d
                        FROM long_sequence(7)
                    ) TIMESTAMP(ts) WINDOW w AS (ORDER BY ts ROWS 1 PRECEDING)""", """
                    x\ts\tks\ta\tvp
                    1\t1.0\t1.0\t1.0\t0.0
                    2\t1.7976931348623157E308\t1.7976931348623157E308\t8.988465674311579E307\tnull
                    3\tnull\tnull\tnull\tnull
                    4\t1.7976931348623157E308\t1.7976931348623157E308\t8.988465674311579E307\tnull
                    5\t1.0E17\t1.0E17\t5.0E16\t2.5E33
                    6\t1.0E17\t1.0E17\t5.0E16\t2.5E33
                    7\t7.0\t7.0\t3.5\t0.25
                    """, null);
            // W4: of a sliding max(), the -0.0 that 0.0 pushed out of the deque does not take the 0.0 with it when it
            // leaves the frame, streamed and sorted
            assertBatch("""
                    SELECT x, max(CASE x WHEN 1 THEN -0.0 WHEN 2 THEN 0.0 ELSE -1.0 END) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) m
                    FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)""", """
                    x\tm
                    1\t-0.0
                    2\t0.0
                    3\t0.0
                    """, null);
            assertBatch("""
                    SELECT x, max(CASE x WHEN 3 THEN -0.0 WHEN 2 THEN 0.0 ELSE -1.0 END) OVER (ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) m
                    FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) ORDER BY x""", """
                    x\tm
                    1\t0.0
                    2\t0.0
                    3\t-0.0
                    """, null);
        });
    }

    @Test
    public void testWindowFramesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // sums that are exact in whatever order an engine adds the values
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final RefTable at = loadTable("SELECT ts, a_symbol, a_int, a_long, a_byte, a_varchar, a_double, a_boolean FROM all_types");
            final int n = at.rowCount;
            final long[] ts = at.longs("ts");
            final String[] sym = at.text("a_symbol");
            final boolean[] symNull = at.nulls("a_symbol");
            final long[] aInt = at.longs("a_int");
            final long[] aLong = at.longs("a_long");
            final long[] aByte = at.longs("a_byte");
            final String[] aVarchar = at.text("a_varchar");
            final boolean[] aVarcharNull = at.nulls("a_varchar");
            final double[] aDouble = at.doubles("a_double");
            final long[] aBool = at.longs("a_boolean");

            final int[][] pSymTs = RefWindow.partitionAndSort(n, r -> symNull[r] ? null : sym[r], (a, b) -> Long.compare(ts[a], ts[b]));
            final int[][] pIntDescLong = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = RefWindow.cmpLong(aInt[a], aInt[b], false);
                return c != 0 ? c : RefWindow.cmpLong(aLong[a], aLong[b], true);
            });
            final int[][] pIntDescLongRev = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = RefWindow.cmpLong(aInt[a], aInt[b], true);
                return c != 0 ? c : RefWindow.cmpLong(aLong[a], aLong[b], false);
            });
            final int[][] pByteVarchar = RefWindow.partitionAndSort(n, r -> aByte[r],
                    (a, b) -> RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], true));
            final int[][] pByteVarcharRev = RefWindow.partitionAndSort(n, r -> aByte[r],
                    (a, b) -> RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], false));
            final int[][] pTs = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));

            final String[] frames = {
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS 4 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS"
            };
            final String[] rangeFrames = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 2 HOUR PRECEDING AND 30 MINUTE PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 10 MINUTE PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "RANGE 90 SECOND PRECEDING",
                    "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
            };
            for (String frame : frames) {
                assertBatchAllTypesFrame(at, pSymTs, null, "PARTITION BY a_symbol ORDER BY ts", frame, false);
                assertBatchAllTypesFrame(at, pIntDescLong, pIntDescLongRev, "ORDER BY a_int DESC, a_long", frame, false);
                assertBatchAllTypesFrame(at, pByteVarchar, pByteVarcharRev, "PARTITION BY a_byte ORDER BY a_varchar", frame, false);
            }
            for (String frame : rangeFrames) {
                assertBatchAllTypesFrame(at, pSymTs, null, "PARTITION BY a_symbol ORDER BY ts", frame, false);
                if (!frame.endsWith("UNBOUNDED FOLLOWING")) {
                    assertBatchAllTypesFrame(at, pTs, null, "ORDER BY ts", frame, false);
                }
            }
            // partitions of one or two rows put every frame against both of their edges
            final int[][] pIntTs = RefWindow.partitionAndSort(n, r -> aInt[r], (a, b) -> Long.compare(ts[a], ts[b]));
            final int[][] pIntDbl = RefWindow.partitionAndSort(n, r -> aInt[r], (a, b) -> RefWindow.cmpDouble(aDouble[a], aDouble[b], true));
            final int[][] pIntDblRev = RefWindow.partitionAndSort(n, r -> aInt[r], (a, b) -> RefWindow.cmpDouble(aDouble[a], aDouble[b], false));
            final int[][] pIntBool = RefWindow.partition(n, r -> aInt[r] + "|" + aBool[r]);
            assertBatchAllTypesFrame(at, pIntTs, null, "PARTITION BY a_int ORDER BY ts", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING", true);
            assertBatchAllTypesFrame(at, pIntDbl, pIntDblRev, "PARTITION BY a_int ORDER BY a_double", "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", true);
            assertBatchAllTypesFrame(at, pIntBool, null, "PARTITION BY a_int, a_boolean", "", true);
        });
    }

    @Test
    public void testWindowFramesOverALongStreamWithoutPartitions() throws Exception {
        // a stream lets the rows go that no later frame reads, over more rows than a frame loads at once
        assertMemoryLeak(() -> {
            final int rows = 30_000;
            final int nullRow = 25_000;
            final String functions = "sum(x::DOUBLE) OVER w s, sum(CASE WHEN x = " + nullRow + " THEN NULL ELSE x::DOUBLE END) OVER w sn, avg(x) OVER w a, "
                    + "ksum(x::DOUBLE) OVER w k, min(x) OVER w mi, max(x) OVER w ma, count(x) OVER w c, sum(x::DECIMAL(18, 0)) OVER w sd";
            final String header = "x\ts\tsn\ta\tk\tmi\tma\tc\tsd\n";
            final String regular = "(SELECT x, x::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts)";
            // by frame: how far its first and its last row are before the current one
            final Object[][] frames = {
                    {"UNBOUNDED PRECEDING AND 1 PRECEDING", rows, 1},
                    {"UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", rows, 1},
                    {"UNBOUNDED PRECEDING AND 3_000 PRECEDING", rows, 3_000},
                    {"3_000 PRECEDING AND CURRENT ROW", 3_000, 0},
                    {"9_000 PRECEDING AND 1_000 PRECEDING", 9_000, 1_000},
                    {"17_000 PRECEDING AND CURRENT ROW", 17_000, 0}
            };
            for (Object[] frame : frames) {
                final int farthest = (int) frame[1];
                final int nearest = (int) frame[2];
                final StringSink expected = new StringSink();
                expected.put(header);
                for (int x = 1; x <= rows; x++) {
                    putNumbersOfFrame(expected, x, Math.max(1, x - farthest), x - nearest, nullRow);
                }
                for (String unit : new String[]{"ROWS", "RANGE"}) {
                    final String window = " WINDOW w AS (ORDER BY ts " + unit + " BETWEEN " + frame[0] + ")";
                    assertBatch("SELECT x, " + functions + " FROM " + regular + window, expected.toString(), null);
                }
            }
            // a second apart, then a microsecond, and an hour before the last one: many rows join its frame at once
            final int sparse = 5_000;
            final String jumping = "(SELECT x, (CASE WHEN x <= " + sparse + " THEN x * 1_000_000 WHEN x < " + rows + " THEN " + (sparse * 1_000_000L) + " + x ELSE 9_000_000_000 END)::TIMESTAMP ts "
                    + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts)";
            final StringSink expected = new StringSink();
            expected.put(header);
            for (int x = 1; x <= rows; x++) {
                putNumbersOfFrame(expected, x, 1, x == rows ? rows - 1 : Math.min(x, sparse) - 60, nullRow);
            }
            assertBatch("SELECT x, " + functions + " FROM " + jumping + " WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 MINUTE PRECEDING)", expected.toString(), null);
        });
    }

    @Test
    public void testWindowFunctionsOfEveryFamilyMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final RefTable at = loadTable("SELECT ts, a_symbol, a_int, a_boolean, a_varchar, a_long, a_double, a_short, a_byte, a_float, a_string FROM all_types");
            final int n = at.rowCount;
            final long[] ts = at.longs("ts");
            final String[] sym = at.text("a_symbol");
            final boolean[] symNull = at.nulls("a_symbol");
            final long[] aInt = at.longs("a_int");
            final boolean[] aIntNull = at.nulls("a_int");
            final long[] aBool = at.longs("a_boolean");
            final String[] aVarchar = at.text("a_varchar");
            final boolean[] aVarcharNull = at.nulls("a_varchar");
            final long[] aLong = at.longs("a_long");
            final String[] aLongT = at.text("a_long");
            final boolean[] aLongNull = at.nulls("a_long");
            final double[] aLongD = at.doubles("a_long");
            final double[] aIntD = at.doubles("a_int");
            final double[] aDouble = at.doubles("a_double");
            final String[] aDoubleT = at.text("a_double");
            final boolean[] aDoubleNull = at.nulls("a_double");
            final long[] aShort = at.longs("a_short");
            final long[] aByte = at.longs("a_byte");
            final double[] aFloat = at.doubles("a_float");
            final String[] aString = at.text("a_string");
            final boolean[] aStringNull = at.nulls("a_string");

            final IntFunction<Object> symKey = r -> symNull[r] ? null : sym[r];
            final IntFunction<Object> boolKey = r -> aBool[r];
            final IntFunction<Object> byteKey = r -> aByte[r];
            final IntBinaryOperator tsAsc = (a, b) -> Long.compare(ts[a], ts[b]);
            final IntBinaryOperator intAsc = (a, b) -> RefWindow.cmpLong(aInt[a], aInt[b], true);
            final IntBinaryOperator intDesc = (a, b) -> RefWindow.cmpLong(aInt[a], aInt[b], false);
            final IntBinaryOperator longAsc = (a, b) -> RefWindow.cmpLong(aLong[a], aLong[b], true);
            final IntBinaryOperator varcharAsc = (a, b) -> RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], true);
            final IntBinaryOperator varcharDesc = (a, b) -> RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], false);
            final IntBinaryOperator varcharDescLongAsc = (a, b) -> {
                final int c = RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], false);
                return c != 0 ? c : RefWindow.cmpLong(aLong[a], aLong[b], true);
            };
            final IntBinaryOperator dblDesc = (a, b) -> RefWindow.cmpDouble(aDouble[a], aDouble[b], false);
            final IntBinaryOperator fltAsc = (a, b) -> RefWindow.cmpDouble(aFloat[a], aFloat[b], true);
            final IntBinaryOperator shortAsc = (a, b) -> Long.compare(aShort[a], aShort[b]);
            final IntBinaryOperator strAsc = (a, b) -> RefWindow.cmpStr(aString[a], aStringNull[a], aString[b], aStringNull[b], true);
            final IntBinaryOperator allPeers = (a, b) -> 0;

            final int[][] all = RefWindow.partition(n, null);
            final int[][] bySym = RefWindow.partition(n, symKey);
            final int[][] byBool = RefWindow.partition(n, boolKey);
            final int[][] byByte = RefWindow.partition(n, byteKey);

            // 1. Ranking family
            {
                final int[][] pInt = RefWindow.partitionAndSort(n, null, intAsc);
                final int[][] pBoolVarLong = RefWindow.partitionAndSort(n, boolKey, varcharDescLongAsc);
                final int[][] pDblDesc = RefWindow.partitionAndSort(n, null, dblDesc);
                final int[][] pShort = RefWindow.partitionAndSort(n, null, shortAsc);
                final int[][] pByteIntDesc = RefWindow.partitionAndSort(n, byteKey, intDesc);
                final int[][] pLong = RefWindow.partitionAndSort(n, null, longAsc);
                final int[][] pSymFlt = RefWindow.partitionAndSort(n, symKey, fltAsc);
                final int[][] pStr = RefWindow.partitionAndSort(n, null, strAsc);
                final String exp1 = buildTable("ts\trn\trnp\tr\trp\tdr\tdrp\tpr\tprp\tcd\tcdp\tnt\tntp\trc\tdrc\trs", n,
                        at.text("ts"),
                        RefWindow.rowNumber(n, all),
                        RefWindow.rowNumber(n, bySym),
                        RefWindow.rank(n, pInt, intAsc),
                        RefWindow.rank(n, pBoolVarLong, varcharDescLongAsc),
                        RefWindow.denseRank(n, pDblDesc, (a, b) -> RefWindow.peerDouble(aDouble[a], aDouble[b], false) ? 0 : 1),
                        RefWindow.denseRank(n, bySym, tsAsc),
                        RefWindow.percentRank(n, pShort, shortAsc),
                        RefWindow.percentRank(n, pByteIntDesc, intDesc),
                        RefWindow.cumeDist(n, pLong, longAsc),
                        RefWindow.cumeDist(n, pSymFlt, (a, b) -> RefWindow.peerFloat((float) aFloat[a], (float) aFloat[b], false) ? 0 : 1),
                        RefWindow.ntile(n, pStr, 7),
                        RefWindow.ntile(n, byBool, 3),
                        RefWindow.rank(n, all, allPeers),
                        RefWindow.denseRank(n, byByte, allPeers),
                        RefWindow.rank(n, bySym, tsAsc));
                assertBatch("""
                        SELECT ts, row_number() OVER () rn, row_number() OVER (PARTITION BY a_symbol) rnp, rank() OVER (ORDER BY a_int) r,
                        rank() OVER (PARTITION BY a_boolean ORDER BY a_varchar DESC, a_long) rp, dense_rank() OVER (ORDER BY a_double DESC) dr,
                        dense_rank() OVER (PARTITION BY a_symbol ORDER BY ts) drp, percent_rank() OVER (ORDER BY a_short) pr,
                        percent_rank() OVER (PARTITION BY a_byte ORDER BY a_int DESC) prp, cume_dist() OVER (ORDER BY a_long) cd,
                        cume_dist() OVER (PARTITION BY a_symbol ORDER BY a_float) cdp, ntile(7) OVER (ORDER BY a_string) nt,
                        ntile(3) OVER (PARTITION BY a_boolean ORDER BY ts) ntp, rank() OVER () rc, dense_rank() OVER (PARTITION BY a_byte) drc,
                        rank() OVER (PARTITION BY a_symbol ORDER BY ts) rs
                        FROM all_types
                        """, exp1, "ts");
            }
            // 2. Navigation / value family
            {
                final int[][] pInt = RefWindow.partitionAndSort(n, null, intAsc);
                final int[][] pIntDesc = RefWindow.partitionAndSort(n, null, intDesc);
                final int[][] pVarcharDesc = RefWindow.partitionAndSort(n, null, varcharDesc);
                final String exp2 = buildTable("ts\tl1\tl2\tl3\td1\td2\td3\tl0\tds\tls\tf1\tf2\tla1\tla2\tn1\tn2", n,
                        at.text("ts"),
                        RefWindow.lagLead(n, all, false, 1, false, aLongNull, aLongT, "null"),
                        RefWindow.lagLead(n, bySym, false, 3, false, aLongNull, aLongT, "-1"),
                        RefWindow.lagLead(n, pInt, false, 2, true, aDoubleNull, aDoubleT, "null"),
                        RefWindow.lagLead(n, all, true, 1, false, aLongNull, aLongT, "null"),
                        RefWindow.lagLead(n, bySym, false, 2, false, aLongNull, aLongT, "0"),
                        RefWindow.lagLead(n, byBool, true, 1, true, aDoubleNull, aDoubleT, "null"),
                        RefWindow.lagLead(n, all, false, 0, false, aDoubleNull, aDoubleT, "null"),
                        RefWindow.lagLead(n, pVarcharDesc, false, 2, false, symNull, sym, ""),
                        RefWindow.lagLead(n, byByte, false, 1, true, symNull, sym, ""),
                        RefWindow.firstValue(n, bySym, RefWindow.Frame.running(), null, false, aLongNull, aLongT, "null"),
                        RefWindow.firstValue(n, pIntDesc, RefWindow.Frame.running(), null, true, aDoubleNull, aDoubleT, "null"),
                        RefWindow.lastValue(n, bySym, RefWindow.Frame.whole(), null, false, aLongNull, aLongT, "null"),
                        RefWindow.lastValue(n, all, RefWindow.Frame.running(), null, true, aDoubleNull, aDoubleT, "null"),
                        RefWindow.nthValue(n, bySym, RefWindow.Frame.running(), null, 2, false, aLongNull, aLongT, "null"),
                        RefWindow.nthValue(n, pInt, RefWindow.Frame.running(), null, 4, false, aDoubleNull, aDoubleT, "null"));
                assertBatch("""
                        SELECT ts, lag(a_long) OVER (ORDER BY ts) l1, lag(a_long, 3, -1) OVER (PARTITION BY a_symbol ORDER BY ts) l2,
                        lag(a_double, 2) IGNORE NULLS OVER (ORDER BY a_int) l3, lead(a_long) OVER (ORDER BY ts) d1,
                        lead(a_long, 2, 0) OVER (PARTITION BY a_symbol ORDER BY ts DESC) d2, lead(a_double) IGNORE NULLS OVER (PARTITION BY a_boolean ORDER BY ts) d3,
                        lag(a_double, 0) OVER (ORDER BY ts) l0, lead(a_symbol, 2) OVER (ORDER BY a_varchar) ds, lag(a_symbol) IGNORE NULLS OVER (PARTITION BY a_byte ORDER BY ts) ls,
                        first_value(a_long) OVER (PARTITION BY a_symbol ORDER BY ts) f1, first_value(a_double) IGNORE NULLS OVER (ORDER BY a_int DESC) f2,
                        last_value(a_long) OVER (PARTITION BY a_symbol) la1, last_value(a_double) IGNORE NULLS OVER (ORDER BY ts) la2,
                        nth_value(a_long, 2) OVER (PARTITION BY a_symbol ORDER BY ts) n1, nth_value(a_double, 4) OVER (ORDER BY a_int) n2
                        FROM all_types
                        """, exp2, "ts");
            }
            // 3. Aggregate & statistics family
            {
                final int[][] pBoolLong = RefWindow.partitionAndSort(n, boolKey, longAsc);
                final int[][] pVarchar = RefWindow.partitionAndSort(n, null, varcharAsc);
                final int[][] pInt = RefWindow.partitionAndSort(n, null, intAsc);
                final int[][] pBoolVarchar = RefWindow.partitionAndSort(n, boolKey, varcharAsc);
                final String exp3 = buildTable("ts\ts\ta\tc\tci\tmi\tma\tks\tsd\tsds\tsdp\tva\tvs\tvp\tco\tcp\tcs", n,
                        at.text("ts"),
                        RefWindow.sumDouble(n, bySym, RefWindow.Frame.whole(), null, aDouble),
                        RefWindow.avgDouble(n, all, RefWindow.Frame.running(), null, aLongD),
                        RefWindow.countStar(n, all, RefWindow.Frame.whole(), null),
                        RefWindow.countCol(n, pBoolLong, RefWindow.Frame.running(), null, aIntNull),
                        RefWindow.minMaxLong(n, pVarchar, RefWindow.Frame.running(), null, aInt, false),
                        RefWindow.minMaxDouble(n, byByte, RefWindow.Frame.running(), null, aDouble, true),
                        RefWindow.ksumDouble(n, bySym, RefWindow.Frame.running(), null, aDouble),
                        RefWindow.statDouble(n, bySym, RefWindow.Frame.whole(), null, aDouble, "stddev_samp"),
                        RefWindow.statDouble(n, all, RefWindow.Frame.rows(-20, 0), null, aDouble, "stddev_samp"),
                        RefWindow.statDouble(n, byBool, RefWindow.Frame.running(), null, aDouble, "stddev_pop"),
                        RefWindow.statDouble(n, pInt, RefWindow.Frame.running(), null, aDouble, "var_samp"),
                        RefWindow.statDouble(n, bySym, RefWindow.Frame.rows(-7, 0), null, aDouble, "var_samp"),
                        RefWindow.statDouble(n, all, RefWindow.Frame.whole(), null, aFloat, "var_pop"),
                        RefWindow.bivariateDouble(n, bySym, RefWindow.Frame.whole(), null, aDouble, aLongD, "corr"),
                        RefWindow.bivariateDouble(n, all, RefWindow.Frame.rows(-50, 0), null, aDouble, aIntD, "covar_pop"),
                        RefWindow.bivariateDouble(n, pBoolVarchar, RefWindow.Frame.running(), null, aFloat, aLongD, "covar_samp"));
                assertBatchWithStatistics("""
                        SELECT ts, sum(a_double) OVER (PARTITION BY a_symbol) s, avg(a_long) OVER (ORDER BY ts) a, count(*) OVER () c,
                        count(a_int) OVER (PARTITION BY a_boolean ORDER BY a_long) ci, min(a_int) OVER (ORDER BY a_varchar) mi,
                        max(a_double) OVER (PARTITION BY a_byte ORDER BY ts) ma, ksum(a_double) OVER (PARTITION BY a_symbol ORDER BY ts) ks,
                        stddev(a_double) OVER (PARTITION BY a_symbol) sd, stddev_samp(a_double) OVER (ORDER BY ts ROWS 20 PRECEDING) sds,
                        stddev_pop(a_double) OVER (PARTITION BY a_boolean ORDER BY ts) sdp, variance(a_double) OVER (ORDER BY a_int) va,
                        var_samp(a_double) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 7 PRECEDING) vs, var_pop(a_float) OVER () vp,
                        corr(a_double, a_long) OVER (PARTITION BY a_symbol) co, covar_pop(a_double, a_int) OVER (ORDER BY ts ROWS 50 PRECEDING) cp,
                        covar_samp(a_float, a_long) OVER (PARTITION BY a_boolean ORDER BY a_varchar) cs
                        FROM all_types
                        """, exp3, "sd", "va", "vs", "vp", "co", "cp", "cs");
            }
            // 4. Percentile & EMA family
            {
                final String exp4 = buildTable("ts\tpc\tpd\tqc\tqd\tpca\tpda\tea\tep\tet\tvw", n,
                        at.text("ts"),
                        RefWindow.percentile(n, bySym, RefWindow.Frame.whole(), null, aDouble, 0.5, true),
                        RefWindow.percentile(n, all, RefWindow.Frame.whole(), null, aDouble, 0.3, false),
                        RefWindow.percentile(n, byBool, RefWindow.Frame.whole(), null, aDouble, 0.9, true),
                        RefWindow.percentileDiscLong(n, bySym, RefWindow.Frame.whole(), null, aLong, 0.5),
                        RefWindow.percentileArray(n, bySym, RefWindow.Frame.whole(), null, aDouble, new double[]{0.25, 0.75}, true),
                        RefWindow.percentileArray(n, all, RefWindow.Frame.whole(), null, aDouble, new double[]{0.1, 0.5, 0.9}, false),
                        RefWindow.ema(n, all, aDouble, null, null, "alpha", 0.5),
                        RefWindow.ema(n, bySym, aDouble, null, null, "period", 10.0),
                        RefWindow.ema(n, all, aDouble, null, ts, "minute", 5.0),
                        RefWindow.ema(n, byBool, aDouble, aFloat, null, "alpha", 0.2));
                assertBatchWithStatistics("""
                        SELECT ts, percentile_cont(a_double, 0.5) OVER (PARTITION BY a_symbol) pc, percentile_disc(a_double, 0.3) OVER () pd,
                        quantile_cont(a_double, 0.9) OVER (PARTITION BY a_boolean) qc, quantile_disc(a_long, 0.5) OVER (PARTITION BY a_symbol) qd,
                        percentile_cont(a_double, ARRAY[0.25, 0.75]) OVER (PARTITION BY a_symbol) pca, percentile_disc(a_double, ARRAY[0.1, 0.5, 0.9]) OVER () pda,
                        avg(a_double, 'alpha', 0.5) OVER (ORDER BY ts) ea, avg(a_double, 'period', 10) OVER (PARTITION BY a_symbol ORDER BY ts) ep,
                        avg(a_double, 'minute', 5) OVER (ORDER BY ts) et, avg(a_double, 'alpha', 0.2, a_float) OVER (PARTITION BY a_boolean ORDER BY ts) vw
                        FROM all_types
                        """, exp4, "ea", "ep", "et", "vw");
            }
            // 5. Subsample family
            {
                final String exp5 = buildTable("ts\tlt\tm4\tmm\tsd\tca\tcs\tu", n,
                        at.text("ts"),
                        RefWindow.subsampleLttb(n, all, ts, aDouble, 100, 0),
                        RefWindow.subsampleM4OrMinMax(n, all, ts, aDouble, 50, true),
                        RefWindow.subsampleM4OrMinMax(n, all, ts, aDouble, 50, false),
                        RefWindow.subsampleSdt(n, all, ts, aDouble, 0.5, false),
                        RefWindow.subsampleCadence(n, all, 10, null),
                        RefWindow.subsampleCadence(n, all, 10, 3L),
                        RefWindow.subsampleUniform(n, all, 100));
                assertBatch("""
                        SELECT ts, lttb(ts, a_double, 100) OVER (ORDER BY ts) lt, m4(ts, a_double, 50) OVER (ORDER BY ts) m4,
                        minmax(ts, a_double, 50) OVER (ORDER BY ts) mm, sdt(ts, a_double, 0.5) OVER (ORDER BY ts) sd,
                        cadence(10) OVER (ORDER BY ts) ca, cadence(10, 3) OVER (ORDER BY ts) cs, uniform(100) OVER (ORDER BY ts) u
                        FROM all_types
                        """, exp5, "ts");
            }
        });
    }

    @Test
    public void testWindowIsRejectedUnlessEveryCallHasAKernel() throws Exception {
        // the batch engine refuses a window with a call that has no kernel, such as test_count(), whose test factory
        // declares no family, as every production factory does
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT id, row_number() OVER (ORDER BY ts) rn, test_count(d) OVER (PARTITION BY k) c, lag(v) OVER (ORDER BY g) l FROM wk", 47,
                        "the batch engine has no kernel for the window function test_count(D)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowKernelAbsentColumnsReadNull() throws Exception {
        // the partitions written before a column was added hold no values of it, and their rows read NULL
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wa (id LONG, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wa SELECT x, (x % 3)::INT, (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(60)");
            execute("ALTER TABLE wa ADD COLUMN y SYMBOL");
            execute("ALTER TABLE wa ADD COLUMN e128 DECIMAL(38, 5)");
            execute("ALTER TABLE wa ADD COLUMN e256 DECIMAL(76, 6)");
            execute("ALTER TABLE wa ADD COLUMN v LONG");
            execute("""
                    INSERT INTO wa SELECT 60 + x, (x % 3)::INT, ((60 + x) * 3_600_000_000)::TIMESTAMP, rnd_symbol('p', 'q', NULL),
                    rnd_decimal(38, 5, 5), rnd_decimal(76, 6, 5), rnd_long(-9, 9, 2) FROM long_sequence(60)""");
            final RefTable wa = loadTable("SELECT id, k, ts, y, e128, e256, v FROM wa");
            final int n = wa.rowCount;
            final long[] id = wa.longs("id");
            final long[] k = wa.longs("k");
            final long[] ts = wa.longs("ts");
            final String[] yT = wa.text("y");
            final boolean[] yNull = wa.nulls("y");
            final String[] e128T = wa.text("e128");
            final boolean[] e128Null = wa.nulls("e128");
            final String[] e256T = wa.text("e256");
            final boolean[] e256Null = wa.nulls("e256");
            final String[] vT = wa.text("v");
            final boolean[] vNull = wa.nulls("v");
            // the first window streams, the others sort their rows
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", "PARTITION BY k ORDER BY id DESC"}) {
                final int[][] parts = switch (window) {
                    case "ORDER BY ts" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
                    case "PARTITION BY k ORDER BY ts" ->
                            RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[a], ts[b]));
                    case "PARTITION BY k ORDER BY id DESC" ->
                            RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(id[b], id[a]));
                    default -> throw new IllegalArgumentException(window);
                };
                final String sql = "SELECT id, lag(y) OVER (" + window + ") ly, lag(y, 2) IGNORE NULLS OVER (" + window + ") lyi, "
                        + "lag(e128, 1, e128) OVER (" + window + ") le, first_value(e256) IGNORE NULLS OVER (" + window + " ROWS 3 PRECEDING) fe, "
                        + "last_value(v) OVER (" + window + " ROWS 2 PRECEDING) lv, row_number() OVER (" + window + ") rn FROM wa";
                final String expected = buildTable("id\tly\tlyi\tle\tfe\tlv\trn", n,
                        wa.text("id"),
                        RefWindow.lagLead(n, parts, false, 1, false, yNull, yT, ""),
                        RefWindow.lagLead(n, parts, false, 2, true, yNull, yT, ""),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 1, false, e128Null, e128T, e128T),
                        RefWindow.firstValue(n, parts, RefWindow.Frame.rows(-3, 0), null, true, e256Null, e256T, ""),
                        RefWindow.lastValue(n, parts, RefWindow.Frame.rows(-2, 0), null, false, vNull, vT, "null"),
                        RefWindow.rowNumber(n, parts));
                assertBatchExact(sql, expected);
                if (window.endsWith("ORDER BY ts")) {
                    Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
                }
            }
            final int[][] pTs = RefWindow.partition(n, null);
            final int[][] pK = RefWindow.partition(n, r -> k[r]);
            final int[][] pY = RefWindow.partition(n, r -> yNull[r] ? null : yT[r]);
            assertBatchExact("SELECT id, lead(y, 3) OVER (ORDER BY ts) ly, nth_value(e128, 2) OVER (PARTITION BY k) ne, "
                            + "lead(v, 1, -1) IGNORE NULLS OVER (PARTITION BY y ORDER BY ts) lv FROM wa",
                    buildTable("id\tly\tne\tlv", n,
                            wa.text("id"),
                            RefWindow.lagLead(n, pTs, true, 3, false, yNull, yT, ""),
                            RefWindow.nthValue(n, pK, RefWindow.Frame.whole(), null, 2, false, e128Null, e128T, ""),
                            RefWindow.lagLead(n, pY, true, 1, true, vNull, vT, "-1")));
        });
    }

    @Test
    public void testWindowKernelBoundedDecimalSiblingsReadOperandsOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draws AS (SELECT x,((x-1)/3)::TIMESTAMP ts,(x%2)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            try {
                final String value = "{rnd_long(-8,9,2)::DECIMAL(30,4)}";
                final String total = "sum(" + value + ") OVER w s";
                final String average = "avg(" + value + ",2) OVER r a";
                final String order = "PARTITION BY k ORDER BY ts ";
                for (String bounded : new String[]{"ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                        "ROWS BETWEEN 5 PRECEDING AND CURRENT ROW", "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING"}) {
                    final String windows = " FROM draws WINDOW w AS (" + order + "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING), r AS ("
                            + order + bounded + ") ORDER BY x";
                    assertBatchWindowValuesOncePerRow("SELECT x," + total + "," + average + windows, random);
                    assertBatchWindowValuesOncePerRow("SELECT x," + average + "," + total + windows, random);
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelCaptureAndOffsetDefaultsReadTypedInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE winarg AS (SELECT x, x::TIMESTAMP ts, (x%17)::INT k, x::DATE dt,"
                    + " (1000*x+7)::TIMESTAMP_NS ns, (x-15)::DECIMAL(28,3) d128, (x+101)::DECIMAL(69,8) d256,"
                    + " (x+2)::INT i, (x+5)::DOUBLE dbl, (CASE WHEN x%3=0 THEN NULL ELSE (x+9)::STRING END) txt"
                    + " FROM long_sequence(4_111)) TIMESTAMP(ts)");
            final int n = 4_111;
            final String[] xT = new String[n];
            final String[] tsT = new String[n];
            final String[] dtT = new String[n];
            final String[] nsT = new String[n];
            final String[] d128T = new String[n];
            final String[] d256T = new String[n];
            final String[] dblT = new String[n];
            final String[] defA = new String[n];
            final String[] defB = new String[n];
            final String[] defC = new String[n];
            final String[] defD = new String[n];
            final String[] defE = new String[n];
            final String[] defF = new String[n];
            final String[] defG = new String[n];
            final String[] defH = new String[n];
            final String[] defJ = new String[n];
            final String[] defL = new String[n];
            final String[] nValT = new String[n];
            final boolean[] nValNull = new boolean[n];
            final String[] pValT = new String[n];
            final boolean[] pValNull = new boolean[n];
            final boolean[] noNull = new boolean[n];
            final long[] k = new long[n];
            for (int r = 0; r < n; r++) {
                final long x = r + 1L;
                k[r] = x % 17;
                xT[r] = Long.toString(x);
                tsT[r] = formatTs(x);
                dtT[r] = formatDate(x);
                nsT[r] = formatTsNs(1_000L * x + 7L);
                d128T[r] = BigDecimal.valueOf(x - 15L).setScale(3, RoundingMode.UNNECESSARY).toPlainString();
                d256T[r] = BigDecimal.valueOf(x + 101L).setScale(8, RoundingMode.UNNECESSARY).toPlainString();
                dblT[r] = formatDouble(x + 5.0);
                defA[r] = Long.toString(x * 3L + 11L);
                defB[r] = formatDouble(x + 2.0);
                defC[r] = x % 3 == 0 ? "null" : formatDouble(x + 9.0);
                defD[r] = formatDate(x + 2L);
                defE[r] = formatTsNs(x * 1_000L);
                defF[r] = formatTs((1_000L * x + 7L) / 1_000L);
                defG[r] = formatTsNs(x * 1_000_000L);
                defH[r] = formatTsNs(x + 2L);
                defJ[r] = BigDecimal.valueOf(x * 7L).setScale(8, RoundingMode.UNNECESSARY).toPlainString();
                defL[r] = BigDecimal.valueOf(x * 5L).setScale(3, RoundingMode.UNNECESSARY).toPlainString();
                nValNull[r] = x % 5 == 0;
                nValT[r] = nValNull[r] ? "" : BigDecimal.valueOf(x / 2L).setScale(3, RoundingMode.UNNECESSARY).toPlainString();
                pValNull[r] = x % 3 == 0;
                pValT[r] = pValNull[r] ? "" : BigDecimal.valueOf(x * 9L).setScale(8, RoundingMode.UNNECESSARY).toPlainString();
            }
            final String calls = "lag(x,2,x*3+11) OVER w a, lag(dbl,2,i) OVER w b, lead(dbl,2,txt) OVER w c,"
                    + " lag(dt,2,i) OVER w d, lead(ns,2,ts) OVER w e, lag(ts,2,ns) OVER w f,"
                    + " lag(ns,2,dt) OVER w g, lag(ns,2,i) OVER w h, lag(d256,2,(x*7)::DECIMAL(69,8)) OVER w j,"
                    + " lead(d128,2,(x*5)::DECIMAL(28,3)) OVER w l, lag(d128,1,NULL) OVER w m,"
                    + " first_value(CASE WHEN x%5=0 THEN NULL ELSE (x/2)::DECIMAL(28,3) END) OVER w n,"
                    + " nth_value(CASE WHEN x%3=0 THEN NULL ELSE (x*9)::DECIMAL(69,8) END,2) OVER w p";
            for (String order : new String[]{"ts", "x DESC"}) {
                final boolean desc = order.equals("x DESC");
                final int[][] parts = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> desc ? Integer.compare(b, a) : Integer.compare(a, b));
                final String expected = buildTable("x\ta\tb\tc\td\te\tf\tg\th\tj\tl\tm\tn\tp", n,
                        xT,
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, xT, defA),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, dblT, defB),
                        RefWindow.lagLeadPerRowDefault(n, parts, true, 2, false, noNull, dblT, defC),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, dtT, defD),
                        RefWindow.lagLeadPerRowDefault(n, parts, true, 2, false, noNull, nsT, defE),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, tsT, defF),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, nsT, defG),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, nsT, defH),
                        RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, noNull, d256T, defJ),
                        RefWindow.lagLeadPerRowDefault(n, parts, true, 2, false, noNull, d128T, defL),
                        RefWindow.lagLead(n, parts, false, 1, false, noNull, d128T, ""),
                        RefWindow.firstValue(n, parts, RefWindow.Frame.running(), null, false, nValNull, nValT, ""),
                        RefWindow.nthValue(n, parts, RefWindow.Frame.running(), null, 2, false, pValNull, pValT, ""));
                assertBatchExact("SELECT x," + calls + " FROM winarg WINDOW w AS (PARTITION BY k ORDER BY "
                        + order + " ROWS UNBOUNDED PRECEDING) ORDER BY x", expected);
                for (String function : new String[]{"lag", "lead"}) {
                    // Offset zero always reads this row. LIMIT zero never reads a missing neighbor's default.
                    final String select = "SELECT x," + function + "(dbl,";
                    final String window = ",'unused') OVER (ORDER BY " + order + ") v FROM winarg LIMIT ";
                    assertBatch(select + "0" + window + "4", """
                            x\tv
                            1\t6.0
                            2\t7.0
                            3\t8.0
                            4\t9.0
                            """, null);
                    assertBatch(select + "1" + window + "0", "x\tv\n", null);
                }
            }
        });
    }

    @Test
    public void testWindowKernelCellErrorsFailLikeLegacy() throws Exception {
        // an argument or a partition key that fails at a row fails the window; a streamed window
        // delivers the rows before the failing one first, and a lag() default fails only on the rows that read it
        assertMemoryLeak(() -> {
            createWindowKernelTable(20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN id = 500 THEN 'y' ELSE '1' END::INT";
            final String[][] failures = {
                    {"SELECT lag(" + failsAt1000 + ") OVER (ORDER BY ts) FROM wk", "x"},
                    {"SELECT row_number() OVER (PARTITION BY " + failsAt1000 + " ORDER BY ts) FROM wk", "x"},
                    {"SELECT first_value(" + failsAt1000 + ") OVER (PARTITION BY k ORDER BY ts), lag(" + failsAt500 + ") OVER (ORDER BY ts) FROM wk", "y"},
                    {"SELECT lead(" + failsAt1000 + ") OVER (ORDER BY g) FROM wk", "x"},
                    {"SELECT rank() OVER (PARTITION BY " + failsAt500 + " ORDER BY g) FROM wk", "y"},
                    {"SELECT lag(v, 2, " + failsAt1000 + "::LONG) OVER (PARTITION BY id ORDER BY ts) FROM wk", "x"},
                    {"SELECT lead(v, 1, " + failsAt500 + "::LONG) OVER (PARTITION BY id ORDER BY g) FROM wk", "y"}
            };
            for (String[] failure : failures) {
                TestUtils.assertContains(failure[0], batchFailureWithPosition(failure[0]), "inconvertible value: " + failure[1] + " [CHAR -> INT]");
            }
            // a default nothing reads fails nothing: every row after row 1 has a previous row
            final RefTable wk = loadTable("SELECT id, g, v, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] g = wk.longs("g");
            final String[] idT = wk.text("id");
            final String[] vT = wk.text("v");
            final boolean[] vNull = wk.nulls("v");
            final int m = n - 1;
            final String[] subId = new String[m];
            final String[] subV = new String[m];
            final boolean[] subVNull = new boolean[m];
            for (int r = 0, out = 0; r < n; r++) {
                if (id[r] != 1_000) {
                    subId[out] = idT[r];
                    subV[out] = vT[r];
                    subVNull[out] = vNull[r];
                    out++;
                }
            }
            assertBatchExact("SELECT id, lag(v, 1, " + failsAt1000 + "::LONG) OVER (ORDER BY ts) l FROM wk WHERE id > 1_000 OR id < 1_000",
                    buildTable("id\tl", m, subId, RefWindow.lagLead(m, RefWindow.partition(m, null), false, 1, false, subVNull, subV, "1")));
            // a streamed window delivers the rows before the failing one
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, lag(" + failsAt1000 + ") OVER (ORDER BY ts) l FROM wk");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rows = 0;
                try {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++rows, cursor.getRecord().getLong(0));
                    }
                    Assert.fail();
                } catch (CairoException | ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                }
                Assert.assertEquals(999, rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // the window runs again after a failure
            final int[][] pG = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(g[a], g[b]));
            assertBatchExact("SELECT id, lag(v) OVER (ORDER BY ts) l, rank() OVER (ORDER BY g) r FROM wk",
                    buildTable("id\tl\tr", n,
                            idT,
                            RefWindow.lagLead(n, RefWindow.partition(n, null), false, 1, false, vNull, vT, "null"),
                            RefWindow.rank(n, pG, (a, b) -> Long.compare(g[a], g[b]))));
        });
    }

    @Test
    public void testWindowKernelComputedSymbolDictionarySurvivesBatchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE symwin AS (
                        SELECT x id, x::TIMESTAMP ts, CASE WHEN x % 29 = 0 THEN NULL::STRING ELSE concat('key-', x)::STRING END s
                        FROM long_sequence(5200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String over : new String[]{"lag(s::SYMBOL) OVER (ORDER BY ts)", "lead(s::SYMBOL) OVER (ORDER BY id DESC)"}) {
                    final String sql = "SELECT id," + over + " previous FROM symwin";
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                        for (int attempt = 0; attempt < 2; attempt++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final SymbolTable held = cursor.newSymbolTable(1);
                                try {
                                    final Record record = cursor.getRecord();
                                    int rows = 0;
                                    while (cursor.hasNext()) {
                                        final long preceding = record.getLong(0) - 1;
                                        final String expected = preceding == 0 || preceding % 29 == 0 ? null : "key-" + preceding;
                                        final int key = record.getInt(1);
                                        TestUtils.assertEquals(expected, record.getSymA(1));
                                        TestUtils.assertEquals(expected, held.valueOf(key));
                                        TestUtils.assertEquals(expected, cursor.getSymbolTable(1).valueBOf(key));
                                        rows++;
                                    }
                                    Assert.assertEquals(5200, rows);
                                } finally {
                                    Misc.freeIfCloseable(held);
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowKernelContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, g, s, y, v, d, nn, e128, ts FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final String[] idT = wk.text("id");
            final long[] k = wk.longs("k");
            final String[] kT = wk.text("k");
            final long[] g = wk.longs("g");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final String[] y = wk.text("y");
            final boolean[] yNull = wk.nulls("y");
            final long[] v = wk.longs("v");
            final String[] vT = wk.text("v");
            final boolean[] vNull = wk.nulls("v");
            final double[] d = wk.doubles("d");
            final String[] dT = wk.text("d");
            final boolean[] dNull = wk.nulls("d");
            final String[] nnT = wk.text("nn");
            final boolean[] nnNull = wk.nulls("nn");
            final String[] e128T = wk.text("e128");
            final boolean[] e128Null = wk.nulls("e128");
            final long[] ts = wk.longs("ts");
            final int[][] all = RefWindow.partition(n, null);
            final int[][] byK = RefWindow.partition(n, r -> k[r]);

            bindVariableService.clear();
            bindVariableService.setLong(0, 3);

            // 1. subquery with outer filter on rank
            {
                final int[][] pG = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(g[a], g[b]));
                final String[] rk = RefWindow.rank(n, pG, (a, b) -> Long.compare(g[a], g[b]));
                final String[] lagV = RefWindow.lagLead(n, byK, false, 1, false, vNull, vT, "null");
                final StringBuilder sb = new StringBuilder("id\tr\tl\n");
                for (int r = 0; r < n; r++) {
                    if (Long.parseLong(rk[r]) > 2_000) {
                        sb.append(idT[r]).append('\t').append(rk[r]).append('\t').append(lagV[r]).append('\n');
                    }
                }
                assertBatchExact("SELECT * FROM (SELECT id, rank() OVER (ORDER BY g) r, lag(v) OVER (PARTITION BY k ORDER BY ts) l FROM wk) WHERE r > 2_000", sb.toString());
            }
            // 2. CTE with outer filter on dense_rank = 1
            {
                final int[][] pKGDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[b], g[a]));
                final String[] dr = RefWindow.denseRank(n, pKGDesc, (a, b) -> Long.compare(g[b], g[a]));
                final StringBuilder sb = new StringBuilder("id\tk\tdr\n");
                for (int r = 0; r < n; r++) {
                    if ("1".equals(dr[r])) {
                        sb.append(idT[r]).append('\t').append(kT[r]).append("\t1\n");
                    }
                }
                assertBatchExact("WITH w AS (SELECT id, k, dense_rank() OVER (PARTITION BY k ORDER BY g DESC) dr FROM wk) SELECT * FROM w WHERE dr = 1", sb.toString());
            }
            // 3. ORDER BY rn DESC LIMIT 10
            {
                final StringBuilder sb = new StringBuilder("id\trn\n");
                for (int i = n; i > n - 10; i--) {
                    sb.append(i).append('\t').append(i).append('\n');
                }
                assertBatchExact("SELECT id, row_number() OVER (ORDER BY ts) rn FROM wk ORDER BY rn DESC LIMIT 10", sb.toString());
            }
            // 4. negative LIMIT -7
            {
                final int[][] pGId = RefWindow.partitionAndSort(n, null, (a, b) -> {
                    final int c = Long.compare(g[a], g[b]);
                    return c != 0 ? c : Long.compare(id[a], id[b]);
                });
                final String[] ld = RefWindow.lagLead(n, pGId, true, 2, false, dNull, dT, "null");
                final int[] tail7 = new int[7];
                for (int i = 0; i < 7; i++) {
                    tail7[i] = n - 7 + i;
                }
                assertBatchExact("SELECT id, lead(d, 2) OVER (ORDER BY g, id) ld FROM wk LIMIT -7", buildTableOrdered("id\tld", tail7, idT, ld));
            }
            // 5. WHERE s = 'a' AND id > $1 ($1 = 3)
            {
                final IntList filt = new IntList();
                for (int r = 0; r < n; r++) {
                    if (!sNull[r] && "a".equals(s[r]) && id[r] > 3) {
                        filt.add(r);
                    }
                }
                final int m = filt.size();
                final String[] subId = new String[m];
                final String[] subV = new String[m];
                final boolean[] subVNull = new boolean[m];
                for (int i = 0; i < m; i++) {
                    final int r = filt.getQuick(i);
                    subId[i] = idT[r];
                    subV[i] = vT[r];
                    subVNull[i] = vNull[r];
                }
                assertBatchExact("SELECT id, first_value(v) OVER (PARTITION BY s ORDER BY ts ROWS 2 PRECEDING) f FROM wk WHERE s = 'a' AND id > $1",
                        buildTable("id\tf", m, subId, RefWindow.firstValue(m, RefWindow.partition(m, null), RefWindow.Frame.rows(-2, 0), null, false, subVNull, subV, "null")));
            }
            // 6. UNION ALL of two ntile queries
            {
                final int n1 = 99;
                final double[] d1 = Arrays.copyOf(d, n1);
                final String[] s1 = Arrays.copyOf(s, n1);
                final boolean[] s1Null = Arrays.copyOf(sNull, n1);
                final int[][] p1 = RefWindow.partitionAndSort(n1, r -> s1Null[r] ? null : s1[r], (a, b) -> RefWindow.cmpDouble(d1[a], d1[b], true));
                final String[] nt1 = RefWindow.ntile(n1, p1, 3);
                final int n2 = 10;
                final long[] v2 = new long[n2];
                final String[] id2 = new String[n2];
                for (int i = 0; i < n2; i++) {
                    final int r = 4_990 + i;
                    v2[i] = v[r];
                    id2[i] = idT[r];
                }
                final int[][] p2 = RefWindow.partitionAndSort(n2, null, (a, b) -> RefWindow.cmpLong(v2[a], v2[b], true));
                final String[] nt2 = RefWindow.ntile(n2, p2, 5);
                final StringBuilder sb = new StringBuilder("id\tn\n");
                for (int i = 0; i < n1; i++) {
                    sb.append(idT[i]).append('\t').append(nt1[i]).append('\n');
                }
                for (int i = 0; i < n2; i++) {
                    sb.append(id2[i]).append('\t').append(nt2[i]).append('\n');
                }
                assertBatchExact("SELECT id, ntile(3) OVER (PARTITION BY s ORDER BY d) n FROM wk WHERE id < 100 UNION ALL SELECT id, ntile(5) OVER (ORDER BY v) FROM wk WHERE id > 4_990", sb.toString());
            }
            // 7. JOIN with windowed row_number < 3
            {
                final String[] rn = RefWindow.rowNumber(n, byK);
                final StringBuilder sb = new StringBuilder("id\trn\tv\n");
                for (int r = 0; r < n; r++) {
                    if (Long.parseLong(rn[r]) < 3) {
                        sb.append(idT[r]).append('\t').append(rn[r]).append('\t').append(vT[r]).append('\n');
                    }
                }
                assertBatchExact("SELECT a.id, a.rn, b.v FROM (SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM wk) a JOIN wk b ON a.id = b.id WHERE a.rn < 3", sb.toString());
            }
            // 8. GROUP BY over windowed row_number
            {
                final long[] cntK = new long[7];
                for (int r = 0; r < n; r++) {
                    cntK[(int) k[r]]++;
                }
                final StringBuilder sb = new StringBuilder("k\tm\tc\n");
                for (int ki = 0; ki < 7; ki++) {
                    sb.append(ki).append('\t').append(cntK[ki]).append('\t').append(cntK[ki]).append('\n');
                }
                assertBatchExact("SELECT k, max(rn) m, count() c FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM wk) ORDER BY k", sb.toString());
            }
            // 9. cume_dist + percent_rank with WHERE id % 3 = 0
            {
                final IntList mod3 = new IntList();
                for (int r = 0; r < n; r++) {
                    if (id[r] % 3 == 0) {
                        mod3.add(r);
                    }
                }
                final int m = mod3.size();
                final long[] subK = new long[m];
                final long[] subG = new long[m];
                final String[] subId = new String[m];
                for (int i = 0; i < m; i++) {
                    final int r = mod3.getQuick(i);
                    subK[i] = k[r];
                    subG[i] = g[r];
                    subId[i] = idT[r];
                }
                final int[][] pG = RefWindow.partitionAndSort(m, null, (a, b) -> Long.compare(subG[a], subG[b]));
                final int[][] pKG = RefWindow.partitionAndSort(m, r -> subK[r], (a, b) -> Long.compare(subG[a], subG[b]));
                assertBatchExact("SELECT id, cume_dist() OVER (ORDER BY g) c, percent_rank() OVER (PARTITION BY k ORDER BY g) p FROM wk WHERE id % 3 = 0",
                        buildTable("id\tc\tp", m, subId,
                                RefWindow.cumeDist(m, pG, (a, b) -> Long.compare(subG[a], subG[b])),
                                RefWindow.percentRank(m, pKG, (a, b) -> Long.compare(subG[a], subG[b]))));
            }
            // 10. lag(y) + lead(y, 2) IGNORE NULLS (lead over sorted ORDER BY mirrors to lag over reversed ORDER BY)
            {
                final int[][] pGDesc = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(g[b], g[a]));
                assertBatchExact("SELECT id, lag(y) OVER (PARTITION BY k ORDER BY ts) ly, lead(y, 2) IGNORE NULLS OVER (ORDER BY g) ny FROM wk",
                        buildTable("id\tly\tny", n, idT,
                                RefWindow.lagLead(n, byK, false, 1, false, yNull, y, ""),
                                RefWindow.lagLead(n, pGDesc, false, 2, true, yNull, y, "")));
            }
            // 11. last_value(nn) + nth_value(e128, 5)
            assertBatchExact("SELECT id, last_value(nn) OVER (PARTITION BY k) l, nth_value(e128, 5) OVER (ORDER BY ts ROWS BETWEEN 9 PRECEDING AND 3 FOLLOWING) n FROM wk",
                    buildTable("id\tl\tn", n, idT,
                            RefWindow.lastValue(n, byK, RefWindow.Frame.whole(), null, false, nnNull, nnT, ""),
                            RefWindow.nthValue(n, all, RefWindow.Frame.rows(-9, 3), null, 5, false, e128Null, e128T, "")));
            // 12. backward scan delivers ORDER BY ts DESC for WINDOW w and outer ORDER BY ts DESC
            {
                final int[][] pKTsDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[b], ts[a]));
                final String[] cCol = RefWindow.lastValue(n, pKTsDesc, RefWindow.Frame.running(), null, false, vNull, vT, "null");
                final String[] rnCol = RefWindow.rowNumber(n, pKTsDesc);
                final int[] descOrder = new int[n];
                for (int i = 0; i < n; i++) {
                    descOrder[i] = n - 1 - i;
                }
                final String sql12 = "SELECT id, last_value(v) OVER w c, row_number() OVER w rn FROM wk WINDOW w AS (PARTITION BY k ORDER BY ts DESC) ORDER BY ts DESC";
                final String actual12 = printBatch(sql12);
                final String expected12 = buildTableOrdered("id\tc\trn", descOrder, idT, cCol, rnCol);
                TestUtils.assertEquals(sortedRows(expected12), sortedRows(actual12));
                final String[] lines12 = actual12.split("\n");
                long prevTs = Long.MAX_VALUE;
                for (int i = 1; i < lines12.length; i++) {
                    final int rowId = Integer.parseInt(lines12[i].substring(0, lines12[i].indexOf('\t')));
                    final long curTs = ts[rowId - 1];
                    Assert.assertTrue(curTs <= prevTs);
                    prevTs = curTs;
                }
            }
            // 13. a call of the current row alone goes with any order, and row_number() OVER () with that of the table
            {
                final IntList mod3 = new IntList();
                for (int r = 0; r < n; r++) {
                    if (id[r] % 3 == 0) {
                        mod3.add(r);
                    }
                }
                final int m = mod3.size();
                final StringBuilder sb = new StringBuilder("id\tc\trn\n");
                for (int i = m - 1; i >= 0; i--) {
                    final int r = mod3.getQuick(i);
                    sb.append(idT[r]).append('\t').append(vT[r]).append('\t').append(i + 1).append('\n');
                }
                assertBatchExact("SELECT id, last_value(v) OVER (ORDER BY ts DESC ROWS BETWEEN CURRENT ROW AND CURRENT ROW) c, row_number() OVER () rn FROM wk WHERE id % 3 = 0 ORDER BY ts DESC",
                        sb.toString());
            }
            // 14. empty filter
            assertBatchExact("SELECT id, row_number() OVER () rn, rank() OVER () r, cume_dist() OVER () c, ntile(7) OVER () n FROM wk WHERE id < 0",
                    "id\trn\tr\tc\tn\n");
            // the empty table and a single row
            execute("CREATE TABLE wk_one AS (SELECT * FROM wk WHERE id = 1) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE wk_none AS (SELECT * FROM wk WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            final String oneNoneTpl = "SELECT id, row_number() OVER (ORDER BY ts) a, rank() OVER (ORDER BY g) b, percent_rank() OVER () c, "
                    + "cume_dist() OVER (ORDER BY g) d, ntile(3) OVER (ORDER BY g) e, lag(v, 1, -1) OVER (ORDER BY ts) f, lead(d) OVER (ORDER BY g) h, "
                    + "first_value(v) OVER (ORDER BY ts ROWS 3 PRECEDING) i, last_value(d) OVER () j, nth_value(v, 1) OVER (ORDER BY g) l FROM ";
            assertBatchExact(oneNoneTpl + "wk_one",
                    "id\ta\tb\tc\td\te\tf\th\ti\tj\tl\n"
                            + idT[0] + "\t1\t1\t0.0\t1.0\t1\t-1\tnull\t" + vT[0] + "\t" + dT[0] + "\t" + vT[0] + "\n");
            assertBatchExact(oneNoneTpl + "wk_none", "id\ta\tb\tc\td\te\tf\th\ti\tj\tl\n");
        });
    }

    @Test
    public void testWindowKernelFamiliesRunOnKernelsAndMatchLegacy() throws Exception {
        // every routed family over every window shape and argument type it reads runs on batch window kernels
        // and matches the independent reference model; the shapes where legacy returned wrong rows have their own test
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final RefTable wk = loadTable("SELECT id, k, g, s, y, v, i, d, f, m, n, nn, e8, e16, e32, e64, e128, e256, ts FROM wk");
            final int n = wk.rowCount;
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final String[] s = wk.text("s");
            final boolean[] sNull = wk.nulls("s");
            final double[] d = wk.doubles("d");
            final long[] ts = wk.longs("ts");
            final String[] d2T = new String[n];
            final boolean[] d2Null = new boolean[n];
            for (int r = 0; r < n; r++) {
                final double v2 = d[r] * 2.0;
                d2Null[r] = !Numbers.isFinite(v2);
                d2T[r] = formatDouble(v2);
            }
            final String[] windows = {
                    "", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY s ORDER BY g",
                    "PARTITION BY s, k % 3 ORDER BY d DESC", "ORDER BY ts DESC", "PARTITION BY y ORDER BY ts DESC"
            };
            final String[] types = {"v", "i", "d", "f", "m", "n", "nn", "e8", "e16", "e32", "e64", "e128", "e256"};
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING", "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 10_000 PRECEDING AND 5_000 FOLLOWING"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            for (String window : windows) {
                final boolean isPartitioned = window.startsWith("PARTITION");
                final boolean isOrdered = window.contains("ORDER BY");
                final boolean isSorted = isOrdered && !window.endsWith("ORDER BY ts");
                final int[][] parts = partitionAndSortWk(wk, window);
                final int[][] partsRev = isSorted ? partitionAndSortWkReversed(wk, window) : null;
                final IntBinaryOperator peerCmp = switch (window) {
                    case "", "PARTITION BY k" -> (a, b) -> 0;
                    case "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY ts DESC",
                         "PARTITION BY y ORDER BY ts DESC" -> (a, b) -> Long.compare(ts[a], ts[b]);
                    case "ORDER BY g, id DESC" -> (a, b) -> a == b ? 0 : 1;
                    case "PARTITION BY s ORDER BY g" -> (a, b) -> Long.compare(g[a], g[b]);
                    case "PARTITION BY s, k % 3 ORDER BY d DESC" ->
                            (a, b) -> RefWindow.peerDouble(d[a], d[b], false) ? 0 : 1;
                    default -> throw new IllegalArgumentException(window);
                };
                final StringSink calls = new StringSink();
                calls.put("row_number() OVER (").put(window).put(") rn, rank() OVER (").put(window).put(") r, dense_rank() OVER (").put(window)
                        .put(") dr, percent_rank() OVER (").put(window).put(") pr, cume_dist() OVER (").put(window).put(") cd, ntile(1) OVER (")
                        .put(window).put(") n1, ntile(4) OVER (").put(window).put(") n4, ntile(10_000) OVER (").put(window).put(") nm");
                assertBatchExact("SELECT id, " + calls + " FROM wk", buildTable("id\trn\tr\tdr\tpr\tcd\tn1\tn4\tnm", n,
                        wk.text("id"),
                        RefWindow.rowNumber(n, parts),
                        RefWindow.rank(n, parts, peerCmp),
                        RefWindow.denseRank(n, parts, peerCmp),
                        RefWindow.percentRank(n, parts, peerCmp),
                        RefWindow.cumeDist(n, parts, peerCmp),
                        RefWindow.ntile(n, parts, 1),
                        RefWindow.ntile(n, parts, 4),
                        RefWindow.ntile(n, parts, 10_000)));
                calls.clear();
                final StringBuilder lagHeader = new StringBuilder("id");
                final List<String[]> lagCols = new ArrayList<>();
                lagCols.add(wk.text("id"));
                for (String type : types) {
                    final String[] colT = wk.text(type);
                    final boolean[] colNull = wk.nulls(type);
                    final String nullVal = wkNullString(type);
                    for (String name : new String[]{"lag", "lead"}) {
                        final boolean isLead = name.equals("lead");
                        final int[][] offsetParts = isLead && isSorted ? partsRev : parts;
                        final boolean effLead = isLead && !isSorted;
                        calls.put(name).put('(').put(type).put(") OVER (").put(window).put(") ").put(name).put('_').put(type).put("_1, ");
                        calls.put(name).put('(').put(type).put(", 3, ").put(type).put(") OVER (").put(window).put(") ").put(name).put('_').put(type).put("_3, ");
                        calls.put(name).put('(').put(type).put(", 0) OVER (").put(window).put(") ").put(name).put('_').put(type).put("_0, ");
                        calls.put(name).put('(').put(type).put(", 2) IGNORE NULLS OVER (").put(window).put(") ").put(name).put('_').put(type).put("_i, ");
                        lagHeader.append('\t').append(name).append('_').append(type).append("_1")
                                .append('\t').append(name).append('_').append(type).append("_3")
                                .append('\t').append(name).append('_').append(type).append("_0")
                                .append('\t').append(name).append('_').append(type).append("_i");
                        lagCols.add(RefWindow.lagLead(n, offsetParts, effLead, 1, false, colNull, colT, nullVal));
                        lagCols.add(RefWindow.lagLeadPerRowDefault(n, offsetParts, effLead, 3, false, colNull, colT, colT));
                        lagCols.add(colT);
                        lagCols.add(RefWindow.lagLead(n, offsetParts, effLead, 2, true, colNull, colT, nullVal));
                    }
                }
                calls.put("lag(v, 2, id) OVER (").put(window).put(") lag_id, lead(d, 1, -1.5) IGNORE NULLS OVER (").put(window).put(") lead_c, ");
                calls.put("lag(nn, 1, '2000-01-01'::TIMESTAMP) OVER (").put(window).put(") lag_nn, lead(y) OVER (").put(window).put(") lead_y, ");
                calls.put("lag(y, 2) IGNORE NULLS OVER (").put(window).put(") lag_y, lag(d * 2, 4_000) OVER (").put(window).put(") lag_far");
                lagHeader.append("\tlag_id\tlead_c\tlag_nn\tlead_y\tlag_y\tlag_far");
                final int[][] leadParts = isSorted ? partsRev : parts;
                lagCols.add(RefWindow.lagLeadPerRowDefault(n, parts, false, 2, false, wk.nulls("v"), wk.text("v"), wk.text("id")));
                lagCols.add(RefWindow.lagLead(n, leadParts, !isSorted, 1, true, wk.nulls("d"), wk.text("d"), "-1.5"));
                lagCols.add(RefWindow.lagLead(n, parts, false, 1, false, wk.nulls("nn"), wk.text("nn"), "2000-01-01T00:00:00.000000000Z"));
                lagCols.add(RefWindow.lagLead(n, leadParts, !isSorted, 1, false, wk.nulls("y"), wk.text("y"), ""));
                lagCols.add(RefWindow.lagLead(n, parts, false, 2, true, wk.nulls("y"), wk.text("y"), ""));
                lagCols.add(RefWindow.lagLead(n, parts, false, 4_000, false, d2Null, d2T, "null"));
                assertBatchExact("SELECT id, " + calls + " FROM wk", buildTable(lagHeader.toString(), n, lagCols.toArray(new String[0][])));
                for (String frame : rows) {
                    if (frame.isEmpty() && isOrdered && !window.endsWith("ORDER BY ts")) {
                        assertBatchExact("SELECT id, first_value(v) OVER (" + window + ") f FROM wk",
                                buildTable("id\tf", n, wk.text("id"),
                                        RefWindow.firstValue(n, parts, RefWindow.Frame.running(), null, false, wk.nulls("v"), wk.text("v"), "null")));
                        continue;
                    }
                    assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, frame, types);
                }
                if (isPartitioned) {
                    assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", types);
                }
                if (window.endsWith("ORDER BY ts")) {
                    for (String frame : ranges) {
                        assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, frame, types);
                    }
                    if (isPartitioned) {
                        assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", types);
                    }
                }
                if (!isOrdered) {
                    assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", types);
                    assertBatchWindowKernelValueCalls(wk, parts, partsRev, window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", types);
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                final int[][] pTs = RefWindow.partition(n, null);
                final int[][] pKTs = RefWindow.partition(n, r -> k[r]);
                final int[][] pSTs = RefWindow.partition(n, r -> sNull[r] ? null : s[r]);
                final String smallSql = "SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn, rank() OVER (ORDER BY ts) r, "
                        + "lag(v, 3, -1) OVER (PARTITION BY k ORDER BY ts) l, lag(d) IGNORE NULLS OVER (ORDER BY ts) li, "
                        + "first_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS 4 PRECEDING) f, "
                        + "last_value(d) OVER (PARTITION BY s ORDER BY ts RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING) la, "
                        + "nth_value(v, 3) OVER (ORDER BY ts ROWS BETWEEN 7 PRECEDING AND CURRENT ROW) nv FROM wk";
                assertBatchExact(smallSql, buildTable("id\trn\tr\tl\tli\tf\tla\tnv", n,
                        wk.text("id"),
                        RefWindow.rowNumber(n, pKTs),
                        RefWindow.rank(n, pTs, (a, b) -> Long.compare(ts[a], ts[b])),
                        RefWindow.lagLead(n, pKTs, false, 3, false, wk.nulls("v"), wk.text("v"), "-1"),
                        RefWindow.lagLead(n, pTs, false, 1, true, wk.nulls("d"), wk.text("d"), "null"),
                        RefWindow.firstValue(n, pKTs, RefWindow.Frame.rows(-4, 0), null, true, wk.nulls("v"), wk.text("v"), "null"),
                        RefWindow.lastValue(n, pSTs, RefWindow.Frame.timeRange(-6_000_000L, -2_000_000L, false), ts, false, wk.nulls("d"), wk.text("d"), "null"),
                        RefWindow.nthValue(n, pTs, RefWindow.Frame.rows(-7, 0), null, 3, false, wk.nulls("v"), wk.text("v"), "null")));
                Assert.assertEquals(smallSql, 0, windowKernelCachedWindows(smallSql, QueryEngine.BATCH));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowKernelFollowingReadsPreparedWalArgumentsAndKeys() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wal_input AS (SELECT x,x::TIMESTAMP ts,(x%7)::INT k,"
                    + "CASE WHEN x%11=0 THEN NULL ELSE (x+7)::DOUBLE END v FROM long_sequence(4103)) TIMESTAMP(ts)");
            final int n = 4103;
            final String[] xT = new String[n];
            final long[] k = new long[n];
            final double[] v = new double[n];
            final boolean[] vNull = new boolean[n];
            for (int r = 0; r < n; r++) {
                final int x = r + 1;
                xT[r] = Integer.toString(x);
                k[r] = x % 7;
                vNull[r] = x % 11 == 0;
                v[r] = vNull[r] ? Double.NaN : (double) (x + 7);
            }
            final String wait = "x <> 2049 OR wait_wal_table('waiting')";
            for (String order : new String[]{"ts", "x DESC"}) {
                final boolean desc = order.equals("x DESC");
                final int[][] parts = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> desc ? Integer.compare(b, a) : Integer.compare(a, b));
                final String expected = buildTable("x\ta\tn", n,
                        xT,
                        RefWindow.avgDouble(n, parts, RefWindow.Frame.rows(-1, 2), null, v),
                        RefWindow.countCol(n, parts, RefWindow.Frame.rows(-1, 2), null, vNull));
                for (boolean waitOnKey : new boolean[]{false, true}) {
                    final String key = waitOnKey ? "CASE WHEN $ready THEN k END" : "k";
                    final String value = waitOnKey ? "v" : "CASE WHEN $ready THEN v END";
                    final String sql = "SELECT x,avg(" + value + ") OVER w a,count(" + value + ") OVER w n FROM wal_input"
                            + " WINDOW w AS (PARTITION BY " + key + " ORDER BY " + order + " ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)";
                    final String waiting = sql.replace("$ready", wait);
                    execute("INSERT INTO waiting VALUES (1)");
                    final IntList batches = new IntList();
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(waiting, 1, pollFilterBatches(waiting, batches, actual));
                    TestUtils.assertEquals(waiting, expected, actual);
                    Assert.assertTrue(batches.size() > 1);
                    Assert.assertFalse(batches.toString(), batches.contains(1));
                }
            }
        });
    }

    @Test
    public void testWindowKernelIgnoreNullsSkipsNonFiniteDoubles() throws Exception {
        // IGNORE NULLS skips a DOUBLE that is not finite (doc 13); a stored DOUBLE is never
        // infinite, so the argument computes the infinities: +Infinity where x % 3 = 0, -Infinity where x % 3 = 2
        assertMemoryLeak(() -> {
            final String value = "CASE x % 3 WHEN 0 THEN x * 1e308 * 10 WHEN 1 THEN x::DOUBLE ELSE -x * 1e308 * 10 END";
            // ORDER BY x streams over long_sequence(7) (except lead()); ORDER BY ts caches over the x::TIMESTAMP cast
            for (String order : new String[]{"x", "ts"}) {
                final String rows = " FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(7)) TIMESTAMP(ts)";
                final String sql = "SELECT x, lag(" + value + ") IGNORE NULLS OVER (ORDER BY " + order + ") l, first_value(" + value
                        + ") IGNORE NULLS OVER (ORDER BY " + order + " ROWS 2 PRECEDING) f, last_value(" + value + ") IGNORE NULLS OVER (ORDER BY "
                        + order + " ROWS 2 PRECEDING) lv" + rows;
                assertBatch(sql, """
                        x\tl\tf\tlv
                        1\tnull\t1.0\t1.0
                        2\t1.0\t1.0\t1.0
                        3\t1.0\t1.0\t1.0
                        4\t1.0\t4.0\t4.0
                        5\t4.0\t4.0\t4.0
                        6\t4.0\t4.0\t4.0
                        7\t4.0\t7.0\t7.0
                        """, null);
                Assert.assertEquals(sql, order.equals("x") ? 0 : 1, windowKernelCachedWindows(sql, QueryEngine.BATCH));
                final String lead = "SELECT x, lead(" + value + ") IGNORE NULLS OVER (ORDER BY " + order + ") ld" + rows;
                assertBatch(lead, """
                        x\tld
                        1\t4.0
                        2\t4.0
                        3\t4.0
                        4\t7.0
                        5\t7.0
                        6\t7.0
                        7\tnull
                        """, null);
                // RESPECT NULLS passes the infinities on (formatted as null)
                assertBatch("SELECT x, lag(" + value + ") OVER (ORDER BY " + order + ") l, first_value(" + value + ") OVER (ORDER BY "
                        + order + " ROWS 1 PRECEDING) f" + rows, """
                        x\tl\tf
                        1\tnull\t1.0
                        2\t1.0\t1.0
                        3\tnull\tnull
                        4\tnull\tnull
                        5\t4.0\t4.0
                        6\tnull\tnull
                        7\tnull\tnull
                        """, null);
            }
        });
    }

    @Test
    public void testWindowKernelIndexedSymbolPeersAcrossBatchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE indexed_peers(ts TIMESTAMP,k INT,s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO indexed_peers SELECT x::TIMESTAMP,(x % 3)::INT,
                        CASE WHEN x <= 2400 THEN 'z' WHEN x <= 4700 THEN '単語' WHEN x <= 5400 THEN NULL
                             WHEN x <= 6000 THEN '' ELSE 'a' END FROM long_sequence(6509)
                    """);
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String order : new String[]{"s ASC", "s DESC", "s,ts"}) {
                    final boolean uniqueTimestamp = order.endsWith("ts");
                    final String sql = "SELECT k,s,rank() OVER (ORDER BY " + order + ") r,"
                            + "dense_rank() OVER (PARTITION BY k ORDER BY " + order + ") d "
                            + "FROM indexed_peers WHERE ts IN '1970-01-01' ORDER BY " + order;
                    Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int attempt = 0; attempt < 2; attempt++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                final String[] previous = new String[3];
                                final int[] dense = new int[3];
                                String last = null;
                                int rank = 0;
                                int row = 0;
                                while (cursor.hasNext()) {
                                    row++;
                                    final int key = record.getInt(0);
                                    final String symbol = Chars.toString(record.getSymA(1));
                                    if (rank == 0 || uniqueTimestamp || !Objects.equals(last, symbol)) {
                                        rank = row;
                                        last = symbol;
                                    }
                                    if (dense[key] == 0 || uniqueTimestamp || !Objects.equals(previous[key], symbol)) {
                                        dense[key]++;
                                        previous[key] = symbol;
                                    }
                                    Assert.assertEquals(rank, record.getLong(2));
                                    Assert.assertEquals(dense[key], record.getLong(3));
                                }
                                Assert.assertEquals(6509, row);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelLeadAtOffsetZeroStreams() throws Exception {
        // lead() at offset 0 reads the current row, so the kernel streams it, with either
        // NULLS clause and a default that it never reads
        assertMemoryLeak(() -> {
            createWindowKernelTable(3_000);
            final RefTable wk = loadTable("SELECT id, v, i, d, f, m, n, nn, y, e8, e16, e32, e64, e128, e256 FROM wk");
            final int n = wk.rowCount;
            final String[] types = {"v", "i", "d", "f", "m", "n", "nn", "y", "e8", "e16", "e32", "e64", "e128", "e256"};
            final StringBuilder header = new StringBuilder("id");
            final List<String[]> cols = new ArrayList<>();
            cols.add(wk.text("id"));
            for (String type : types) {
                header.append("\tl_").append(type).append("\tli_").append(type);
                cols.add(wk.text(type));
                cols.add(wk.text(type));
            }
            header.append("\tld\tlg");
            cols.add(wk.text("v"));
            cols.add(wk.text("v"));
            final String expected = buildTable(header.toString(), n, cols.toArray(new String[0][]));
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", ""}) {
                final StringSink calls = new StringSink();
                for (String type : types) {
                    calls.put(", lead(").put(type).put(", 0) OVER (").put(window).put(") l_").put(type);
                    calls.put(", lead(").put(type).put(", 0) IGNORE NULLS OVER (").put(window).put(") li_").put(type);
                }
                calls.put(", lead(v, 0, -1) OVER (").put(window).put(") ld, lag(v, 0) OVER (").put(window).put(") lg");
                final String sql = "SELECT id" + calls + " FROM wk";
                assertBatchExact(sql, expected);
                Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            }
            // page frames of one to seven rows end batches at every row
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                final String smallSql = "SELECT id, lead(y, 0) OVER (PARTITION BY k ORDER BY ts) ly, lead(e256, 0) OVER (ORDER BY ts) le FROM wk";
                assertBatchExact(smallSql, buildTable("id\tly\tle", n, wk.text("id"), wk.text("y"), wk.text("e256")));
                Assert.assertEquals(smallSql, 0, windowKernelCachedWindows(smallSql, QueryEngine.BATCH));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowKernelLiveViewKeepsItsWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)");
            drainWalQueue();
            final String sql = "SELECT ts, row_number() OVER (PARTITION BY g ORDER BY ts) rn, lag(x) OVER (PARTITION BY g ORDER BY ts) l, "
                    + "first_value(x) OVER (PARTITION BY g ORDER BY ts) f FROM base";
            final String liveViewSql = "SELECT ts, row_number() OVER w rn, lag(x) OVER w l, first_value(x) OVER w f FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            assertBatch(sql, """
                    ts\trn\tl\tf
                    1970-01-01T00:00:00.000001Z\t1\tnull\t10
                    1970-01-01T00:00:00.000002Z\t1\tnull\t20
                    1970-01-01T00:00:00.000003Z\t2\t10\t10
                    """, "ts");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                context.setQueryEngine(QueryEngine.BATCH);
                final byte[][] identities = new byte[3][];
                try (RecordCursorFactory first = engine.select(liveViewSql, context)) {
                    final var window = LiveViewCompiledPlan.of(first, 0).getWindowFactory();
                    Assert.assertNotNull(window.getBatchWindow());
                    final ObjList<WindowFunction> functions = window.getWindowFunctions();
                    Assert.assertEquals(3, functions.size());
                    for (int i = 0; i < functions.size(); i++) {
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertTrue(call.supportsCheckpointState());
                        Assert.assertEquals(1, call.checkpointStateFormatVersion());
                        identities[i] = call.checkpointFunctionIdentity().getEncoded();
                        Assert.assertTrue(identities[i].length > 0);
                    }
                    Assert.assertFalse(Arrays.equals(identities[0], identities[1]));
                    Assert.assertFalse(Arrays.equals(identities[0], identities[2]));
                    Assert.assertFalse(Arrays.equals(identities[1], identities[2]));
                }
                try (RecordCursorFactory second = engine.select(liveViewSql, context)) {
                    final var window = LiveViewCompiledPlan.of(second, 0).getWindowFactory();
                    Assert.assertNotNull(window.getBatchWindow());
                    final ObjList<WindowFunction> functions = window.getWindowFunctions();
                    Assert.assertEquals(3, functions.size());
                    for (int i = 0; i < functions.size(); i++) {
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertTrue(call.supportsCheckpointState());
                        Assert.assertEquals(1, call.checkpointStateFormatVersion());
                        Assert.assertArrayEquals(identities[i], call.checkpointFunctionIdentity().getEncoded());
                    }
                }
            }
        });
    }

    @Test
    public void testWindowKernelMissingOffsetDefaultReadsInPartitionOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txoffset AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    final String partition = keyed ? "PARTITION BY k " : "";
                    for (boolean lead : new boolean[]{false, true}) {
                        for (boolean descending : new boolean[]{false, true}) {
                            final String order = descending ? "x DESC" : "ts";
                            final String template = "SELECT x," + (lead ? "lead" : "lag")
                                    + "({txid_current()},1,{pg_catalog.txid_current()}) OVER (" + partition + "ORDER BY " + order
                                    + ") v FROM txoffset ORDER BY x";
                            assertBatchWindowValuesOncePerRow(template, null);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelParallelPartitionsMatchLegacy() throws Exception {
        // the drivers evaluate partitions of a materialized window's rows, each with kernels of its own, into the
        // window's result columns
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wk AS (SELECT x id, (x % 97)::INT k, (x % 5)::INT g, rnd_long() v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() END d, rnd_decimal(38, 5, 5) e128,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final RefTable wk = loadTable(compiler, context, "SELECT id, k, g, v, d, e128 FROM wk");
            final int n = wk.rowCount;
            final long[] id = wk.longs("id");
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final long[] v = wk.longs("v");
            final double[] d = wk.doubles("d");

            // Query 1: full table
            {
                final String sql1 = "SELECT id, rank() OVER (PARTITION BY k ORDER BY g) r, lead(v, 2, 0) OVER (PARTITION BY k ORDER BY g) l, "
                        + "cume_dist() OVER (PARTITION BY k ORDER BY d) c, ntile(3) OVER (PARTITION BY k) n FROM wk";
                final int[][] pKG = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[a], g[b]));
                final int[][] pKGDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(g[b], g[a]));
                final int[][] pKD = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> RefWindow.cmpDouble(d[a], d[b], true));
                final int[][] pK = RefWindow.partition(n, r -> k[r]);
                final String exp1 = buildTable("id\tr\tl\tc\tn", n,
                        wk.text("id"),
                        RefWindow.rank(n, pKG, (a, b) -> Long.compare(g[a], g[b])),
                        RefWindow.lagLead(n, pKGDesc, false, 2, false, wk.nulls("v"), wk.text("v"), "0"),
                        RefWindow.cumeDist(n, pKD, (a, b) -> RefWindow.peerDouble(d[a], d[b], false) ? 0 : 1),
                        RefWindow.ntile(n, pK, 3));
                TestUtils.assertEquals(sql1, exp1, printBatch(compiler, context, sql1));
                TestUtils.assertContains(sql1, explainBatch(compiler, context, sql1), "Cached Window");
            }
            // Query 2: filtered WHERE id % 3 > 0
            {
                final IntList mod3 = new IntList();
                for (int r = 0; r < n; r++) {
                    if (id[r] % 3 > 0) {
                        mod3.add(r);
                    }
                }
                final int m = mod3.size();
                final String[] mIdT = new String[m];
                final long[] mK = new long[m];
                final long[] mG = new long[m];
                final long[] mV = new long[m];
                final String[] mVT = new String[m];
                final boolean[] mVNull = new boolean[m];
                final double[] mD = new double[m];
                final String[] mDT = new String[m];
                final boolean[] mDNull = new boolean[m];
                final String[] mE128T = new String[m];
                final boolean[] mE128Null = new boolean[m];
                for (int i = 0; i < m; i++) {
                    final int r = mod3.getQuick(i);
                    mIdT[i] = wk.text("id")[r];
                    mK[i] = k[r];
                    mG[i] = g[r];
                    mV[i] = v[r];
                    mVT[i] = wk.text("v")[r];
                    mVNull[i] = wk.nulls("v")[r];
                    mD[i] = d[r];
                    mDT[i] = wk.text("d")[r];
                    mDNull[i] = wk.nulls("d")[r];
                    mE128T[i] = wk.text("e128")[r];
                    mE128Null[i] = wk.nulls("e128")[r];
                }
                final String sql2 = "SELECT id, first_value(d) IGNORE NULLS OVER (PARTITION BY k ORDER BY g ROWS BETWEEN 2 PRECEDING AND 4 FOLLOWING) f, "
                        + "last_value(e128) OVER (PARTITION BY k) la, nth_value(v, 3) OVER (PARTITION BY k ORDER BY d DESC) nv, "
                        + "percent_rank() OVER (PARTITION BY k ORDER BY v) p FROM wk WHERE id % 3 > 0";
                final int[][] pKG = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> Long.compare(mG[a], mG[b]));
                final int[][] pK = RefWindow.partition(m, r -> mK[r]);
                final int[][] pKDDesc = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> RefWindow.cmpDouble(mD[a], mD[b], false));
                final int[][] pKV = RefWindow.partitionAndSort(m, r -> mK[r], (a, b) -> RefWindow.cmpLong(mV[a], mV[b], true));
                final String exp2 = buildTable("id\tf\tla\tnv\tp", m,
                        mIdT,
                        RefWindow.firstValue(m, pKG, RefWindow.Frame.rows(-2, 4), null, true, mDNull, mDT, "null"),
                        RefWindow.lastValue(m, pK, RefWindow.Frame.whole(), null, false, mE128Null, mE128T, ""),
                        RefWindow.nthValue(m, pKDDesc, RefWindow.Frame.running(), null, 3, false, mVNull, mVT, "null"),
                        RefWindow.percentRank(m, pKV, (a, b) -> RefWindow.cmpLong(mV[a], mV[b], true)));
                TestUtils.assertEquals(sql2, exp2, printBatch(compiler, context, sql2));
                TestUtils.assertContains(sql2, explainBatch(compiler, context, sql2), "Cached Window");
            }
        });
    }

    @Test
    public void testWindowKernelPeersFollowLegacyComparators() throws Exception {
        // rank() and its family compare ORDER BY keys per QuestDB's peer rules: doubles/floats within 1e-10 and
        // non-finite values are peers on sorted, partitioned, and batch-streamed (BATCH_INPUT) windows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wp (id INT, p SYMBOL, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wp VALUES
                    (1, 'a', -0.0, -0.0, 0), (2, 'a', 0.0, 0.0, 1), (3, 'b', 0.75e-10, 0.75e-10, 2), (4, 'a', 1.5e-10, 1.5e-10, 3),
                    (5, 'b', 1.5e-10, 1.5e-10, 4), (6, 'a', NULL, NULL, 5), (7, 'a', 'Infinity', 'Infinity', 6),
                    (8, 'b', '-Infinity', '-Infinity', 7), (9, 'a', 1.0, 1.0, 8), (10, 'a', 1.00000000005, 1.00000000005, 9)""");
            final RefTable wp = loadTable("SELECT id, p, d, f FROM wp");
            final int n = wp.rowCount;
            final String[] idT = wp.text("id");
            final String[] p = wp.text("p");
            for (String key : new String[]{"d", "f"}) {
                final boolean isFloat = key.equals("f");
                final double[] vals = wp.doubles(key);
                final IntBinaryOperator ascCmp = (a, b) -> RefWindow.cmpDouble(vals[a], vals[b], true);
                final IntBinaryOperator descCmp = (a, b) -> RefWindow.cmpDouble(vals[a], vals[b], false);
                final IntBinaryOperator nearPeer = (a, b) -> (isFloat
                        ? RefWindow.peerFloat((float) vals[a], (float) vals[b], false)
                        : RefWindow.peerDouble(vals[a], vals[b], false)) ? 0 : 1;

                final int[][] pAsc = RefWindow.partitionAndSort(n, null, ascCmp);
                final int[][] pPAsc = RefWindow.partitionAndSort(n, r -> p[r], ascCmp);
                final int[][] pDesc = RefWindow.partitionAndSort(n, null, descCmp);
                final String ranks = "rank() OVER (ORDER BY " + key + ") r, dense_rank() OVER (PARTITION BY p ORDER BY " + key + ") dr, "
                        + "percent_rank() OVER (ORDER BY " + key + " DESC) pr, cume_dist() OVER (PARTITION BY p ORDER BY " + key + ") cd";
                assertBatchExact("SELECT id, " + ranks + " FROM wp", buildTable("id\tr\tdr\tpr\tcd", n,
                        idT,
                        RefWindow.rank(n, pAsc, nearPeer),
                        RefWindow.denseRank(n, pPAsc, nearPeer),
                        RefWindow.percentRank(n, pDesc, nearPeer),
                        RefWindow.cumeDist(n, pPAsc, nearPeer)));

                // the input arrives in the windows' order, so they stream
                final int[] sortedOrd = RefWindow.sortedOrder(n, ascCmp);
                final String[] rStream = RefWindow.rank(n, pAsc, nearPeer);
                final String[] drStream = RefWindow.denseRank(n, pAsc, nearPeer);
                final String[] rpStream = RefWindow.rank(n, pPAsc, nearPeer);
                final String[] drpStream = RefWindow.denseRank(n, pPAsc, nearPeer);
                final String streamed = "SELECT id, rank() OVER (ORDER BY " + key + ") r, dense_rank() OVER (ORDER BY " + key + ") dr, "
                        + "rank() OVER (PARTITION BY p ORDER BY " + key + ") rp, dense_rank() OVER (PARTITION BY p ORDER BY " + key + ") drp "
                        + "FROM (SELECT * FROM wp ORDER BY " + key + ")";
                assertBatchExact(streamed, buildTableOrdered("id\tr\tdr\trp\tdrp", sortedOrd, idT, rStream, drStream, rpStream, drpStream));
                Assert.assertEquals(streamed, 0, windowKernelCachedWindows(streamed, QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testWindowKernelRandomArgumentsKeepTheDrawOrderOnReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draw AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final Rnd rnd = new Rnd();
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final String first = "first_value({rnd_long(1,99,2)}) OVER w f";
            final String nth = "nth_value({rnd_long(101,500,0)},2) OVER w n";
            final String lag = "lag({rnd_long(501,1000,2)},1,{rnd_long(1001,2000,0)}) OVER w p";
            final String lead = "lead({rnd_long(201,800,2)},1,{rnd_long(801,900,0)}) OVER w l";
            final String rank = "rank() OVER w r";
            final String sum = "sum({rnd_long(1,20,2)}) OVER w s";
            final String randomKey = "row_number() OVER (PARTITION BY {rnd_long(1,3,0)} ORDER BY ts) rn";
            sqlExecutionContext.setRandom(rnd);
            try {
                for (String order : new String[]{"ts", "x DESC"}) {
                    for (String items : new String[]{first + "," + nth, nth + "," + first, lag + "," + sum, sum + "," + lag,
                            lead + "," + rank, rank + "," + lag, randomKey}) {
                        final String sql = "SELECT x," + items + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order
                                + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                        assertBatchWindowValuesOncePerRow(sql, rnd);
                    }
                    final String following = " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order
                            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) ORDER BY x";
                    for (String values : new String[]{
                            nth + "," + sum,
                            sum + ",first_value({rnd_long(1,99,2)}) IGNORE NULLS OVER w f",
                            "nth_value({rnd_long(1,99,0)},37) OVER w missing," + sum
                    }) {
                        assertBatchWindowValuesOncePerRow("SELECT x," + values + following, rnd);
                    }
                    for (String frame : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                            "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING"}) {
                        final String pair = sum + ",sum({rnd_long(101,200,0)}) OVER w b";
                        final String sql = "SELECT x," + pair + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order + " " + frame + ") ORDER BY x";
                        assertBatchWindowValuesOncePerRow(sql, rnd);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowKernelReadsRetainedAggregateAndOffsetArgumentsInOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draw AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            try {
                final String a = "{rnd_long(1,100,2)}";
                final String b = "{rnd_long(101,500,4)}";
                final String avg = "avg(" + a + ") OVER w a";
                final String lag = "lag(" + a + ",1," + b + ") OVER w lagged";
                final String lead = "lead(" + b + ",1," + a + ") OVER w led";
                for (String order : new String[]{"ts", "x DESC"}) {
                    for (String frame : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                            "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING"}) {
                        for (String values : new String[]{
                                "count({rnd_varchar(2,16,3)}) OVER w n," + avg,
                                "corr(" + a + "," + b + ") OVER w r,covar_pop(" + b + ",x) OVER w c",
                                "count((" + a + ")::DECIMAL(15,2)) OVER w n," + avg,
                                lag + "," + lead + "," + avg,
                                avg + "," + lead + "," + lag,
                                "min(" + a + ") OVER w lo,max(" + b + ") OVER w hi",
                                "last_value(" + a + ") IGNORE NULLS OVER w v," + lead + "," + avg
                        }) {
                            assertBatchWindowValuesOncePerRow("SELECT x," + values + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY "
                                    + order + " " + frame + ") ORDER BY x", rnd, values.startsWith("corr") ? new String[]{"r", "c"} : new String[0]);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalOverflowOrItsInputFails() throws Exception {
        assertMemoryLeak(() -> {
            final String largeValue = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE amounts AS (SELECT x,x::TIMESTAMP ts,(x%2)::INT k,"
                    + "CASE WHEN x BETWEEN 2 AND 7 THEN " + largeValue + " ELSE 1m END v FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String partition : new String[]{"", "PARTITION BY k "}) {
                    for (int badRow : new int[]{1, 10}) {
                        final String total = "sum(CASE WHEN rnd_int(1,9,0)>0 THEN v END) OVER w s";
                        final String other = "avg((CASE WHEN x=" + badRow + " THEN 'bad_amount' ELSE '1' END)::DECIMAL(18,0)) OVER w a";
                        for (String items : new String[]{total + "," + other, other + "," + total}) {
                            final String sql = "SELECT x," + items + " FROM amounts WINDOW w AS (" + partition
                                    + "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                            String firstError = null;
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    random.reset(63, 97);
                                    final RuntimeException failure = Assert.assertThrows(RuntimeException.class, () -> print(factory));
                                    final FlyweightMessageContainer error = (FlyweightMessageContainer) failure;
                                    final String actual = error.getPosition() + " " + error.getFlyweightMessage();
                                    // which of the two failures the batch engine reports is open
                                    Assert.assertTrue(sql + " -> " + actual,
                                            actual.contains("bad_amount") || actual.contains("sum aggregation failed"));
                                    if (firstError == null) {
                                        firstError = actual;
                                    } else {
                                        Assert.assertEquals(sql, firstError, actual);
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalSiblingsReportTheFirstOverflow() throws Exception {
        assertMemoryLeak(() -> {
            final String largeValue = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE decimal_inputs AS (SELECT x,x::TIMESTAMP ts,(x%2)::INT k,"
                    + "CASE WHEN x IN (2,2048,4098) THEN " + largeValue + " ELSE 0m END a,"
                    + "CASE WHEN x IN (4,2050,4096) THEN " + largeValue + " ELSE 0m END b,"
                    + "CASE WHEN x IN (6,2048,4094) THEN " + largeValue + " ELSE 0m END c FROM long_sequence(4103)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String partition : new String[]{"", "PARTITION BY k "}) {
                    for (boolean descending : new boolean[]{false, true}) {
                        // A and C overflow on the same row. B overflows on the other side of the batch boundary.
                        for (String items : new String[]{"sum(a) OVER w s,avg(b) OVER w v", "avg(b) OVER w v,sum(a) OVER w s",
                                "sum(a) OVER w s,avg(c) OVER w v", "avg(c) OVER w v,sum(a) OVER w s"}) {
                            final boolean tied = items.contains("avg(c)");
                            final String sql = "SELECT x," + items + " FROM decimal_inputs WINDOW w AS (" + partition
                                    + "ORDER BY " + (descending ? "x DESC" : "ts")
                                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                            // the sum of a partition fails in each of its rows, the first cell of which is read first
                            final boolean isSumReported = items.startsWith("sum(");
                            final String column = isSumReported ? "a)" : tied ? "c)" : "b)";
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    final CairoException error = Assert.assertThrows(CairoException.class, () -> print(factory));
                                    Assert.assertEquals(sql, sql.indexOf(column), error.getPosition());
                                    TestUtils.assertContains(error.getFlyweightMessage(), isSumReported ? "sum aggregation failed" : "avg aggregation failed");
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalSumsReadEachRowOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draws AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            try {
                for (String type : new String[]{"DECIMAL(2,0)", "DECIMAL(4,1)", "DECIMAL(8,2)", "DECIMAL(16,3)", "DECIMAL(30,4)", "DECIMAL(60,6)"}) {
                    final String value = "{rnd_long(-8,9,2)::" + type + "}";
                    for (String frame : new String[]{"UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "2 PRECEDING AND 3 FOLLOWING"}) {
                        final String over = "PARTITION BY k ORDER BY x DESC ROWS ";
                        final String windows = " FROM draws WINDOW w AS (" + over + "BETWEEN " + frame + "), r AS (" + over + "UNBOUNDED PRECEDING) ORDER BY x";
                        for (String averageWindow : new String[]{"w", "r"}) {
                            assertBatchWindowValuesOncePerRow("SELECT x,sum(" + value + ") OVER w s,avg(" + value + ",2) OVER " + averageWindow + " a" + windows, random);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedSumsReadValuesInFrameOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txsum AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    for (boolean whole : new boolean[]{true, false}) {
                        final String order = descending ? "x DESC" : "ts";
                        final String frame = whole ? "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
                                : "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING";
                        final String template = "SELECT x,sum({txid_current()}) OVER w a,sum({pg_catalog.txid_current()+0}) OVER w b FROM txsum"
                                + " WINDOW w AS (PARTITION BY k ORDER BY " + order + " " + frame + ") ORDER BY x";
                        assertBatchWindowValuesOncePerRow(template, null);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureIndependentOrdersReportADemandedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE peer_errors(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR,z INT) TIMESTAMP(ts)");
            final String query = "SELECT first_value(a::DECIMAL(18,0)) OVER f w1,z,ts,sum(b::DECIMAL(18,0)) OVER s w2,k FROM peer_errors "
                    + "WINDOW f AS (PARTITION BY k ORDER BY k DESC,ts ROWS UNBOUNDED PRECEDING),"
                    + "s AS (PARTITION BY k ORDER BY k,ts ROWS UNBOUNDED PRECEDING)";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int failures = 1; failures <= 3; failures++) {
                    final boolean firstFails = (failures & 1) != 0;
                    final boolean sumFails = (failures & 2) != 0;
                    execute("TRUNCATE TABLE peer_errors");
                    execute("INSERT INTO peer_errors VALUES (1,1,'1','1',2),(2,2,'" + (firstFails ? "a_two" : "2") + "','"
                            + (sumFails ? "b_two" : "2") + "',1),(3,3,'" + (firstFails ? "a_three" : "3") + "','"
                            + (sumFails ? "b_three" : "3") + "',3)");
                    try (RecordCursorFactory factory = select(query)) {
                        for (int attempt = 0; attempt < 2; attempt++) {
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> print(factory));
                            final int position = error.getPosition();
                            final boolean isFirst = position == query.indexOf("a::");
                            Assert.assertTrue(isFirst ? firstFails : sumFails);
                            Assert.assertEquals(query.indexOf(isFirst ? "a::" : "b::"), position);
                            final String two = "inconvertible value: `" + (isFirst ? "a_two" : "b_two") + "` [VARCHAR -> DECIMAL(18,0)]";
                            final String three = "inconvertible value: `" + (isFirst ? "a_three" : "b_three") + "` [VARCHAR -> DECIMAL(18,0)]";
                            final String message = error.getFlyweightMessage().toString();
                            // which of the values that fail the batch engine reports is open
                            Assert.assertTrue(message, message.equals(two) || message.equals(three));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureMultipleOrdersAcrossWorkers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE captures AS (
                        SELECT x id, x::TIMESTAMP ts, ((x - 1) % 97)::INT k, x::DOUBLE d,
                            CASE WHEN x >= 5904 THEN x::VARCHAR ELSE 'skip'::VARCHAR END f,
                            CASE WHEN x BETWEEN 98 AND 194 THEN x::VARCHAR ELSE 'skip'::VARCHAR END n
                        FROM long_sequence(6000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT id,first_value(f::DECIMAL(38,0)) OVER backwards f,"
                    + "nth_value(n::DECIMAL(76,0),2) OVER delivered n,sum(d) OVER sorted s,avg(d) OVER sorted a"
                    + " FROM captures WINDOW backwards AS (PARTITION BY k ORDER BY id DESC ROWS UNBOUNDED PRECEDING),"
                    + "delivered AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING),"
                    + "sorted AS (PARTITION BY k ORDER BY id ROWS UNBOUNDED PRECEDING) ORDER BY id";
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Cached Window");
            final int[] maxIdByK = new int[97];
            for (int x = 1; x <= 6000; x++) {
                maxIdByK[(x - 1) % 97] = x;
            }
            final double[] runSum = new double[97];
            final long[] runCnt = new long[97];
            final StringBuilder expected = new StringBuilder("id\tf\tn\ts\ta\n");
            for (int x = 1; x <= 6000; x++) {
                final int k = (x - 1) % 97;
                runSum[k] += x;
                runCnt[k]++;
                expected.append(x).append('\t')
                        .append(maxIdByK[k]).append('\t')
                        .append(x <= 97 ? "" : Integer.toString(k + 98)).append('\t')
                        .append(formatDouble(runSum[k])).append('\t')
                        .append(formatDouble(runSum[k] / runCnt[k])).append('\n');
            }
            TestUtils.assertEquals(expected.toString(), printBatch(compiler, context, sql));
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReadsASequenceOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq_win AS (SELECT x id,x::TIMESTAMP ts,CASE WHEN x <= 3 THEN 1 ELSE 2 END k"
                    + " FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String order : new String[]{"ts", "id DESC"}) {
                final String template = "SELECT id,cast(first_value({timestamp_sequence(0,1)}) OVER w as LONG) f,"
                        + "cast(nth_value({timestamp_sequence(10,1)},2) OVER w as LONG) n"
                        + " FROM seq_win WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY id";
                assertBatchWindowValuesOncePerRow(template, null);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsAFailureOfAnySibling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_pair(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_pair VALUES (1,1,'1','1'),(2,2,'first_input','sum_input'),(3,3,'later_first','3')");
            final String first = "first_value(a::DECIMAL(18,0)) OVER w f";
            final String sum = "sum(b::DECIMAL(18,0)) OVER w s";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String order : new String[]{"ts", "k DESC, ts"}) {
                    for (String projections : new String[]{first + "," + sum, sum + "," + first}) {
                        final String sql = "SELECT " + projections + " FROM lazy_pair WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                        final String message = failure(sql);
                        // which of the values that fail is reported is open
                        Assert.assertTrue(sql + " fails with " + message, Stream.of("first_input", "later_first", "sum_input")
                                .anyMatch(value -> message.equals("inconvertible value: `" + value + "` [VARCHAR -> DECIMAL(18,0)]")));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsAFailureOfAnyWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE error_orders(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO error_orders VALUES (1,1,'1','1'),(2,2,'forward_first','forward_sum'),(3,3,'reverse_first','reverse_sum')");
            final String first = "first_value(a::DECIMAL(18,0)) OVER f w1";
            final String sum = "sum(b::DECIMAL(18,0)) OVER s w2";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String[] order : new String[][]{{"ts", "k DESC, ts"}, {"k DESC, ts", "ts"}, {"k DESC,ts", "k,ts"}}) {
                    final String windows = " FROM error_orders WINDOW f AS (PARTITION BY k ORDER BY " + order[0] + " ROWS UNBOUNDED PRECEDING),"
                            + "s AS (PARTITION BY k ORDER BY " + order[1] + " ROWS UNBOUNDED PRECEDING)";
                    for (String select : new String[]{first + "," + sum, sum + "," + first}) {
                        final String sql = "SELECT " + select + windows;
                        final String message = failure(sql);
                        // which of the values that fail is reported is open
                        Assert.assertTrue(sql + " fails with " + message, Stream.of("forward_first", "forward_sum", "reverse_first", "reverse_sum")
                                .anyMatch(value -> message.equals("inconvertible value: `" + value + "` [VARCHAR -> DECIMAL(18,0)]")));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsOnlyTheDemandedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_errors(ts TIMESTAMP,k INT,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_errors VALUES (1,1,'ok_to_skip'),(2,1,'41'),(3,1,'also_skipped'),(4,2,'ok_to_skip'),(5,2,'required')");
            final String window = "SELECT nth_value(v::DECIMAL(38,0),2) OVER (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING) n FROM lazy_errors";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory limited = select(window + " LIMIT 4")) {
                    TestUtils.assertEquals("n\n\n41\n41\n\n", print(limited));
                }
                try (RecordCursorFactory all = select(window)) {
                    for (int pass = 0; pass < 2; pass++) {
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> print(all));
                        TestUtils.assertContains(error.getFlyweightMessage(), "required");
                        Assert.assertEquals(window.indexOf("v::"), error.getPosition());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningFirstReadsOnlyTheCapturedArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_win(ts TIMESTAMP,k INT,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_win VALUES (1,1,'11'),(2,2,'22'),(3,1,'bad'),(4,2,'bad'),(5,1,'bad')");
            final String sql = "SELECT first_value(v::DECIMAL(38,0)) OVER (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING) f FROM lazy_win";
            final String expected = "f\n11\n22\n11\n22\n11\n";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int pass = 0; pass < 2; pass++) {
                    final StringSink result = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), result, true, false);
                    }
                    TestUtils.assertEquals(expected, result);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningOrdinalsReadTheSelectedSortedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_ord AS (SELECT x id,((x-1)%3)::INT k,x::TIMESTAMP ts,"
                    + "CASE WHEN x BETWEEN 4 AND 6 THEN (100+x)::VARCHAR ELSE 'unused'::VARCHAR END n,"
                    + "CASE WHEN x <= 3 THEN NULL::VARCHAR WHEN x <= 6 THEN (900+x)::VARCHAR ELSE 'unused'::VARCHAR END f "
                    + "FROM long_sequence(5200)) TIMESTAMP(ts) PARTITION BY DAY");
            final StringBuilder expected = new StringBuilder("id\tn\tf\n");
            for (int x = 1; x <= 5200; x++) {
                final int k = (x - 1) % 3;
                expected.append(x).append('\t')
                        .append(x <= 3 ? "" : Integer.toString(104 + k)).append('\t')
                        .append(x <= 3 ? "" : Integer.toString(904 + k)).append('\n');
            }
            for (String order : new String[]{"ts", "id"}) {
                final String sql = "SELECT id,nth_value(n::DECIMAL(76,0),2) OVER w n,first_value(f::DECIMAL(38,0)) IGNORE NULLS OVER w f "
                        + "FROM lazy_ord WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY id";
                assertBatchExact(sql, expected.toString());
            }
        });
    }

    @Test
    public void testWindowKernelRunningSumAndAverageKeepDistinctInputsAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sums AS (
                        SELECT (x % 3)::INT k, (x % 5)::INT j, CASE WHEN x % 4 > 0 THEN x::DOUBLE END d,
                            (200 - x)::DOUBLE e, x::TIMESTAMP ts FROM long_sequence(61)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final int n = 61;
            final String[] tsT = new String[n];
            final long[] k = new long[n];
            final long[] j = new long[n];
            final double[] d = new double[n];
            final double[] e = new double[n];
            final double[] absD = new double[n];
            for (int r = 0; r < n; r++) {
                final int x = r + 1;
                tsT[r] = formatTs(x);
                k[r] = x % 3;
                j[r] = x % 5;
                d[r] = x % 4 > 0 ? (double) x : Double.NaN;
                e[r] = 200.0 - x;
                absD[r] = Double.isNaN(d[r]) ? Double.NaN : Math.abs(d[r]);
            }
            final int[][] pK = RefWindow.partition(n, r -> k[r]);
            final int[][] pJ = RefWindow.partition(n, r -> j[r]);
            final int[][] pKDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Integer.compare(b, a));
            final String[] sumD = RefWindow.sumDouble(n, pK, RefWindow.Frame.running(), null, d);
            final String from = " FROM sums WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            assertBatchExact("SELECT ts, sum(d) OVER w, avg(e) OVER w, avg(abs(d)) OVER w" + from,
                    buildTable("ts\tsum\tavg\tavg1", n, tsT, sumD,
                            RefWindow.avgDouble(n, pK, RefWindow.Frame.running(), null, e),
                            RefWindow.avgDouble(n, pK, RefWindow.Frame.running(), null, absD)));
            assertBatchExact("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY j ORDER BY ts ROWS UNBOUNDED PRECEDING)" + from,
                    buildTable("ts\tsum\tavg", n, tsT, sumD,
                            RefWindow.avgDouble(n, pJ, RefWindow.Frame.running(), null, d)));
            assertBatchExact("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING)" + from,
                    buildTable("ts\tsum\tavg", n, tsT, sumD,
                            RefWindow.avgDouble(n, pK, RefWindow.Frame.rows(-2, 0), null, d)));
            assertBatchExact("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS UNBOUNDED PRECEDING)" + from,
                    buildTable("ts\tsum\tavg", n, tsT, sumD,
                            RefWindow.avgDouble(n, pKDesc, RefWindow.Frame.running(), null, d)));
        });
    }

    @Test
    public void testWindowKernelStopsAtTheFirstFailingKeyOrOperand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE err AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=3 THEN 'bad_key' ELSE '1' END k,"
                    + "CASE WHEN x=3 THEN 'bad_value' ELSE '7' END v FROM long_sequence(7)) TIMESTAMP(ts)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String order : new String[]{"ts", "x DESC"}) {
                    final String failedKey = " OVER (PARTITION BY k::DECIMAL(18,0) ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                    final String validKey = " OVER (PARTITION BY x%2 ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                    final String value = "CASE WHEN x=3 THEN v::DECIMAL(18,0)::LONG ELSE txid_current() END";
                    final String[] calls = {
                            "lag(txid_current(),1,txid_current())" + failedKey,
                            "sum(txid_current())" + failedKey,
                            "covar_pop(" + value + ",txid_current())" + validKey,
                            "covar_samp(txid_current()," + value + ")" + validKey
                    };
                    for (int i = 0; i < calls.length; i++) {
                        final String sql = "SELECT " + calls[i] + " FROM err";
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, () -> print(factory));
                                TestUtils.assertContains(error.getFlyweightMessage(), i < 2 ? "bad_key" : "bad_value");
                                // no volatile value is computed more than once per input row
                                Assert.assertTrue(sql, TxIDCurrentFunctionFactory.getTxID() - base <= 2 * 7);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWindowKernelSymbolResultsResolveThroughTablesOfTheirOwn() throws Exception {
        // the SYMBOL result of lag() or lead() resolves its keys through a table of its own,
        // so reading the column it takes, or another call over the column, does not overwrite the value it returned
        assertMemoryLeak(() -> {
            // a NOCACHE dictionary keeps one pair of value buffers per table
            execute("CREATE TABLE wn (ts TIMESTAMP, a SYMBOL NOCACHE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wn VALUES ('2024-01-01T00:00:00', 'a1'), ('2024-01-01T01:00:00', 'b1'),
                    ('2024-01-01T02:00:00', 'a1'), ('2024-01-01T03:00:00', 'a1')""");
            for (String wrapper : new String[]{"trim(x)", "lower(x)", "concat(x, '')", "x::STRING"}) {
                final String sql = "SELECT ts FROM (SELECT ts, a, lag(a) OVER () x FROM wn) WHERE a = " + wrapper;
                assertBatch(sql, """
                        ts
                        2024-01-01T03:00:00.000000Z
                        """, "ts");
            }
            // a column whose values a function computes hands out no table of its own, so the result copies its values
            final RefTable dyn = loadTable("SELECT timestamp_sequence(0, 1_000) ts, rnd_symbol(4, 4, 4, 0) s FROM long_sequence(8, 42, 42)");
            final int dn = dyn.rowCount;
            final String[] dynS = dyn.text("s");
            final StringBuilder dynExp = new StringBuilder("ts\tl1\tl2\teq\teq_trim\n");
            for (int r = 0; r < dn; r++) {
                final String l1 = r > 0 ? dynS[r - 1] : null;
                final String l2 = r + 2 < dn ? dynS[r + 2] : null;
                final boolean eq = l1 != null && l2 != null && l1.equals(l2);
                final boolean eqTrim = l1 != null && l2 != null && l1.equals(l2.trim());
                dynExp.append(dyn.text("ts")[r]).append('\t')
                        .append(l1 == null ? "" : l1).append('\t')
                        .append(l2 == null ? "" : l2).append('\t')
                        .append(eq).append('\t').append(eqTrim).append('\n');
            }
            final String dynamic = """
                    SELECT ts, l1::VARCHAR l1, l2::VARCHAR l2, l1 = l2 eq, l1 = trim(l2) eq_trim FROM (
                    SELECT ts, lag(s, 1) OVER (ORDER BY ts) l1, lead(s, 2) OVER (ORDER BY ts) l2
                    FROM (SELECT timestamp_sequence(0, 1_000) ts, rnd_symbol(4, 4, 4, 0) s FROM long_sequence(8, 42, 42)))""";
            assertBatchExact(dynamic, dynExp.toString());
            // the result of a lag() over a cast is a column the outer lag() takes
            execute("CREATE TABLE wv (id LONG, v VARCHAR)");
            execute("INSERT INTO wv VALUES (1, 'x'), (2, 'long value 0123456789'), (3, ' bb'), (4, 'bb'), (5, 'a')");
            assertBatch("SELECT id, p, pp FROM (SELECT id, p, lag(p) OVER () pp FROM (SELECT id, lag(v::SYMBOL) OVER () p FROM wv)) "
                    + "WHERE p = trim(pp)", "id\tp\tpp\n1\t\t\n5\tbb\t bb\n", null);
            // a static table: the NULL that missing neighbors add is among the result's values
            createWindowKernelTable(2_000);
            final RefTable wk = loadTable("SELECT id, k, g, y, ts FROM wk");
            final int wn = wk.rowCount;
            final long[] k = wk.longs("k");
            final long[] g = wk.longs("g");
            final long[] id = wk.longs("id");
            final String[] y = wk.text("y");
            final boolean[] yNull = wk.nulls("y");
            final String[] ly = RefWindow.lagLead(wn, RefWindow.partition(wn, r -> k[r]), false, 3, false, yNull, y, "");
            final Map<String, Long> counts = new HashMap<>();
            for (String s : ly) {
                counts.merge(s, 1L, Long::sum);
            }
            final List<String> sortedKeys = new ArrayList<>(counts.keySet());
            sortedKeys.sort((a, b) -> a.isEmpty() ? (b.isEmpty() ? 0 : -1) : (b.isEmpty() ? 1 : a.compareTo(b)));
            final StringBuilder grpExp = new StringBuilder("ly\tc\n");
            for (String key : sortedKeys) {
                grpExp.append(key).append('\t').append(counts.get(key)).append('\n');
            }
            assertBatchExact("SELECT ly, count() c FROM (SELECT lag(y, 3) OVER (PARTITION BY k ORDER BY ts) ly FROM wk) ORDER BY ly", grpExp.toString());
            final int m = 49;
            final long[] subG = Arrays.copyOf(g, m);
            final long[] subId = Arrays.copyOf(id, m);
            final String[] subY = Arrays.copyOf(y, m);
            final boolean[] subYNull = Arrays.copyOf(yNull, m);
            final int[][] pGId = RefWindow.partitionAndSort(m, null, (a, b) -> {
                final int c = Long.compare(subG[a], subG[b]);
                return c != 0 ? c : Long.compare(subId[a], subId[b]);
            });
            final String[] leadY = RefWindow.lagLead(m, pGId, true, 1, false, subYNull, subY, "");
            final StringBuilder joinExp = new StringBuilder("id\tly\tbid\n");
            for (int i = 0; i < m; i++) {
                for (int j = 0; j < m; j++) {
                    if (leadY[i].equals(subY[j])) {
                        joinExp.append(subId[i]).append('\t').append(leadY[i]).append('\t').append(subId[j]).append('\n');
                    }
                }
            }
            assertBatchExact("SELECT w.id, w.ly, b.id bid FROM (SELECT id, lead(y) OVER (ORDER BY g, id) ly FROM wk WHERE id < 50) w "
                    + "JOIN (SELECT id, y FROM wk WHERE id < 50) b ON w.ly = b.y ORDER BY w.id, bid", joinExp.toString());
        });
    }

    @Test
    public void testWindowKernelVolatileArgumentsFollowRowAndProjectionOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE txwin AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)", context);
            final String first = "first_value(txid_current()) OVER w f";
            final String nth = "nth_value(pg_catalog.txid_current(),2) OVER w n";
            final String lag = "lag(txid_current(),1,pg_catalog.txid_current()) OVER w p";
            final long nil = Numbers.LONG_NULL;
            final QueryEngine original = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    for (boolean lagFirst : new boolean[]{false, true}) {
                        final String sql = "SELECT x," + (lagFirst ? lag + "," + nth + "," + first : first + "," + nth + "," + lag)
                                + " FROM txwin WINDOW w AS (PARTITION BY k ORDER BY " + (descending ? "x DESC" : "ts")
                                + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    final Record record = cursor.getRecord();
                                    for (int row = 0; row < 9; row++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        Assert.assertEquals(sql, row + 1, record.getLong(0));
                                        final int visit = descending ? 8 - row : row;
                                        final long[] values = valuesOncePerRow(visit, descending, lagFirst);
                                        for (int col = 0; col < values.length; col++) {
                                            Assert.assertEquals(sql, values[col] == nil ? nil : base + values[col], record.getLong(col + 1));
                                        }
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                                Assert.assertEquals(sql, 4 * 9, TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                        }
                    }
                }
            } finally {
                context.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelVolatileArgumentsStopAtConsumerAndFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txlimit AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k,"
                    + " CASE WHEN x = 2 THEN 'bad' ELSE '1' END v FROM long_sequence(9)) TIMESTAMP(ts)");
            final String lag = "lag(txid_current(),1,pg_catalog.txid_current()) OVER w p";
            final String first = "first_value(v::DECIMAL(18,0)) OVER w f";
            final String window = " FROM txlimit WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // the batch engine computes both values of an input row, of the rows that it reads, ahead of the window
                for (int limit : new int[]{0, 1, 4, 9}) {
                    try (RecordCursorFactory factory = select("SELECT " + lag + window + " LIMIT " + limit)) {
                        for (int open = 0; open < 2; open++) {
                            final long base = TxIDCurrentFunctionFactory.getTxID();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (int row = 0; row < limit; row++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(base + (row < 3 ? 2 * row + 2 : 2 * (row - 3) + 1), cursor.getRecord().getLong(0));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                            final long draws = TxIDCurrentFunctionFactory.getTxID() - base;
                            Assert.assertTrue(String.valueOf(draws), draws % 2 == 0 && draws >= 2 * limit && draws <= 2 * 9);
                        }
                    }
                }
                for (String calls : new String[]{lag + "," + first, first + "," + lag}) {
                    TestUtils.assertContains(failure("SELECT " + calls + window), "bad");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelVolatileLeadVisitsBackwardAndSortedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txlead AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            final String lead = "lead({txid_current()},1,{pg_catalog.txid_current()}) OVER w p";
            final String first = "first_value({txid_current()}) OVER w f";
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    final String template = "SELECT x," + lead + (descending ? "" : "," + first)
                            + " FROM txlead WINDOW w AS (PARTITION BY k ORDER BY " + (descending ? "x DESC" : "ts")
                            + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                    assertBatchWindowValuesOncePerRow(template, null);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelVolatileOffsetsAndCachedTextPeersAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 5503;
            execute("CREATE TABLE txpeers AS (SELECT x,x::TIMESTAMP ts,(x%17)::INT k,(x%3)::INT g,"
                    + " (CASE WHEN x%5=0 THEN null WHEN x%5=1 THEN '' WHEN x%5=2 THEN 'Ω' WHEN x%5=3 THEN '汉' ELSE 'aa' END)::VARCHAR label"
                    + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts)");
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (String order : new String[]{"label", "label DESC,g"}) {
                    for (String offset : new String[]{"lag", "lead"}) {
                        final String template = "SELECT x,rank() OVER w r,dense_rank() OVER w d," + offset
                                + "({txid_current()},2,{pg_catalog.txid_current()}) OVER w seq FROM txpeers"
                                + " WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                        assertBatchWindowValuesOncePerRow(template, null);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelWholeLastReadsOnlyTheSelectedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE last_rows AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    for (boolean descending : new boolean[]{false, true}) {
                        for (boolean ignoreNulls : new boolean[]{false, true}) {
                            final String sql = "SELECT x,last_value((CASE WHEN x IN (1,12) THEN NULL "
                                    + "WHEN x BETWEEN 5 AND 8 THEN 'unused_middle' ELSE x::STRING END)::DECIMAL(18,0)::LONG)"
                                    + (ignoreNulls ? " IGNORE NULLS" : "") + " OVER (" + (keyed ? "PARTITION BY k " : "")
                                    + "ORDER BY " + (descending ? "x DESC" : "ts")
                                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) v FROM last_rows ORDER BY x";
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        final Record record = cursor.getRecord();
                                        for (int x = 1; x <= 12; x++) {
                                            final int end = descending ? (keyed ? 1 + (x - 1) % 3 : 1)
                                                    : (keyed ? 10 + (x - 1) % 3 : 12);
                                            long value = end;
                                            if (end == 1 || end == 12) {
                                                final int step = keyed ? 3 : 1;
                                                value = ignoreNulls ? (descending ? end + step : end - step) : Numbers.LONG_NULL;
                                            }
                                            Assert.assertTrue(sql, cursor.hasNext());
                                            Assert.assertEquals(sql, x, record.getLong(0));
                                            Assert.assertEquals(sql, value, record.getLong(1));
                                        }
                                        Assert.assertFalse(sql, cursor.hasNext());
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelWholeOrdinalAndSumShareInputOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txord AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    final String order = descending ? "x DESC" : "ts";
                    final String template = "SELECT x,nth_value({txid_current()},2) OVER w v,sum({pg_catalog.txid_current()}) OVER w s"
                            + " FROM txord WINDOW w AS (PARTITION BY k ORDER BY " + order
                            + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                    assertBatchWindowValuesOncePerRow(template, null);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelWrongResultShapesFollowPostgres() throws Exception {
        // design D4: PostgreSQL semantics for W1-W3 on value window kernels, verified by hand
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d4 (id INT, p SYMBOL, v LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO d4 VALUES
                    (1, 'a', 10, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 2.0, '2024-01-01T00:00:02'),
                    (3, 'a', 30, 3.0, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 50, 5.0, '2024-01-01T00:00:05'), (6, 'a', 60, NULL, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row
            final String w1 = """
                    SELECT id, first_value(v) IGNORE NULLS OVER w fv, last_value(d) IGNORE NULLS OVER w ld, first_value(d) OVER w f,
                    last_value(v) OVER w l, nth_value(v, 2) OVER w n
                    FROM d4 WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            assertBatch(w1, """
                    id\tfv\tld\tf\tl\tn
                    1\t10\t5.0\tnull\t60\tnull
                    2\t10\t5.0\tnull\t60\tnull
                    3\t10\t5.0\tnull\t60\tnull
                    4\t10\t5.0\tnull\t60\tnull
                    5\t10\t5.0\tnull\t60\tnull
                    6\t10\t5.0\tnull\t60\tnull
                    """, null);
            Assert.assertEquals(w1, 1, windowKernelCachedWindows(w1, QueryEngine.BATCH));
            // W2: an unpartitioned ROWS frame that ends two rows back holds no row for the first two rows
            assertBatch("""
                    SELECT id, first_value(v) OVER w fv, first_value(d) OVER w fd, last_value(v) OVER w lv
                    FROM d4 WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)""", """
                    id\tfv\tfd\tlv
                    1\tnull\tnull\tnull
                    2\tnull\tnull\tnull
                    3\t10\tnull\t10
                    4\t10\tnull\tnull
                    5\t10\tnull\t30
                    6\t10\tnull\tnull
                    """, null);
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertBatch("""
                    SELECT id, first_value(v) OVER w fv, last_value(v) OVER w lv, last_value(v) IGNORE NULLS OVER w li, nth_value(v, 2) OVER w n
                    FROM d4 WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\tfv\tlv\tli\tn
                    1\t30\t60\t60\tnull
                    2\t50\t50\t50\tnull
                    3\t10\t60\t60\tnull
                    4\t10\t60\t60\t30
                    5\tnull\tnull\tnull\tnull
                    6\t10\tnull\t30\t30
                    """, null);
            assertBatch("""
                    SELECT id, first_value(v) OVER w fv, last_value(d) OVER w ld, first_value(d) IGNORE NULLS OVER w fi
                    FROM d4 WINDOW w AS (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\tfv\tld\tfi
                    1\tnull\tnull\t2.0
                    2\t10\tnull\t3.0
                    3\t10\tnull\t2.0
                    4\t10\tnull\t2.0
                    5\t10\tnull\t2.0
                    6\t10\t5.0\t2.0
                    """, null);
            final String wholePartitionIgnoreNulls = "SELECT id, last_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) l FROM d4";
            assertBatch(wholePartitionIgnoreNulls, """
                    id\tl
                    1\t5.0
                    2\t5.0
                    3\t5.0
                    4\t5.0
                    5\t5.0
                    6\t5.0
                    """, null);
            Assert.assertEquals(wholePartitionIgnoreNulls, 1, windowKernelCachedWindows(wholePartitionIgnoreNulls, QueryEngine.BATCH));
            final String[][] streamed = {
                    {"SELECT id, first_value(v) OVER (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) f FROM d4", """
                            id\tf
                            1\t30
                            2\t50
                            3\t10
                            4\t10
                            5\tnull
                            6\t10
                            """}
            };
            for (String[] shape : streamed) {
                assertBatch(shape[0], shape[1], null);
                Assert.assertEquals(shape[0], 1, windowKernelCachedWindows(shape[0], QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testWindowLargeAcrossBatchesAndFramesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final RefTable at = loadTable("SELECT ts, a_int, a_double, a_long, a_varchar, a_string, a_symbol, a_boolean FROM all_types");
            final int n = at.rowCount;
            final long[] ts = at.longs("ts");
            final long[] aInt = at.longs("a_int");
            final long[] aLong = at.longs("a_long");
            final String[] aLongT = at.text("a_long");
            final boolean[] aLongNull = at.nulls("a_long");
            final double[] aDouble = at.doubles("a_double");
            final String[] aVarchar = at.text("a_varchar");
            final boolean[] aVarcharNull = at.nulls("a_varchar");
            final String[] aString = at.text("a_string");
            final boolean[] aStringNull = at.nulls("a_string");
            final String[] sym = at.text("a_symbol");
            final boolean[] symNull = at.nulls("a_symbol");
            final long[] aBool = at.longs("a_boolean");

            final String[] queries = {
                    "SELECT ts, a_int, row_number() OVER (PARTITION BY a_int ORDER BY ts) rn, sum(a_double) OVER (PARTITION BY a_int ORDER BY ts ROWS 3 PRECEDING) s, lag(a_long) OVER (PARTITION BY a_long ORDER BY ts) l FROM all_types",
                    "SELECT ts, a_int, rank() OVER (PARTITION BY a_int ORDER BY a_varchar) r, max(a_double) OVER (PARTITION BY a_long) m, lead(a_long) OVER (ORDER BY a_string, a_int DESC) ld FROM all_types",
                    "SELECT * FROM (SELECT ts, a_int, dense_rank() OVER (ORDER BY a_long DESC) dr, count(*) OVER (PARTITION BY a_symbol ORDER BY ts RANGE BETWEEN 10 MINUTE PRECEDING AND CURRENT ROW) c FROM all_types WHERE a_boolean) WHERE dr % 2 = 0"
            };
            final int[][] pIntTs = RefWindow.partition(n, r -> aInt[r]);
            final int[][] pLongTs = RefWindow.partition(n, r -> aLong[r]);
            final String exp0 = buildTable("ts\ta_int\trn\ts\tl", n,
                    at.text("ts"),
                    at.text("a_int"),
                    RefWindow.rowNumber(n, pIntTs),
                    RefWindow.sumDouble(n, pIntTs, RefWindow.Frame.rows(-3, 0), null, aDouble),
                    RefWindow.lagLead(n, pLongTs, false, 1, false, aLongNull, aLongT, "null"));

            final IntBinaryOperator varCmp = (a, b) -> RefWindow.cmpVarchar(aVarchar[a], aVarcharNull[a], aVarchar[b], aVarcharNull[b], true);
            final int[][] pIntVar = RefWindow.partitionAndSort(n, r -> aInt[r], varCmp);
            // lead() over sorted ORDER BY (a_string, a_int DESC) mirrors to lag() over (a_string DESC, a_int ASC)
            final int[][] pStrDescIntAsc = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = RefWindow.cmpStr(aString[a], aStringNull[a], aString[b], aStringNull[b], false);
                return c != 0 ? c : RefWindow.cmpLong(aInt[a], aInt[b], true);
            });
            final String exp1 = buildTable("ts\ta_int\tr\tm\tld", n,
                    at.text("ts"),
                    at.text("a_int"),
                    RefWindow.rank(n, pIntVar, varCmp),
                    RefWindow.minMaxDouble(n, pLongTs, RefWindow.Frame.whole(), null, aDouble, true),
                    RefWindow.lagLead(n, pStrDescIntAsc, false, 1, false, aLongNull, aLongT, "null"));

            final IntList boolRows = new IntList();
            for (int r = 0; r < n; r++) {
                if (aBool[r] != 0) {
                    boolRows.add(r);
                }
            }
            final int m = boolRows.size();
            final long[] subTs = new long[m];
            final String[] subTsT = new String[m];
            final String[] subIntT = new String[m];
            final long[] subLong = new long[m];
            final String[] subSym = new String[m];
            final boolean[] subSymNull = new boolean[m];
            for (int i = 0; i < m; i++) {
                final int r = boolRows.getQuick(i);
                subTs[i] = ts[r];
                subTsT[i] = at.text("ts")[r];
                subIntT[i] = at.text("a_int")[r];
                subLong[i] = aLong[r];
                subSym[i] = sym[r];
                subSymNull[i] = symNull[r];
            }
            final IntBinaryOperator subLongDesc = (a, b) -> RefWindow.cmpLong(subLong[a], subLong[b], false);
            final String[] dr = RefWindow.denseRank(m, RefWindow.partitionAndSort(m, null, subLongDesc), subLongDesc);
            final String[] cCol = RefWindow.countStar(m, RefWindow.partition(m, r -> subSymNull[r] ? null : subSym[r]),
                    RefWindow.Frame.timeRange(-600_000_000L, 0, false), subTs);
            final StringBuilder exp2 = new StringBuilder("ts\ta_int\tdr\tc\n");
            for (int i = 0; i < m; i++) {
                if (Long.parseLong(dr[i]) % 2 == 0) {
                    exp2.append(subTsT[i]).append('\t').append(subIntT[i]).append('\t').append(dr[i]).append('\t').append(cCol[i]).append('\n');
                }
            }
            final String[] expected = {exp0, exp1, exp2.toString()};
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], "ts");
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (int i = 0; i < queries.length; i++) {
                    assertBatch(queries[i], expected[i], "ts");
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowMomentProjectionsEqualThoseOfOtherColumns() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 65_536;
            execute("""
                    CREATE TABLE moments AS (
                        SELECT ts,k,d,d d2,d d3,d d4,e,e e2,e e3 FROM (
                            SELECT x::TIMESTAMP ts,(x % 8192)::INT k,
                                CASE WHEN (x / 8192) % 5 != 0 THEN 1e12 + (x % 19) * 0.125 END d,
                                CASE WHEN x % 7 != 0 THEN -2e12 + (x % 23) * 0.25 END e FROM long_sequence(65536)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final String shared = "SELECT var_pop(d) OVER w m1,stddev_samp(d) OVER w m2,var_samp(d) OVER w m3,stddev_pop(d) OVER w m4, "
                    + "covar_samp(d,e) OVER w m5,corr(d,e) OVER w m6,covar_pop(d,e) OVER w m7 FROM moments";
            final String independent = "SELECT var_pop(d) OVER w m1,stddev_samp(d2) OVER w m2,var_samp(d3) OVER w m3,stddev_pop(d4) OVER w m4, "
                    + "covar_samp(d,e) OVER w m5,corr(d,e2) OVER w m6,covar_pop(d,e3) OVER w m7 FROM moments";
            // verify exact statistical values on k < 3 (24 rows)
            final IntList k3Xs = new IntList();
            for (int x = 1; x <= rows; x++) {
                if (x % 8192 < 3) {
                    k3Xs.add(x);
                }
            }
            final int m = k3Xs.size();
            final long[] subK = new long[m];
            final double[] subD = new double[m];
            final double[] subE = new double[m];
            for (int i = 0; i < m; i++) {
                final int x = k3Xs.getQuick(i);
                subK[i] = x % 8192;
                subD[i] = (x / 8192) % 5 != 0 ? 1e12 + (x % 19) * 0.125 : Double.NaN;
                subE[i] = x % 7 != 0 ? -2e12 + (x % 23) * 0.25 : Double.NaN;
            }
            final int[][] pSubK = RefWindow.partition(m, r -> subK[r]);
            assertBatchWithStatistics(shared + " WHERE k < 3" + window,
                    buildTable("m1\tm2\tm3\tm4\tm5\tm6\tm7", m,
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subD, "var_pop"),
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subD, "stddev_samp"),
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subD, "var_samp"),
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subD, "stddev_pop"),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subD, subE, "covar_samp"),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subD, subE, "corr"),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subD, subE, "covar_pop")),
                    "m1", "m2", "m3", "m4", "m5", "m6", "m7");
            // the pair order selects which columns supply the X and Y moments
            assertBatchWithStatistics("SELECT var_pop(d) OVER w v,stddev_samp(e) OVER w sd,ksum(d) OVER w k, "
                            + "covar_pop(d,e) OVER w c,corr(d,d) OVER w r,covar_samp(e,d) OVER w reverse FROM moments WHERE k < 3" + window,
                    buildTable("v\tsd\tk\tc\tr\treverse", m,
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subD, "var_pop"),
                            RefWindow.statDouble(m, pSubK, RefWindow.Frame.running(), null, subE, "stddev_samp"),
                            RefWindow.ksumDouble(m, pSubK, RefWindow.Frame.running(), null, subD),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subD, subE, "covar_pop"),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subD, subD, "corr"),
                            RefWindow.bivariateDouble(m, pSubK, RefWindow.Frame.running(), null, subE, subD, "covar_samp")),
                    "v", "sd", "c", "r", "reverse");
            final long[] bits = new long[7 * rows];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean shares : new boolean[]{false, true}) {
                    try (RecordCursorFactory factory = select((shares ? shared : independent) + window)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int index = 0;
                            while (cursor.hasNext()) {
                                for (int col = 0; col < 7; col++) {
                                    final long raw = Double.doubleToRawLongBits(record.getDouble(col));
                                    if (shares) {
                                        Assert.assertEquals(bits[index++], raw);
                                    } else {
                                        bits[index++] = raw;
                                    }
                                }
                            }
                            Assert.assertEquals(bits.length, index);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowNullsTiesAndPeers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP, g SYMBOL, x LONG, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1, 1.0),
                    ('2024-01-01T00:00:00.000000Z', 'a', NULL, NULL),
                    ('2024-01-01T01:00:00.000000Z', 'b', 2, NULL),
                    ('2024-01-01T01:00:00.000000Z', 'a', 2, 2.0),
                    ('2024-01-01T02:00:00.000000Z', 'a', NULL, 3.0),
                    ('2024-01-03T03:00:00.000000Z', 'b', 5, 5.0)
                    """);
            // a frame that ends at the current row ends at that row, not at its last peer
            assertBatch(
                    """
                            SELECT ts, g, x, row_number() OVER (PARTITION BY g ORDER BY ts) rn, rank() OVER (ORDER BY ts) r,
                            dense_rank() OVER (ORDER BY ts) dr, sum(x) OVER (PARTITION BY g ORDER BY ts) s,
                            lag(x) OVER (PARTITION BY g ORDER BY ts) l
                            FROM w
                            """,
                    """
                            ts\tg\tx\trn\tr\tdr\ts\tl
                            2024-01-01T00:00:00.000000Z\ta\t1\t1\t1\t1\t1.0\tnull
                            2024-01-01T00:00:00.000000Z\ta\tnull\t2\t1\t1\t1.0\t1
                            2024-01-01T01:00:00.000000Z\tb\t2\t1\t3\t2\t2.0\tnull
                            2024-01-01T01:00:00.000000Z\ta\t2\t3\t3\t2\t3.0\tnull
                            2024-01-01T02:00:00.000000Z\ta\tnull\t4\t5\t3\t3.0\t2
                            2024-01-03T03:00:00.000000Z\tb\t5\t2\t6\t4\t7.0\t2
                            """,
                    "ts"
            );
            // NULL ranks first ascending and last descending; ties keep input order
            assertBatch(
                    """
                            SELECT x, rank() OVER (ORDER BY x) r, dense_rank() OVER (ORDER BY x) dr, row_number() OVER (ORDER BY x DESC) rn,
                            rank() OVER (ORDER BY x DESC) rd, count(*) OVER (PARTITION BY x) c
                            FROM w
                            """,
                    """
                            x\tr\tdr\trn\trd\tc
                            1\t3\t2\t4\t4\t1
                            null\t1\t1\t5\t5\t2
                            2\t4\t3\t2\t2\t2
                            2\t4\t3\t3\t2\t2
                            null\t1\t1\t6\t5\t2
                            5\t6\t4\t1\t1\t1
                            """,
                    null
            );
            assertBatch(
                    """
                            SELECT ts, d, avg(d) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) a,
                            first_value(d) OVER (PARTITION BY g ORDER BY ts) f, first_value(d) IGNORE NULLS OVER (PARTITION BY g ORDER BY ts) fi,
                            max(d) OVER (PARTITION BY g) m, sum(d) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) rs
                            FROM w
                            """,
                    """
                            ts\td\ta\tf\tfi\tm\trs
                            2024-01-01T00:00:00.000000Z\t1.0\t1.0\t1.0\t1.0\t3.0\t1.0
                            2024-01-01T00:00:00.000000Z\tnull\t1.0\t1.0\t1.0\t3.0\t1.0
                            2024-01-01T01:00:00.000000Z\tnull\tnull\tnull\tnull\t5.0\t1.0
                            2024-01-01T01:00:00.000000Z\t2.0\t2.0\t1.0\t1.0\t3.0\t3.0
                            2024-01-01T02:00:00.000000Z\t3.0\t2.5\t1.0\t1.0\t3.0\t5.0
                            2024-01-03T03:00:00.000000Z\t5.0\t4.0\tnull\t5.0\t5.0\t5.0
                            """,
                    "ts"
            );
            // a filter that leaves partition b alone, and one that leaves nothing
            assertBatch(
                    "SELECT g, x, sum(x) OVER (PARTITION BY g) s, row_number() OVER (PARTITION BY g ORDER BY x DESC) rn FROM w WHERE g = 'b'",
                    "g\tx\ts\trn\nb\t2\t7.0\t2\nb\t5\t7.0\t1\n",
                    null
            );
        });
    }

    @Test
    public void testWindowOrderExploitationSharedSortAndParallelSubsampleDesc() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 7)::INT k,
                            ((x - 1) / 4)::INT g,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ((x * 37) % 100)::INT END v,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 5)::DOUBLE END d,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE concat('s', (x % 17))::VARCHAR END s,
                            (((x - 1) / 3) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final RefTable t = loadTable(compiler, context, "SELECT id, k, g, v, d, s, ts FROM t");
            final int n = t.rowCount;
            final long[] id = t.longs("id");
            final String[] idT = t.text("id");
            final boolean[] idNull = t.nulls("id");
            final long[] k = t.longs("k");
            final String[] kT = t.text("k");
            final long[] g = t.longs("g");
            final String[] gT = t.text("g");
            final long[] v = t.longs("v");
            final String[] vT = t.text("v");
            final double[] d = t.doubles("d");
            final String[] s = t.text("s");
            final boolean[] sNull = t.nulls("s");
            final long[] ts = t.longs("ts");
            final String[] tsT = t.text("ts");

            // T213(a): ORDER BY ts DESC over ts ASC without sorting, preserving ties in input order
            final int[][] partsTsDesc = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[b], ts[a]));
            final IntBinaryOperator peerTs = (a, b) -> Long.compare(ts[a], ts[b]);
            assertParallelBatch(compiler, context, """
                    SELECT id, ts,
                        row_number() OVER (ORDER BY ts DESC) rn,
                        rank() OVER (ORDER BY ts DESC) rk,
                        dense_rank() OVER (ORDER BY ts DESC) dr,
                        lag(id) OVER (ORDER BY ts DESC) lg,
                        lead(id) OVER (ORDER BY ts DESC) ld,
                        first_value(id) OVER (ORDER BY ts DESC) fv,
                        sum(d) OVER (ORDER BY ts DESC ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) s_rows
                    FROM t""", buildTable("id\tts\trn\trk\tdr\tlg\tld\tfv\ts_rows", n,
                    idT, tsT,
                    RefWindow.rowNumber(n, partsTsDesc),
                    RefWindow.rank(n, partsTsDesc, peerTs),
                    RefWindow.denseRank(n, partsTsDesc, peerTs),
                    RefWindow.lagLead(n, partsTsDesc, false, 1, false, idNull, idT, "null"),
                    RefWindow.lagLead(n, RefWindow.partition(n, null), false, 1, false, idNull, idT, "null"),
                    RefWindow.firstValue(n, partsTsDesc, RefWindow.Frame.running(), null, false, idNull, idT, "null"),
                    RefWindow.sumDouble(n, partsTsDesc, RefWindow.Frame.rows(-3, 1), null, d)));

            final int[][] partsKTsDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[b], ts[a]));
            assertParallelBatch(compiler, context, """
                    SELECT id, k, ts,
                        row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn,
                        rank() OVER (PARTITION BY k ORDER BY ts DESC) rk,
                        sum(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s
                    FROM t""", buildTable("id\tk\tts\trn\trk\ts", n,
                    idT, kT, tsT,
                    RefWindow.rowNumber(n, partsKTsDesc),
                    RefWindow.rank(n, partsKTsDesc, peerTs),
                    RefWindow.sumDouble(n, partsKTsDesc, RefWindow.Frame.running(), null, d)));

            // T213(b): prefix-delivered multi-key orders (forward +1, reverse -1, general +2 and -2 over SortPlan)
            final int[][] partsTsV = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(ts[a], ts[b]);
                return c != 0 ? c : RefWindow.cmpLong(v[a], v[b], true);
            });
            final int[][] partsTsDescVDesc = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(ts[b], ts[a]);
                return c != 0 ? c : RefWindow.cmpLong(v[a], v[b], false);
            });
            final int[][] partsTsS = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(ts[a], ts[b]);
                return c != 0 ? c : RefWindow.cmpVarchar(s[a], sNull[a], s[b], sNull[b], true);
            });
            final int[][] partsKTsV = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> {
                final int c = Long.compare(ts[a], ts[b]);
                return c != 0 ? c : RefWindow.cmpLong(v[a], v[b], true);
            });
            final int[][] partsKTsDescV = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> {
                final int c = Long.compare(ts[b], ts[a]);
                return c != 0 ? c : RefWindow.cmpLong(v[a], v[b], true);
            });
            assertParallelBatch(compiler, context, """
                    SELECT id, ts, v, s,
                        row_number() OVER (ORDER BY ts, v) rn_asc,
                        rank() OVER (ORDER BY ts, v) rk_asc,
                        row_number() OVER (ORDER BY ts DESC, v DESC) rn_desc,
                        row_number() OVER (ORDER BY ts, s) rn_var,
                        row_number() OVER (PARTITION BY k ORDER BY ts, v) rn_part,
                        row_number() OVER (PARTITION BY k ORDER BY ts DESC, v) rn_part_desc
                    FROM t""", buildTable("id\tts\tv\ts\trn_asc\trk_asc\trn_desc\trn_var\trn_part\trn_part_desc", n,
                    idT, tsT, vT, s,
                    RefWindow.rowNumber(n, partsTsV),
                    RefWindow.rank(n, partsTsV, (a, b) -> (ts[a] == ts[b] && v[a] == v[b]) ? 0 : 1),
                    RefWindow.rowNumber(n, partsTsDescVDesc),
                    RefWindow.rowNumber(n, partsTsS),
                    RefWindow.rowNumber(n, partsKTsV),
                    RefWindow.rowNumber(n, partsKTsDescV)));

            final int[] ordGK = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = Long.compare(g[a], g[b]);
                return c != 0 ? c : Long.compare(k[a], k[b]);
            });
            final String[] q4IdT = new String[n];
            final String[] q4GT = new String[n];
            final String[] q4KT = new String[n];
            final String[] q4VT = new String[n];
            final String[] q4RnFwd = new String[n];
            final String[] q4RnRev = new String[n];
            for (int i = 0; i < n; i++) {
                final int r = ordGK[i];
                q4IdT[i] = idT[r];
                q4GT[i] = gT[r];
                q4KT[i] = kT[r];
                q4VT[i] = vT[r];
                q4RnFwd[i] = Integer.toString(i + 1);
                q4RnRev[i] = Integer.toString(n - i);
            }
            assertParallelBatch(compiler, context, """
                            SELECT id, g, k, v,
                                row_number() OVER (ORDER BY g, k, v) rn_fwd,
                                rank() OVER (ORDER BY g, k, v) rk_fwd,
                                row_number() OVER (ORDER BY g DESC, k DESC, v) rn_rev
                            FROM (SELECT id, g, k, v FROM t ORDER BY g, k)""",
                    buildTable("id\tg\tk\tv\trn_fwd\trk_fwd\trn_rev", n,
                            q4IdT, q4GT, q4KT, q4VT, q4RnFwd, q4RnFwd, q4RnRev));

            // T213(c): shared sort for tie-insensitive guest (v) sharing host (v, id)
            final int[][] partsV = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpLong(v[a], v[b], true));
            final int[][] partsVIdDesc = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = RefWindow.cmpLong(v[a], v[b], true);
                return c != 0 ? c : Long.compare(id[b], id[a]);
            });
            final IntBinaryOperator peerV = (a, b) -> v[a] == v[b] ? 0 : 1;
            final String[] srV = RefWindow.sumDouble(n, partsV, RefWindow.Frame.running(), null, d);
            final String[] rnVid = RefWindow.rowNumber(n, partsVIdDesc);
            assertParallelBatch(compiler, context, """
                    SELECT id, v,
                        rank() OVER (ORDER BY v) rk_v,
                        dense_rank() OVER (ORDER BY v) dr_v,
                        sum(d) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_v,
                        row_number() OVER (ORDER BY v, id DESC) rn_vid
                    FROM t""", buildTable("id\tv\trk_v\tdr_v\tsr_v\trn_vid", n,
                    idT, vT,
                    RefWindow.rank(n, partsV, peerV),
                    RefWindow.denseRank(n, partsV, peerV),
                    srV,
                    rnVid));

            final int[][] partsKV = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> RefWindow.cmpLong(v[a], v[b], true));
            final int[][] partsKVIdDesc = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> {
                final int c = RefWindow.cmpLong(v[a], v[b], true);
                return c != 0 ? c : Long.compare(id[b], id[a]);
            });
            assertParallelBatch(compiler, context, """
                    SELECT id, k, v,
                        rank() OVER (PARTITION BY k ORDER BY v) rk_v,
                        sum(d) OVER (PARTITION BY k ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_v,
                        row_number() OVER (PARTITION BY k ORDER BY v, id DESC) rn_vid
                    FROM t""", buildTable("id\tk\tv\trk_v\tsr_v\trn_vid", n,
                    idT, kT, vT,
                    RefWindow.rank(n, partsKV, peerV),
                    RefWindow.sumDouble(n, partsKV, RefWindow.Frame.running(), null, d),
                    RefWindow.rowNumber(n, partsKVIdDesc)));

            // Tie-order-sensitive calls over (v) MUST NOT share (v, id DESC) because ties on v must keep input order
            assertParallelBatch(compiler, context, """
                    SELECT id, v,
                        row_number() OVER (ORDER BY v) rn_v,
                        first_value(id) OVER (ORDER BY v) fv_v,
                        lag(id) OVER (ORDER BY v) lg_v,
                        sum(d) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_rows,
                        row_number() OVER (ORDER BY v, id DESC) rn_vid
                    FROM t""", buildTable("id\tv\trn_v\tfv_v\tlg_v\tsr_rows\trn_vid", n,
                    idT, vT,
                    RefWindow.rowNumber(n, partsV),
                    RefWindow.firstValue(n, partsV, RefWindow.Frame.running(), null, false, idNull, idT, "null"),
                    RefWindow.lagLead(n, partsV, false, 1, false, idNull, idT, "null"),
                    srV,
                    rnVid));

            // T213 + parallel drivers: SUBSAMPLE over ORDER BY ts DESC executes in parallel
            final RefTable tDesc = loadTable(compiler, context, "SELECT ts, d FROM t ORDER BY ts DESC");
            for (String method : new String[]{"minmax(d, 40)", "lttb(d, 40)", "sdt(d, 0.5)"}) {
                final String sub = "SELECT ts, d FROM (SELECT ts, d FROM t ORDER BY ts DESC) SUBSAMPLE " + method;
                assertParallelBatch(compiler, context, sub, evalSubsampleClause(tDesc, method, false));
            }
            // Verify EXPLAIN shows multi-driver execution on SUBSAMPLE over ORDER BY ts DESC
            final String explain = printBatch(compiler, context,
                    "EXPLAIN SELECT ts, d FROM (SELECT ts, d FROM t ORDER BY ts DESC) SUBSAMPLE lttb(d, 40)");
            Assert.assertTrue("expected parallel Cached Window in EXPLAIN:\n" + explain,
                    explain.contains("Cached Window") && explain.contains("|       4 |"));
        });
    }

    @Test
    public void testWindowOrderedSumAndAverageOfOneAndOfTwoColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sums AS (
                        SELECT ts, k, d, d e FROM (
                            SELECT x::TIMESTAMP ts, (x % 7)::INT k, CASE x % 5
                                WHEN 0 THEN NULL::DOUBLE WHEN 1 THEN 1e16 WHEN 2 THEN -1e16 ELSE 0.125 END d
                            FROM long_sequence(8193)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String prefix = "SELECT ts, d, e, sum(d) OVER w s, avg(";
            final String suffix = ") OVER w a FROM sums WINDOW w AS (PARTITION BY k ORDER BY e, ts DESC ROWS UNBOUNDED PRECEDING)";
            final String shared = prefix + "d" + suffix;
            Assert.assertEquals(1, windowKernelCachedWindows(shared, QueryEngine.BATCH));
            final RefTable sums = loadTable("SELECT ts, k, d, e FROM sums");
            final int n = sums.rowCount;
            final long[] k = sums.longs("k");
            final double[] d = sums.doubles("d");
            final double[] e = sums.doubles("e");
            final long[] ts = sums.longs("ts");
            final int[][] parts = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> {
                final int c = RefWindow.cmpDouble(e[a], e[b], true);
                return c != 0 ? c : Long.compare(ts[b], ts[a]);
            });
            final String expected = buildTable("ts\td\te\ts\ta", n,
                    sums.text("ts"), sums.text("d"), sums.text("e"),
                    RefWindow.sumDouble(n, parts, RefWindow.Frame.running(), null, d),
                    RefWindow.avgDouble(n, parts, RefWindow.Frame.running(), null, d));
            assertBatchExact(shared, expected);
            assertBatchExact(prefix + "e" + suffix, expected);
        });
    }

    @Test
    public void testWindowOrdersUseOriginalOrdinalsAndSeparateCollidingKeys() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table ordinals (id int, x int, k string, t int)", context);
            engine.execute("insert into ordinals values (1,30,'A',1),(2,10,'B',1),(3,20,'A',2)", context);
            final String orders = "select id, row_number() over(order by id) a, row_number() over(order by x) b from ordinals order by id";
            final String partitions = "select id, k, row_number() over(partition by k order by t) a, "
                    + "row_number() over(partition by k order by t desc) b from ordinals order by id limit 3";
            Assert.assertEquals(Hash.hashLong64('A') & 3, Hash.hashLong64('B') & 3);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink sink = new StringSink();
                TestUtils.printSql(compiler, context, orders, sink);
                TestUtils.assertEquals("id\ta\tb\n1\t1\t3\n2\t2\t1\n3\t3\t2\n", sink);
                for (int round = 0; round < 2; round++) {
                    sink.clear();
                    TestUtils.printSql(compiler, context, partitions, sink);
                    TestUtils.assertEquals("id\tk\ta\tb\n1\tA\t1\t2\n2\tB\t1\t1\n3\tA\t2\t1\n", sink);
                    if (round == 0) {
                        engine.execute("insert into ordinals select (x+3)::int, x::int, 'C', x::int from long_sequence(2048)", context);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowOverAndUnderOtherOperatorsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final RefTable at = loadTable("SELECT ts, a_int, a_double, a_varchar, a_boolean, a_symbol, a_long FROM all_types");
            final int n = at.rowCount;
            final long[] ts = at.longs("ts");
            final String[] tsT = at.text("ts");
            final long[] aInt = at.longs("a_int");
            final String[] aIntT = at.text("a_int");
            final boolean[] aIntNull = at.nulls("a_int");
            final double[] aIntD = at.doubles("a_int");
            final double[] aDouble = at.doubles("a_double");
            final String[] aVar = at.text("a_varchar");
            final boolean[] aVarNull = at.nulls("a_varchar");
            final long[] aBool = at.longs("a_boolean");
            final String[] aSym = at.text("a_symbol");
            final boolean[] aSymNull = at.nulls("a_symbol");
            final long[] aLong = at.longs("a_long");
            final boolean[] aLongNull = at.nulls("a_long");
            final double[] aLongD = at.doubles("a_long");

            // 1. filter over rank(a_double)
            final int[][] partsDbl = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpDouble(aDouble[a], aDouble[b], true));
            final String[] rankDbl = RefWindow.rank(n, partsDbl, (a, b) -> RefWindow.peerDouble(aDouble[a], aDouble[b], false) ? 0 : 1);
            final StringBuilder q1Exp = new StringBuilder("ts\ta_int\tr\n");
            for (int r = 0; r < n; r++) {
                if (Long.parseLong(rankDbl[r]) > 9_000L) {
                    q1Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(rankDbl[r]).append('\n');
                }
            }
            assertBatch("SELECT * FROM (SELECT ts, a_int, rank() OVER (ORDER BY a_double) r FROM all_types) WHERE r > 9_000", q1Exp.toString(), "ts");

            // 2, 3, 4. lag(a_int) with LIMIT 10, LIMIT -10, LIMIT 3_000, 3_010
            final String[] lagInt = RefWindow.lagLead(n, RefWindow.partition(n, null), false, 1, false, aIntNull, aIntT, "null");
            final StringBuilder q2Exp = new StringBuilder("ts\ta_int\tl\n");
            for (int r = 0; r < 10; r++) {
                q2Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(lagInt[r]).append('\n');
            }
            assertBatch("SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT 10", q2Exp.toString(), "ts");
            final StringBuilder q3Exp = new StringBuilder("ts\ta_int\tl\n");
            for (int r = n - 10; r < n; r++) {
                q3Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(lagInt[r]).append('\n');
            }
            assertBatch("SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT -10", q3Exp.toString(), "ts");
            final StringBuilder q4Exp = new StringBuilder("ts\ta_int\tl\n");
            for (int r = 3_000; r < 3_010; r++) {
                q4Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(lagInt[r]).append('\n');
            }
            assertBatch("SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT 3_000, 3_010", q4Exp.toString(), "ts");

            // 5. rank(a_varchar) LIMIT -5
            final int[][] partsVar = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpVarchar(aVar[a], aVarNull[a], aVar[b], aVarNull[b], true));
            final String[] rankVar = RefWindow.rank(n, partsVar, (a, b) -> (aVarNull[a] == aVarNull[b] && (aVarNull[a] || aVar[a].equals(aVar[b]))) ? 0 : 1);
            final StringBuilder q5Exp = new StringBuilder("ts\ta_int\tr\n");
            for (int r = n - 5; r < n; r++) {
                q5Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(rankVar[r]).append('\n');
            }
            assertBatch("SELECT ts, a_int, rank() OVER (ORDER BY a_varchar) r FROM all_types LIMIT -5", q5Exp.toString(), "ts");

            // 6. nested window: row_number OVER (ORDER BY rn DESC, ts) over row_number OVER (PARTITION BY a_boolean ORDER BY a_int)
            final int[][] partsBoolInt = RefWindow.partitionAndSort(n, r -> aBool[r], (a, b) -> RefWindow.cmpLong(aInt[a], aInt[b], true));
            final String[] rnStr = RefWindow.rowNumber(n, partsBoolInt);
            final long[] rnVal = new long[n];
            for (int r = 0; r < n; r++) {
                rnVal[r] = Long.parseLong(rnStr[r]);
            }
            final int[][] partsRnDescTs = RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(rnVal[b], rnVal[a]);
                return c != 0 ? c : Long.compare(ts[a], ts[b]);
            });
            assertBatch("SELECT ts, rn, row_number() OVER (ORDER BY rn DESC, ts) rn2 FROM (SELECT ts, row_number() OVER (PARTITION BY a_boolean ORDER BY a_int) rn FROM all_types)",
                    buildTable("ts\trn\trn2", n, tsT, rnStr, RefWindow.rowNumber(n, partsRnDescTs)), "ts");

            // 7. CTE + filter dr = 1
            final int[][] partsSymInt = RefWindow.partitionAndSort(n, r -> aSymNull[r] ? null : aSym[r], (a, b) -> RefWindow.cmpLong(aInt[a], aInt[b], true));
            final String[] drSymInt = RefWindow.denseRank(n, partsSymInt, (a, b) -> aInt[a] == aInt[b] ? 0 : 1);
            final StringBuilder q7Exp = new StringBuilder("ts\ta_int\ta_symbol\tdr\n");
            for (int r = 0; r < n; r++) {
                if ("1".equals(drSymInt[r])) {
                    q7Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(aSym[r]).append("\t1\n");
                }
            }
            assertBatch("WITH r AS (SELECT ts, a_int, a_symbol, dense_rank() OVER (PARTITION BY a_symbol ORDER BY a_int) dr FROM all_types) SELECT * FROM r WHERE dr = 1",
                    q7Exp.toString(), "ts");

            // 8. WHERE a_int > 0 ORDER BY ts
            final StringBuilder q8Exp = new StringBuilder("ts\ta_int\trn\n");
            long q8Rn = 0;
            for (int r = 0; r < n; r++) {
                if (!aIntNull[r] && aInt[r] > 0) {
                    q8Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(++q8Rn).append('\n');
                }
            }
            assertBatch("SELECT ts, a_int, row_number() OVER (ORDER BY ts) rn FROM all_types WHERE a_int > 0 ORDER BY ts", q8Exp.toString(), "ts");

            // 9. RANGE 1 HOUR PRECEDING WHERE ts IN '2024-01-02'
            final IntList dayRows = new IntList();
            for (int r = 0; r < n; r++) {
                if (tsT[r].startsWith("2024-01-02")) {
                    dayRows.add(r);
                }
            }
            final int m9 = dayRows.size();
            final long[] sub9Ts = new long[m9];
            final String[] sub9TsT = new String[m9];
            final String[] sub9IntT = new String[m9];
            final double[] sub9IntD = new double[m9];
            for (int i = 0; i < m9; i++) {
                final int r = dayRows.getQuick(i);
                sub9Ts[i] = ts[r];
                sub9TsT[i] = tsT[r];
                sub9IntT[i] = aIntT[r];
                sub9IntD[i] = aIntD[r];
            }
            assertBatch("SELECT ts, a_int, sum(a_int) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) s FROM all_types WHERE ts IN '2024-01-02'",
                    buildTable("ts\ta_int\ts", m9, sub9TsT, sub9IntT,
                            RefWindow.sumDouble(m9, RefWindow.partition(m9, null), RefWindow.Frame.timeRange(-3_600_000_000L, 0, false), sub9Ts, sub9IntD)), "ts");

            // 10. expression + filter WHERE a_long > 0
            final IntList posLong = new IntList();
            for (int r = 0; r < n; r++) {
                if (!aLongNull[r] && aLong[r] > 0) {
                    posLong.add(r);
                }
            }
            final int m10 = posLong.size();
            final String[] q10B = new String[m10];
            final String[] q10Var = new String[m10];
            final String[] q10Sym = new String[m10];
            final boolean[] q10SymNull = new boolean[m10];
            for (int i = 0; i < m10; i++) {
                final int r = posLong.getQuick(i);
                q10B[i] = aIntNull[r] ? "null" : Long.toString(aInt[r] + 1);
                q10Var[i] = aVar[r];
                q10Sym[i] = aSym[r];
                q10SymNull[i] = aSymNull[r];
            }
            final int[][] parts10 = RefWindow.partition(m10, r -> q10SymNull[r] ? null : q10Sym[r]);
            assertBatch("SELECT a_int + 1 AS b, a_varchar, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn FROM all_types WHERE a_long > 0",
                    buildTable("b\ta_varchar\trn", m10, q10B, q10Var, RefWindow.rowNumber(m10, parts10)), null);

            // 11. ORDER BY s DESC, ts LIMIT 25
            final int[][] partsSym = RefWindow.partition(n, r -> aSymNull[r] ? null : aSym[r]);
            final String[] q11S = RefWindow.sumDouble(n, partsSym, RefWindow.Frame.rows(-2, 0), null, aLongD);
            final double[] q11SVal = new double[n];
            for (int r = 0; r < n; r++) {
                q11SVal[r] = "null".equals(q11S[r]) ? Double.NaN : Double.parseDouble(q11S[r]);
            }
            final int[] ord11 = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = RefWindow.cmpDouble(q11SVal[a], q11SVal[b], false);
                return c != 0 ? c : Long.compare(ts[a], ts[b]);
            });
            final StringBuilder q11Exp = new StringBuilder("ts\ta_int\ts\n");
            for (int i = 0; i < 25; i++) {
                final int r = ord11[i];
                q11Exp.append(tsT[r]).append('\t').append(aIntT[r]).append('\t').append(q11S[r]).append('\n');
            }
            assertBatch("SELECT ts, a_int, sum(a_long) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 2 PRECEDING) s FROM all_types ORDER BY s DESC, ts LIMIT 25",
                    q11Exp.toString(), null);

            // 12. window over GROUP BY a_symbol ORDER BY a_symbol
            final Map<String, Long> symCounts = new HashMap<>();
            for (int r = 0; r < n; r++) {
                final String key = aSymNull[r] ? null : aSym[r];
                symCounts.merge(key, 1L, Long::sum);
            }
            final List<String> syms = new ArrayList<>(symCounts.keySet());
            syms.sort((a, b) -> RefWindow.cmpStr(a, a == null, b, b == null, true));
            final int m12 = syms.size();
            final String[] q12SymT = new String[m12];
            final long[] q12C = new long[m12];
            final String[] q12CT = new String[m12];
            final double[] q12CD = new double[m12];
            for (int i = 0; i < m12; i++) {
                final String sym = syms.get(i);
                q12SymT[i] = sym == null ? "" : sym;
                q12C[i] = symCounts.get(sym);
                q12CT[i] = Long.toString(q12C[i]);
                q12CD[i] = (double) q12C[i];
            }
            final String[] q12S = RefWindow.sumDouble(m12, RefWindow.partition(m12, null), RefWindow.Frame.running(), null, q12CD);
            final int[][] parts12CDesc = RefWindow.partitionAndSort(m12, null, (a, b) -> Long.compare(q12C[b], q12C[a]));
            final String[] q12R = RefWindow.rank(m12, parts12CDesc, (a, b) -> Long.compare(q12C[a], q12C[b]));
            assertBatch("SELECT a_symbol, c, sum(c) OVER (ORDER BY a_symbol) s, rank() OVER (ORDER BY c DESC) r FROM (SELECT a_symbol, count() c FROM all_types ORDER BY a_symbol)",
                    buildTable("a_symbol\tc\ts\tr", m12, q12SymT, q12CT, q12S, q12R), null);

            // 13. window OVER (ORDER BY ts) on (SELECT * FROM all_types ORDER BY a_int, ts) WHERE a_boolean
            final int[] ordIntTs = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = RefWindow.cmpLong(aInt[a], aInt[b], true);
                return c != 0 ? c : Long.compare(ts[a], ts[b]);
            });
            final IntList boolRows = new IntList();
            for (int r : ordIntTs) {
                if (aBool[r] != 0L) {
                    boolRows.add(r);
                }
            }
            final int m13 = boolRows.size();
            final long[] sub13Ts = new long[m13];
            final String[] sub13TsT = new String[m13];
            final String[] sub13IntT = new String[m13];
            for (int i = 0; i < m13; i++) {
                final int r = boolRows.getQuick(i);
                sub13Ts[i] = ts[r];
                sub13TsT[i] = tsT[r];
                sub13IntT[i] = aIntT[r];
            }
            final int[][] parts13Ts = RefWindow.partitionAndSort(m13, null, (a, b) -> Long.compare(sub13Ts[a], sub13Ts[b]));
            assertBatch("SELECT ts, a_int, row_number() OVER (ORDER BY ts) rn FROM (SELECT * FROM all_types ORDER BY a_int, ts) WHERE a_boolean",
                    buildTable("ts\ta_int\trn", m13, sub13TsT, sub13IntT, RefWindow.rowNumber(m13, parts13Ts)), null);

            // 14. GROUP BY over window (max(rn) == count() == per-symbol count)
            final StringBuilder q14Exp = new StringBuilder("a_symbol\tm\tc\n");
            for (int i = 0; i < m12; i++) {
                q14Exp.append(q12SymT[i]).append('\t').append(q12C[i]).append('\t').append(q12C[i]).append('\n');
            }
            assertBatchUnordered("SELECT a_symbol, max(rn) m, count() c FROM (SELECT a_symbol, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn FROM all_types)",
                    q14Exp.toString());
        });
    }

    @Test
    public void testWindowParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'", context);
            final RefTable at = loadTable(compiler, context, "SELECT ts, a_int, a_symbol, a_double, a_long, a_varchar, a_boolean FROM all_types");
            final int n = at.rowCount;
            final String[] tsT = at.text("ts");
            final long[] aInt = at.longs("a_int");
            final String[] aIntT = at.text("a_int");
            final boolean[] aIntNull = at.nulls("a_int");
            final String[] aSym = at.text("a_symbol");
            final boolean[] aSymNull = at.nulls("a_symbol");
            final double[] aDbl = at.doubles("a_double");
            final long[] aLong = at.longs("a_long");
            final String[] aLongT = at.text("a_long");
            final boolean[] aLongNull = at.nulls("a_long");
            final String[] aVar = at.text("a_varchar");
            final boolean[] aVarNull = at.nulls("a_varchar");
            final long[] aBool = at.longs("a_boolean");

            // Query 1: WHERE a_long > 0
            final IntList posLong = new IntList();
            for (int r = 0; r < n; r++) {
                if (!aLongNull[r] && aLong[r] > 0) {
                    posLong.add(r);
                }
            }
            final int m1 = posLong.size();
            final String[] q1TsT = new String[m1];
            final String[] q1IntT = new String[m1];
            final String[] q1Sym = new String[m1];
            final boolean[] q1SymNull = new boolean[m1];
            final double[] q1Dbl = new double[m1];
            for (int i = 0; i < m1; i++) {
                final int r = posLong.getQuick(i);
                q1TsT[i] = tsT[r];
                q1IntT[i] = aIntT[r];
                q1Sym[i] = aSym[r];
                q1SymNull[i] = aSymNull[r];
                q1Dbl[i] = aDbl[r];
            }
            final String q1Exp = buildTable("ts\ta_int\trn\ts", m1,
                    q1TsT, q1IntT,
                    RefWindow.rowNumber(m1, RefWindow.partition(m1, r -> q1SymNull[r] ? null : q1Sym[r])),
                    RefWindow.sumDouble(m1, RefWindow.partition(m1, null), RefWindow.Frame.rows(-5, 0), null, q1Dbl));
            assertParallelBatchWithStatistics(compiler, context,
                    "SELECT ts, a_int, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn, sum(a_double) OVER (ORDER BY ts ROWS 5 PRECEDING) s FROM all_types WHERE a_long > 0",
                    q1Exp, "s");

            // Query 2: WHERE a_boolean
            final IntList trueBool = new IntList();
            for (int r = 0; r < n; r++) {
                if (aBool[r] != 0L) {
                    trueBool.add(r);
                }
            }
            final int m2 = trueBool.size();
            final String[] q2TsT = new String[m2];
            final String[] q2Var = new String[m2];
            final boolean[] q2VarNull = new boolean[m2];
            final String[] q2Sym = new String[m2];
            final boolean[] q2SymNull = new boolean[m2];
            final long[] q2Int = new long[m2];
            final String[] q2LongT = new String[m2];
            final boolean[] q2LongNull = new boolean[m2];
            for (int i = 0; i < m2; i++) {
                final int r = trueBool.getQuick(i);
                q2TsT[i] = tsT[r];
                q2Var[i] = aVar[r];
                q2VarNull[i] = aVarNull[r];
                q2Sym[i] = aSym[r];
                q2SymNull[i] = aSymNull[r];
                q2Int[i] = aInt[r];
                q2LongT[i] = aLongT[r];
                q2LongNull[i] = aLongNull[r];
            }
            final int[][] parts2SymVarDesc = RefWindow.partitionAndSort(m2,
                    r -> q2SymNull[r] ? null : q2Sym[r],
                    (a, b) -> RefWindow.cmpVarchar(q2Var[a], q2VarNull[a], q2Var[b], q2VarNull[b], false));
            final int[][] parts2IntDesc = RefWindow.partitionAndSort(m2, null, (a, b) -> RefWindow.cmpLong(q2Int[a], q2Int[b], false));
            final String q2Exp = buildTable("ts\ta_varchar\tr\tld", m2,
                    q2TsT, q2Var,
                    RefWindow.rank(m2, parts2SymVarDesc, (a, b) -> (q2VarNull[a] == q2VarNull[b] && (q2VarNull[a] || q2Var[a].equals(q2Var[b]))) ? 0 : 1),
                    RefWindow.lagLead(m2, parts2IntDesc, false, 1, false, q2LongNull, q2LongT, "null"));
            assertParallelBatch(compiler, context,
                    "SELECT ts, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar DESC) r, lead(a_long) OVER (ORDER BY a_int) ld FROM all_types WHERE a_boolean",
                    q2Exp);

            // Query 3: small page frame sizes, PARTITION BY a_int % 10
            context.changePageFrameSizes(100, 1_000);
            final int[][] partsMod10 = RefWindow.partition(n, r -> aIntNull[r] ? null : (Long) (aInt[r] % 10L));
            final String q3Exp = buildTable("ts\ta_int\tm\tl", n,
                    tsT, aIntT,
                    RefWindow.minMaxDouble(n, partsMod10, RefWindow.Frame.whole(), null, aDbl, true),
                    RefWindow.lagLead(n, RefWindow.partition(n, null), false, 1, false, aSymNull, aSym, ""));
            assertParallelBatch(compiler, context,
                    "SELECT ts, a_int, max(a_double) OVER (PARTITION BY a_int % 10) m, lag(a_symbol) OVER (ORDER BY ts) l FROM all_types",
                    q3Exp);
        });
    }

    @Test
    public void testWindowPassingScanRowsMatchesLegacyUnderItsConsumers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wn AS (SELECT x id, (x % 7)::INT k, x * 3 v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final int n = 10_000;
            final double[] sumV = new double[7];
            final long[] maxV = new long[7];
            final int[] cntK = new int[7];
            final int[] firstId = new int[7];
            final int[] lastId = new int[7];
            for (int x = 1; x <= n; x++) {
                final int k = x % 7;
                final long v = x * 3L;
                sumV[k] += v;
                maxV[k] = v;
                if (cntK[k] == 0) {
                    firstId[k] = x;
                }
                lastId[k] = x;
                cntK[k]++;
            }
            final String[] sumVStr = new String[7];
            for (int k = 0; k < 7; k++) {
                sumVStr[k] = formatDouble(sumV[k]);
            }
            final StringSink tsSink = new StringSink();

            // the window reads k and v and passes id and ts on, which a scan of mapped pages keeps by its scan row ids, so
            // its batches carry them; the window's rows carry no row id, which no consumer above it reads
            final String window = "(SELECT id, k, ts, sum(v) OVER (PARTITION BY k) w FROM wn)";

            // 1. ORDER BY w DESC, id LIMIT 20
            int bestK = 0;
            for (int k = 1; k < 7; k++) {
                if (sumV[k] > sumV[bestK]) {
                    bestK = k;
                }
            }
            final StringBuilder q1 = new StringBuilder("id\tk\tts\tw\n");
            int emitted = 0;
            for (int x = 1; x <= n && emitted < 20; x++) {
                if (x % 7 == bestK) {
                    tsSink.clear();
                    MicrosTimestampDriver.INSTANCE.append(tsSink, x * 1_000_000L);
                    q1.append(x).append('\t').append(bestK).append('\t').append(tsSink).append('\t').append(sumVStr[bestK]).append('\n');
                    emitted++;
                }
            }
            assertBatchExact("SELECT * FROM " + window + " ORDER BY w DESC, id LIMIT 20", q1.toString());

            // 2. GROUP BY k ORDER BY k
            final StringBuilder q2 = new StringBuilder("k\tf\tl\tc\n");
            for (int k = 0; k < 7; k++) {
                q2.append(k).append('\t').append(firstId[k]).append('\t').append(lastId[k]).append('\t').append(cntK[k]).append('\n');
            }
            assertBatchExact("SELECT k, first(id) f, last(id) l, count() c FROM " + window + " GROUP BY k ORDER BY k", q2.toString());

            // 3. nested window sum(w) OVER (PARTITION BY k ORDER BY id ROWS 2 PRECEDING)
            final StringBuilder q3 = new StringBuilder("id\tw\ts\n");
            final int[] seen = new int[7];
            for (int x = 1; x <= n; x++) {
                final int k = x % 7;
                final int count = Math.min(++seen[k], 3);
                q3.append(x).append('\t').append(sumVStr[k]).append('\t').append(formatDouble(sumV[k] * count)).append('\n');
            }
            assertBatchExact("SELECT id, w, sum(w) OVER (PARTITION BY k ORDER BY id ROWS 2 PRECEDING) s FROM " + window, q3.toString());

            // 4. LATEST ON ts PARTITION BY k (last 7 rows x = 9994..10000 in ts ASC order)
            final StringBuilder q4 = new StringBuilder("id\tk\tts\tw\n");
            for (int x = n - 6; x <= n; x++) {
                final int k = x % 7;
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, x * 1_000_000L);
                q4.append(x).append('\t').append(k).append('\t').append(tsSink).append('\t').append(sumVStr[k]).append('\n');
            }
            assertBatchUnordered("SELECT * FROM " + window + " LATEST ON ts PARTITION BY k", q4.toString());

            // 5. JOIN with window WHERE a.k = 3
            final StringBuilder q5 = new StringBuilder("id\tw\n");
            for (int x = 3; x <= n; x += 7) {
                q5.append(x).append('\t').append(sumVStr[3]).append('\n');
            }
            assertBatchUnordered("SELECT a.id, b.w FROM wn a JOIN " + window + " b ON a.id = b.id WHERE a.k = 3", q5.toString());

            // an UPDATE reads the row ids of its own table, which a window in its FROM leaves as they are
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final long updated = update("UPDATE wn SET v = s.w FROM (SELECT id, max(v) OVER (PARTITION BY k) w FROM wn) s WHERE wn.id = s.id AND s.id % 3 = 0");
                Assert.assertEquals(3_333, updated);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final StringBuilder expectedAfterUpdate = new StringBuilder("id\tv\n");
            for (int x = 1; x <= n; x++) {
                final long expectedV = (x % 3 == 0) ? maxV[x % 7] : x * 3L;
                expectedAfterUpdate.append(x).append('\t').append(expectedV).append('\n');
            }
            assertBatchExact("SELECT id, v FROM wn", expectedAfterUpdate.toString());
        });
    }

    @Test
    public void testWindowPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT ts, a, row_number() OVER (PARTITION BY s ORDER BY ts) rn, sum(a) OVER (PARTITION BY s ORDER BY ts) total FROM t WHERE a > 0", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window       |       |       1 |
                    |* 2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [ts, a, rn, total]
                      1 - functions: [row_number() AS rn, sum(a) AS total]
                          partition by: [s]
                          order by: [ts]
                          frame: range between unbounded preceding and current row
                      2 - filter: a > 0
                          read after filter: ts, s
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("""
                    SELECT a, lag(a) IGNORE NULLS OVER (ORDER BY ts DESC) l, rank() OVER (ORDER BY a DESC, ts) r,
                    avg(a) OVER (ORDER BY a DESC, ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING EXCLUDE CURRENT ROW) av,
                    dense_rank() OVER (PARTITION BY s, a % 2 ORDER BY a DESC, ts) dr, max(a) OVER (PARTITION BY s, a % 2) m
                    FROM t
                    """, """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Projection      |       |       1 |
                    |  1 | └─Cached Window |       |       1 |
                    |  2 |   └─Table Scan  | t     |       1 |
                    ------------------------------------------
                    
                      0 - columns: [a, l, r, av, dr, m]
                      1 - functions: [lag(a) ignore nulls AS l]
                          order by: [ts desc]
                          frame: range between unbounded preceding and current row
                          functions: [rank() AS r]
                          order by: [a desc, ts]
                          frame: range between unbounded preceding and current row
                          functions: [avg(a) AS av]
                          order by: [a desc, ts]
                          frame: rows between 3 preceding and 1 preceding exclude current row
                          functions: [dense_rank() AS dr]
                          partition by: [s, a % 2]
                          order by: [a desc, ts]
                          frame: range between unbounded preceding and current row
                          functions: [max(a) AS m]
                          partition by: [s, a % 2]
                          frame: range between unbounded preceding and current row
                    """);
            // a call of the current row alone reads the rows in any order, here in that of the other call and of the result
            assertExplain("SELECT ts, last_value(a) OVER w c, lag(a) OVER w l FROM t WINDOW w AS (PARTITION BY s ORDER BY ts DESC) ORDER BY ts DESC", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window       |       |       1 |
                    |  2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [ts, c, l]
                      1 - functions: [last_value(a) AS c, lag(a) AS l]
                          partition by: [s]
                          order by: [ts desc]
                          frame: range between unbounded preceding and current row
                      2 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
        });
    }

    @Test
    public void testWindowReadsDirectNumericGetterFromBothTextTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE window_text AS (SELECT x id, x::STRING s, x::VARCHAR v, x::TIMESTAMP ts FROM long_sequence(32)) TIMESTAMP(ts)");
            final StringBuilder expected = new StringBuilder("id\tavg\n");
            for (int x = 1; x <= 32; x++) {
                expected.append(x).append('\t').append((x + 1) / 2.0).append('\n');
            }
            for (String column : new String[]{"s", "v"}) {
                assertBatchExact("SELECT id, avg(" + column + ") OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
                        + " FROM window_text ORDER BY id", expected.toString());
            }
        });
    }

    @Test
    public void testWindowReportsTheRowsOfItsInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ws AS (SELECT x::TIMESTAMP ts, x % 3 k, x v FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT ts, row_number() OVER (PARTITION BY k ORDER BY ts) rn, sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s FROM ws",
                    "SELECT ts, rank() OVER (ORDER BY v DESC) r, avg(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) a FROM ws"
            }) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(sql, 3_000, cursor.size());
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(3_000, rows);
                    Assert.assertEquals(sql, 3_000, cursor.size());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowResumesAfterWalWaitsWithItsWorkIntact() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 10 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final int n = 5_000;
            final String[] tsT = new String[n];
            final long[] v = new long[n];
            final String[] vT = new String[n];
            final double[] vD = new double[n];
            final long[] k = new long[n];
            final StringSink tsSink = new StringSink();
            for (int r = 0; r < n; r++) {
                final long x = r + 1L;
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, x);
                tsT[r] = tsSink.toString();
                v[r] = x;
                vT[r] = Long.toString(x);
                vD[r] = (double) x;
                k[r] = x % 10L;
            }
            final String[] expectedByWindow = new String[3];
            // w = 0: streamed sum(ROWS 2 PRECEDING), lag(v, 2), row_number()
            final StringBuilder exp0 = new StringBuilder("ts\tv\ts\tl\trn\n");
            for (int r = 0; r < n; r++) {
                final long x = r + 1L;
                final double s = x + (x > 1 ? x - 1 : 0) + (x > 2 ? x - 2 : 0);
                exp0.append(tsT[r]).append('\t').append(x).append('\t').append(formatDouble(s))
                        .append('\t').append(x <= 2 ? "null" : Long.toString(x - 2)).append('\t').append(x).append('\n');
            }
            expectedByWindow[0] = exp0.toString();
            // w = 1: retained and sorted
            final int[][] partsK3 = RefWindow.partitionAndSort(n, r -> k[r] % 3L, (a, b) -> Long.compare(v[b], v[a]));
            final int[][] partsK2 = RefWindow.partition(n, r -> k[r] % 2L);
            final int[][] partsK = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(k[a], k[b]));
            expectedByWindow[1] = buildTable("ts\tv\ts\tm\tr", n,
                    tsT, vT,
                    RefWindow.sumDouble(n, partsK3, RefWindow.Frame.rows(-2, 0), null, vD),
                    RefWindow.minMaxLong(n, partsK2, RefWindow.Frame.whole(), null, v, true),
                    RefWindow.rank(n, partsK, (a, b) -> Long.compare(k[a], k[b])));
            // w = 2: streamed sum(ROWS 2 PRECEDING), lag(v, 2, v)
            final StringBuilder exp2 = new StringBuilder("ts\tv\ts\tl\n");
            for (int r = 0; r < n; r++) {
                final long x = r + 1L;
                final double s = x + (x > 1 ? x - 1 : 0) + (x > 2 ? x - 2 : 0);
                exp2.append(tsT[r]).append('\t').append(x).append('\t').append(formatDouble(s))
                        .append('\t').append(x <= 2 ? x : x - 2).append('\n');
            }
            expectedByWindow[2] = exp2.toString();

            final String[] windows = {
                    // streamed
                    "sum($value) OVER (ORDER BY ts ROWS 2 PRECEDING) s, lag($value, 2) OVER (ORDER BY ts) l, row_number() OVER (ORDER BY ts) rn",
                    // retained and sorted, a function of one and one of two passes
                    "sum($value) OVER (PARTITION BY k % 3 ORDER BY v DESC ROWS 2 PRECEDING) s, max($value) OVER (PARTITION BY k % 2) m, rank() OVER (ORDER BY k) r",
                    // streamed, the second function of a row waits: lag() reads its default for the first two rows
                    "sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s, lag(v, 2, $value) OVER (ORDER BY ts) l"
            };
            // suspends at the first row, inside the first batch, at its last row, at the first row of the next and at the last row
            final int[][] rows = {{1, 1_000, 2_048, 2_049, 5_000}, {1, 1_000, 2_048, 2_049, 5_000}, {1, 2, 1, 2, 1}};
            for (int w = 0; w < windows.length; w++) {
                final String window = windows[w];
                final String expected = expectedByWindow[w];
                for (int i = 0; i < 10; i++) {
                    final int row = rows[w][i % 5];
                    final String wait = "v <> " + row + " OR wait_wal_table('waiting')";
                    // the window waits, or its input does
                    final String sql = i < 5
                            ? "SELECT ts, v, " + window.replace("$value", "CASE WHEN " + wait + " THEN v END") + " FROM w"
                            : "SELECT ts, v, " + window.replace("$value", "v") + " FROM w WHERE " + wait;
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    final AtomicReference<TaskWait> registered = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(registered::set);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(factory.getMetadata(), actual);
                        int waits = 0;
                        int singleRowBatches = 0;
                        for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                            if (status == ResultBatch.Status.PENDING) {
                                Assert.assertNotNull(registered.getAndSet(null));
                                waits++;
                                drainWalQueue();
                                continue;
                            }
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            if (result.remaining() == 1) {
                                singleRowBatches++;
                            }
                            while (result.remaining() > 0) {
                                CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                            }
                        }
                        Assert.assertEquals(sql, 1, waits);
                        if (i < 5) {
                            Assert.assertEquals(sql, 0, singleRowBatches);
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                    } finally {
                        TaskWait.enter(previous);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowRetainsOnlyItsInputColumns() throws Exception {
        assertMemoryLeak(() -> {
            final String padding = "z".repeat(1024);
            execute("create table win_payload as (select x id, ((x % 7)::string)::symbol tag,"
                    + " ('" + padding + "' || x)::varchar payload, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " from long_sequence(24001)) timestamp(ts) partition by hour");
            final String query = "select id, tag, payload, row_number() over (order by id desc) rn from win_payload where id % 5 != 0";
            if (isExplicitRead()) {
                // the window keeps tag and payload by locator, as it keeps the row ids of mapped rows, where it kept them in
                // the windows it read, which the limit charged: it holds no storage of the scan, and reads each of the
                // 19,201 rows it emits back once
                final StringBuilder expected = new StringBuilder(19_201 * 1050);
                expected.append("id\ttag\tpayload\trn\n");
                long expectedRank = 19_201;
                for (int id = 1; id <= 24_001; id++) {
                    if (id % 5 != 0) {
                        expected.append(id).append('\t').append(id % 7).append('\t').append(padding).append(id).append('\t').append(expectedRank--).append('\n');
                    }
                }
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final PlanAnalysis evidence = decodeEvidence(compiler, sqlExecutionContext, query, expected.toString());
                    Assert.assertEquals(19_201, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
            // explicit reads keep the rows by locator, see above and locatorReadLimit, as mapped pages keep their row ids
            final long limit = locatorReadLimit(engine, 8L << 20, new LocatedRows("win_payload").skipping("tag", "payload").emitting(1, "tag", "payload"));
            keepWideFileValues();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        execute("alter table win_payload convert partition to parquet where ts < '2024-01-01T02'");
                    }
                    // the rows of an emitted batch may lie in two row groups, whose chunks a read back holds at once
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, pass == 1 ? parquetReadLimit(sqlExecutionContext, "win_payload", limit, 2) : limit);
                    try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        long rank = 19201;
                        for (int id = 1; id <= 24001; id++) {
                            if (id % 5 != 0) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(id, record.getLong(0));
                                TestUtils.assertEquals(Integer.toString(id % 7), record.getSymA(1));
                                Assert.assertTrue(Utf8s.equalsAscii(padding + id, record.getVarcharA(2)));
                                Assert.assertEquals(rank--, record.getLong(3));
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowReusesFactoryAfterNewDataAndRejectsStaleSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory streaming = select("SELECT a, row_number() OVER (PARTITION BY s ORDER BY ts) rn, lag(s) OVER (ORDER BY ts) l FROM t");
                    RecordCursorFactory cached = select("SELECT a, rank() OVER (ORDER BY a DESC) r, sum(a) OVER (PARTITION BY s) sa FROM t")
            ) {
                assertFactory("a\trn\tl\n1\t1\t\n", streaming);
                assertFactory("a\tr\tsa\n1\t1\t1.0\n", cached);
                execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 2, 'y'), ('2024-01-02T01:00:00.000000Z', 3, 'x')");
                assertFactory("a\trn\tl\n1\t1\t\n2\t1\tx\n3\t2\ty\n", streaming);
                assertFactory("a\tr\tsa\n1\t3\t4.0\n2\t2\t2.0\n3\t1\t4.0\n", cached);
                execute("TRUNCATE TABLE t");
                assertFactory("a\trn\tl\n", streaming);
                assertFactory("a\tr\tsa\n", cached);
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 5, 'z')");
                assertFactory("a\trn\tl\n5\t1\t\n", streaming);
                assertFactory("a\tr\tsa\n5\t1\t5.0\n", cached);
                execute("ALTER TABLE t ADD COLUMN b INT");
                try (RecordCursor ignored = cached.getCursor(sqlExecutionContext)) {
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
    public void testWindowRowNumberAndCountStarAgree() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 32_768;
            execute("""
                    CREATE TABLE counters AS (
                        SELECT (x % 32768)::INT k, (x / 32768)::INT v, x::TIMESTAMP ts
                        FROM long_sequence(98304)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM counters WINDOW w AS (PARTITION BY k ORDER BY ts)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String calls : new String[]{"row_number() OVER w, count(*) OVER w", "count(*) OVER w, row_number() OVER w"}) {
                    try (RecordCursorFactory factory = select("SELECT " + calls + window)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int rows = 0;
                            while (cursor.hasNext()) {
                                final long expected = 1 + rows++ / partitions;
                                Assert.assertEquals(expected, record.getLong(0));
                                Assert.assertEquals(expected, record.getLong(1));
                            }
                            Assert.assertEquals(3 * partitions, rows);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // Sort and scatter peer rows in both projection orders. A finite frame, a nullable input and an
            // unordered whole-partition count each have different semantics from the row's position.
            final int m = 24;
            final String[] subTsT = new String[m];
            final int[] subK = new int[m];
            final int[] subPeer = new int[m];
            final boolean[] subDNull = new boolean[m];
            final StringSink tsSink = new StringSink();
            int idx = 0;
            for (int x = 1; x <= 98_304; x++) {
                final int k = x % 32_768;
                if (k < 8) {
                    final int v = x / 32_768;
                    tsSink.clear();
                    MicrosTimestampDriver.INSTANCE.append(tsSink, x);
                    subTsT[idx] = tsSink.toString();
                    subK[idx] = k;
                    subPeer[idx] = v % 2;
                    subDNull[idx] = v == 1;
                    idx++;
                }
            }
            Assert.assertEquals(m, idx);
            final int[][] partsW = RefWindow.partitionAndSort(m, r -> subK[r], (a, b) -> Integer.compare(subPeer[b], subPeer[a]));
            final int[][] partsK = RefWindow.partition(m, r -> subK[r]);
            final String[] rnCol = RefWindow.rowNumber(m, partsW);
            final String[] cntWCol = RefWindow.countStar(m, partsW, RefWindow.Frame.running(), null);
            final String[] cntDCol = RefWindow.countCol(m, partsW, RefWindow.Frame.running(), null, subDNull);
            final String[] cnt1PCol = RefWindow.countStar(m, partsW, RefWindow.Frame.rows(-1, 0), null);
            final String[] cntPartCol = RefWindow.countStar(m, partsK, RefWindow.Frame.whole(), null);
            final String sorted = " FROM (SELECT ts, k, v % 2 peer, CASE WHEN v = 1 THEN NULL::INT ELSE v END d FROM counters WHERE k < 8)"
                    + " WINDOW w AS (PARTITION BY k ORDER BY peer DESC)";
            assertBatchExact("SELECT ts, row_number() OVER w, count(*) OVER w, count(d) OVER w,"
                            + " count(*) OVER (PARTITION BY k ORDER BY peer DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),"
                            + " count(*) OVER (PARTITION BY k)" + sorted,
                    buildTable("ts\trow_number\tcount\tcount1\tcount2\tcount3", m,
                            subTsT, rnCol, cntWCol, cntDCol, cnt1PCol, cntPartCol));
            assertBatchExact("SELECT ts, count(*) OVER w, row_number() OVER w, count(d) OVER w,"
                            + " count(*) OVER (PARTITION BY k ORDER BY peer DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),"
                            + " count(*) OVER (PARTITION BY k)" + sorted,
                    buildTable("ts\tcount\trow_number\tcount1\tcount2\tcount3", m,
                            subTsT, cntWCol, rnCol, cntDCol, cnt1PCol, cntPartCol));
        });
    }

    @Test
    public void testWindowRunningSumAndAverageAddTheRowsInOrder() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 50_000;
            execute("""
                    CREATE TABLE shared_sums AS (
                        SELECT (x % 50000)::INT k, CASE (x - 1) / 50000
                            WHEN 0 THEN NULL::DOUBLE WHEN 1 THEN 1e16 WHEN 2 THEN -1e16 ELSE 0.1 END d,
                            x::TIMESTAMP ts FROM long_sequence(200000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM shared_sums WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean sumFirst : new boolean[]{true, false}) {
                    final String calls = sumFirst ? "sum(d) OVER w, avg(d) OVER w" : "avg(d) OVER w, sum(d) OVER w";
                    try (RecordCursorFactory factory = select("SELECT k, d, " + calls + window)) {
                        final double[] sums = new double[partitions];
                        final int[] counts = new int[partitions];
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int rows = 0;
                            while (cursor.hasNext()) {
                                final int key = record.getInt(0);
                                final double value = record.getDouble(1);
                                if (Double.isFinite(value)) {
                                    sums[key] += value;
                                    counts[key]++;
                                }
                                final double sum = counts[key] == 0 ? Double.NaN : sums[key];
                                Assert.assertEquals(Double.doubleToRawLongBits(sum), Double.doubleToRawLongBits(record.getDouble(sumFirst ? 2 : 3)));
                                Assert.assertEquals(Double.doubleToRawLongBits(counts[key] == 0 ? Double.NaN : sum / counts[key]),
                                        Double.doubleToRawLongBits(record.getDouble(sumFirst ? 3 : 2)));
                                rows++;
                            }
                            Assert.assertEquals(4 * partitions, rows);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowSortDistributesUniqueKeys() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-window-sort", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final Thread owner = Thread.currentThread();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final AtomicBoolean hasWorker = new AtomicBoolean();
            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getState(long millis, long fd) {
                    if (Thread.currentThread() != owner) {
                        hasWorker.set(true);
                    }
                    return super.getState(millis, fd);
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, "select x, row_number() over (order by x desc) r from long_sequence(300_000)", context);
                 RecordCursor cursor = factory.getCursor(context)) {
                for (int i = 1; i <= 300_000; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(i, cursor.getRecord().getLong(0));
                    Assert.assertEquals(300_001 - i, cursor.getRecord().getLong(1));
                }
                Assert.assertFalse(cursor.hasNext());
                Assert.assertTrue("window sorting ran entirely on the query owner", hasWorker.get());
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testWindowSortsLargePartitionInParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // a partition of 90_000 rows, more than the 65_536 that one thread takes through all rounds, and nine of 1_111
            final String input = "(SELECT x::TIMESTAMP ts, CASE WHEN x % 10 = 0 THEN x % 9 ELSE 100 END::INT k, (x * 7_919) % 130_011 v "
                    + "FROM long_sequence(100_000))";
            final String partitioned = "SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY v DESC ROWS 2 PRECEDING) s, "
                    + "row_number() OVER (PARTITION BY k ORDER BY v) rn FROM " + input;
            final String unpartitioned = "SELECT ts, k, sum(v) OVER (ORDER BY v DESC ROWS 2 PRECEDING) s, row_number() OVER (ORDER BY v) rn FROM "
                    + input + " WHERE k = 100";

            // All 100_000 v values are distinct in [0, 130_010] since gcd(7_919, 130_011) == 1.
            final int totalRows = 100_000;
            final int mod = 130_011;
            final int[] vToX = new int[mod];
            Arrays.fill(vToX, -1);
            final int[] kByX = new int[totalRows + 1];
            final int[] vByX = new int[totalRows + 1];
            for (int x = 1; x <= totalRows; x++) {
                final int k = (x % 10 == 0) ? (x % 9) : 100;
                final int v = (int) ((x * 7_919L) % mod);
                kByX[x] = k;
                vByX[x] = v;
                vToX[v] = x;
            }
            // Assign row_number() OVER (PARTITION BY k ORDER BY v ASC) by scanning v ascending
            final int[] rnByX = new int[totalRows + 1];
            final int[] rnCount = new int[101];
            for (int v = 0; v < mod; v++) {
                final int x = vToX[v];
                if (x >= 0) {
                    rnByX[x] = ++rnCount[kByX[x]];
                }
            }
            // Assign sum(v) OVER (PARTITION BY k ORDER BY v DESC ROWS 2 PRECEDING) by scanning v descending
            final long[] sumByX = new long[totalRows + 1];
            final long[] prev1 = new long[101];
            final long[] prev2 = new long[101];
            for (int v = mod - 1; v >= 0; v--) {
                final int x = vToX[v];
                if (x >= 0) {
                    final int k = kByX[x];
                    sumByX[x] = v + prev1[k] + prev2[k];
                    prev2[k] = prev1[k];
                    prev1[k] = v;
                }
            }
            final StringBuilder expK100 = new StringBuilder(90_000 * 48);
            final StringBuilder expAll = new StringBuilder(totalRows * 48);
            expK100.append("ts\tk\ts\trn\n");
            expAll.append("ts\tk\ts\trn\n");
            final StringSink tsSink = new StringSink();
            for (int x = 1; x <= totalRows; x++) {
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, x);
                final int k = kByX[x];
                expAll.append(tsSink).append('\t').append(k).append('\t').append(sumByX[x]).append(".0\t").append(rnByX[x]).append('\n');
                if (k == 100) {
                    expK100.append(tsSink).append("\t100\t").append(sumByX[x]).append(".0\t").append(rnByX[x]).append('\n');
                }
            }
            final String expectedK100 = expK100.toString();
            final String expectedAll = expAll.toString();

            // the rounds that have more than two tasks, as only those of a sort do here
            final AtomicInteger sortRounds = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, task, tasks) -> {
                if (task == 0 && tasks > 2) {
                    sortRounds.incrementAndGet();
                }
            });
            try {
                // the whole input of a window sorts in parallel, and so does its only partition, and one beside small ones; how
                // many rounds that takes depends on the rows that each driver happened to read
                final String[][] cases = {
                        {unpartitioned, expectedK100},
                        {partitioned + " WHERE k = 100", expectedK100},
                        {partitioned, expectedAll}
                };
                for (String[] testCase : cases) {
                    sortRounds.set(0);
                    assertParallelBatch(compiler, context, testCase[0], testCase[1]);
                    Assert.assertTrue(testCase[0], sortRounds.get() > 0);
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    @Test
    public void testWindowSplitPayloadOfParquetFramesIsFetchedByRowId() throws Exception {
        // a materialized window over the scan of the execution's segment keeps the rows of decoded frames by scan row
        // id and fetches their payload as it emits them, a decode of each of the two Parquet partitions, one row group
        // each, whatever the order of its windows, and over an input that computes other columns too
        keepWideFileValues();
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, rnd_double() d, rpad((x % 9)::VARCHAR, 600, 'p')::VARCHAR payload,
                            timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T04'", context);
            final RefTable t = loadTable(compiler, context, "SELECT id, k, d, payload FROM t");
            final int n = t.rowCount;
            final long[] id = t.longs("id");
            final String[] idT = t.text("id");
            final long[] k = t.longs("k");
            final double[] d = t.doubles("d");
            final String[] payload = t.text("payload");

            final int[][] partsKD = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> RefWindow.cmpDouble(d[a], d[b], true));
            final String exp0 = buildTable("id\tpayload\trn", n, idT, payload, RefWindow.rowNumber(n, partsKD));

            final int[][] partsDDesc = RefWindow.partitionAndSort(n, null, (a, b) -> RefWindow.cmpDouble(d[a], d[b], false));
            final String exp1 = buildTable("id\tpayload\tr", n, idT, payload,
                    RefWindow.rank(n, partsDDesc, (a, b) -> RefWindow.peerDouble(d[a], d[b], false) ? 0 : 1));

            final IntList keep3 = new IntList();
            for (int r = 0; r < n; r++) {
                if (id[r] % 3L != 0L) {
                    keep3.add(r);
                }
            }
            final int m3 = keep3.size();
            final String[] q3IdT = new String[m3];
            final String[] q3Payload = new String[m3];
            final long[] q3K = new long[m3];
            final double[] q3D = new double[m3];
            for (int i = 0; i < m3; i++) {
                final int r = keep3.getQuick(i);
                q3IdT[i] = idT[r];
                q3Payload[i] = payload[r];
                q3K[i] = k[r];
                q3D[i] = d[r];
            }
            final int[][] parts3KD = RefWindow.partitionAndSort(m3, r -> q3K[r], (a, b) -> RefWindow.cmpDouble(q3D[a], q3D[b], true));
            final String exp2 = buildTable("id\tpayload\trn", m3, q3IdT, q3Payload, RefWindow.rowNumber(m3, parts3KD));

            final double[] d2 = new double[n];
            for (int r = 0; r < n; r++) {
                d2[r] = d[r] * 2.0;
            }
            final int[][] partsKD2 = RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> RefWindow.cmpDouble(d2[a], d2[b], true));
            final String exp3 = buildTable("id\tpayload\trn", n, idT, payload, RefWindow.rowNumber(n, partsKD2));

            final String[][] cases = {
                    {"SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM t", exp0},
                    {"SELECT id, payload, rank() OVER (ORDER BY d DESC) r FROM t", exp1},
                    {"SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM t WHERE id % 3 <> 0", exp2},
                    {"SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM (SELECT id, k, d * 2 d, payload FROM t)", exp3}
            };
            for (String[] testCase : cases) {
                final PlanAnalysis evidence = decodeEvidence(compiler, context, testCase[0], testCase[1]);
                // a read back from the files decodes the rows of the first batch in a row group alone, and the row group whole
                // for the next one
                final long decodes = evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES);
                Assert.assertTrue(testCase[0] + " decodes " + decodes, decodes >= 2 && decodes <= (isExplicitRead() ? 4 : 2));
            }
        });
    }

    @Test
    public void testWindowSplitSortTiesOverBackwardScanFollowEachPlansFrames() throws Exception {
        // Over a backward scan, rows of equal sort keys come in row-id order: the frames of the scan in
        // scan order, rows ascending within a frame. How the scan cuts its frames belongs to the plan: a serial
        // scan cuts whole partitions and a parallel filter a frame per worker. The plan's order class
        // compares the runs of equal keys as multisets (doc 03).
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 0);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String serial = "SELECT id, k FROM (SELECT * FROM (SELECT * FROM t ORDER BY ts DESC) LIMIT 15_000) ORDER BY k";
            final String parallel = "SELECT id, k FROM (SELECT * FROM (SELECT * FROM t WHERE id > 0 ORDER BY ts DESC) LIMIT 15_000) ORDER BY k";
            final String batchSerial = printBatch(compiler, context, serial);
            final String batchParallel = printBatch(compiler, context, parallel);
            // id 18_004 opens the latest partition's run of k = 0 in whole partitions, 19_005 its last frame of four
            Assert.assertTrue(Chars.startsWith(batchSerial, "id\tk\n18004\t0\n"));
            Assert.assertTrue(Chars.startsWith(batchParallel, "id\tk\n19005\t0\n"));
            for (String output : new String[]{batchSerial, batchParallel}) {
                final String[] lines = output.split("\n");
                Assert.assertEquals("id\tk", lines[0]);
                Assert.assertEquals(15_001, lines.length);
                final boolean[] seen = new boolean[15_000];
                int prevK = 0;
                for (int i = 1; i < lines.length; i++) {
                    final int tab = lines[i].indexOf('\t');
                    final int id = Integer.parseInt(lines[i].substring(0, tab));
                    final int k = Integer.parseInt(lines[i].substring(tab + 1));
                    Assert.assertTrue("id out of range: " + id, id >= 5_001 && id <= 20_000);
                    Assert.assertEquals(id % 7, k);
                    Assert.assertTrue("k decreased at row " + i, k >= prevK);
                    Assert.assertFalse("duplicate id: " + id, seen[id - 5_001]);
                    seen[id - 5_001] = true;
                    prevK = k;
                }
            }
            final String limit40 = printBatch(compiler, context, serial + " LIMIT 40");
            final String limitNeg40 = printBatch(compiler, context, serial + " LIMIT -40");
            for (int pass = 0; pass < 2; pass++) {
                final String output = pass == 0 ? limit40 : limitNeg40;
                final int expectedK = pass == 0 ? 0 : 6;
                final String[] lines = output.split("\n");
                Assert.assertEquals("id\tk", lines[0]);
                Assert.assertEquals(41, lines.length);
                final LongHashSet seen = new LongHashSet();
                for (int i = 1; i < lines.length; i++) {
                    final int tab = lines[i].indexOf('\t');
                    final int id = Integer.parseInt(lines[i].substring(0, tab));
                    final int k = Integer.parseInt(lines[i].substring(tab + 1));
                    Assert.assertTrue("id out of range: " + id, id >= 5_001 && id <= 20_000);
                    Assert.assertEquals(expectedK, k);
                    Assert.assertEquals(expectedK, id % 7);
                    Assert.assertTrue("duplicate id: " + id, seen.add(id));
                }
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompilerImpl planCompiler = new SqlCompilerImpl(engine)) {
                for (String sql : new String[]{serial, parallel, serial + " LIMIT 40", serial + " LIMIT -40"}) {
                    try (RecordCursorFactory ignored = planCompiler.compile(sql, context).getRecordCursorFactory()) {
                        Assert.assertEquals(sql, PlanOrder.Mode.KEYS, PlanOrder.of(planCompiler.getPlanForTesting()).mode);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowStepsMultiStepOmittedPassThroughColumns() throws Exception {
        // Multi-step window query (two distinct PARTITION BY specs) whose outer query omits pass-through SYMBOL and
        // VARCHAR columns, exercising WindowSteps.slotsAfter and WindowSteps.lateColumns with omittedOutputs.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE win_omit (
                        ts TIMESTAMP,
                        k1 INT,
                        k2 INT,
                        sym SYMBOL,
                        payload VARCHAR,
                        x LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO win_omit
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 10_000_000L)::TIMESTAMP,
                        (x % 5)::INT,
                        (x % 7)::INT,
                        'sym_' || (x % 13),
                        'payload_' || rpad(x::VARCHAR, 80, '.'),
                        x
                    FROM long_sequence(4_000)""");
            final long[] runK1 = new long[5];
            final long[] runK2 = new long[7];
            final long[] cntK2 = new long[7];
            double sumW1 = 0.0;
            double sumW2 = 0.0;
            final double[] sumW1ByK1 = new double[5];
            final long[] maxC2ByK1 = new long[5];
            for (int x = 1; x <= 4_000; x++) {
                final int k1 = x % 5;
                final int k2 = x % 7;
                runK1[k1] += x;
                runK2[k2] += x;
                cntK2[k2]++;
                sumW1 += runK1[k1];
                sumW2 += runK2[k2];
                sumW1ByK1[k1] += runK1[k1];
                if (cntK2[k2] > maxC2ByK1[k1]) {
                    maxC2ByK1[k1] = cntK2[k2];
                }
            }
            assertBatchExact(
                    "SELECT count(), sum(w1), sum(w2) FROM ("
                            + "SELECT sym, payload, sum(x) OVER (PARTITION BY k1 ORDER BY ts) w1, "
                            + "sum(x) OVER (PARTITION BY k2 ORDER BY ts) w2 FROM win_omit)",
                    "count\tsum\tsum1\n4000\t" + formatDouble(sumW1) + "\t" + formatDouble(sumW2) + "\n"
            );
            final StringBuilder q2Exp = new StringBuilder("k1\tsum\tmax\n");
            for (int k1 = 0; k1 < 5; k1++) {
                q2Exp.append(k1).append('\t').append(formatDouble(sumW1ByK1[k1])).append('\t').append(maxC2ByK1[k1]).append('\n');
            }
            assertBatchExact(
                    "SELECT k1, sum(w1), max(w2) FROM ("
                            + "SELECT k1, sym, payload, sum(x) OVER (PARTITION BY k1 ORDER BY ts) w1, "
                            + "count() OVER (PARTITION BY k2 ORDER BY ts) w2 FROM win_omit) ORDER BY k1",
                    q2Exp.toString()
            );
        });
    }

    @Test
    public void testWindowStreamHoldsOneStatePerPartition() throws Exception {
        // a streamed window keeps one state per partition, so twice the rows of the same partitions hold no more memory,
        // and four times the partitions do
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 33);
            try {
                final long[] held = new long[3];
                final int[][] shapes = {{200_000, 50_000}, {400_000, 50_000}, {200_000, 200_000}};
                for (int s = 0; s < shapes.length; s++) {
                    final int rows = shapes[s][0];
                    final int partitions = shapes[s][1];
                    execute("CREATE TABLE wparts" + s + " AS (SELECT x % " + partitions + " h, rnd_double() d, timestamp_sequence(0, 1_000) ts FROM long_sequence(" + rows + ")) "
                            + "TIMESTAMP(ts) PARTITION BY DAY");
                    final String window = " OVER (PARTITION BY h ORDER BY ts)";
                    final String sql = "SELECT h, row_number()" + window + " r, rank()" + window + " k, lag(d)" + window + " l, lag(d, 1, -1.0)" + window + " m FROM wparts" + s;
                    held[s] = windowFrameHeldBytes(sql, rows);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = select(sql);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final Record record = cursor.getRecord();
                        int row = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(row++ / partitions + 1, record.getLong(1));
                            Assert.assertEquals(record.getLong(1), record.getLong(2));
                            if (record.getLong(1) == 1) {
                                Assert.assertTrue(Double.isNaN(record.getDouble(3)));
                                Assert.assertEquals(-1.0, record.getDouble(4), 0.0);
                            } else {
                                Assert.assertEquals(record.getDouble(3), record.getDouble(4), 0.0);
                            }
                        }
                        Assert.assertEquals(rows, row);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                Assert.assertTrue(held[1] - held[0] + " bytes", held[1] - held[0] <= 64 * 1024);
                // a row number, a rank with the number of its row and two values take 40 bytes at least
                Assert.assertTrue(held[2] - held[0] + " bytes", held[2] - held[0] >= 40 * 150_000);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testWindowSymbolResultsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            final RefTable at = loadTable("SELECT ts, a_symbol, a_int, a_boolean, a_varchar FROM all_types");
            final int n = at.rowCount;
            final long[] ts = at.longs("ts");
            final String[] tsT = at.text("ts");
            final String[] aSym = at.text("a_symbol");
            final boolean[] aSymNull = at.nulls("a_symbol");
            final long[] aInt = at.longs("a_int");
            final boolean[] aIntNull = at.nulls("a_int");
            final long[] aBool = at.longs("a_boolean");
            final String[] aVar = at.text("a_varchar");
            final boolean[] aVarNull = at.nulls("a_varchar");

            // 1. WHERE l = a_symbol (in QuestDB, NULL = NULL evaluates to true for SYMBOL = SYMBOL)
            final StringBuilder q1 = new StringBuilder("ts\ta_symbol\tl\n");
            for (int r = 0; r < n; r++) {
                final boolean lNull = (r == 0) || aSymNull[r - 1];
                final String lVal = lNull ? "" : aSym[r - 1];
                final boolean eq = (lNull && aSymNull[r]) || (!lNull && !aSymNull[r] && lVal.equals(aSym[r]));
                if (eq) {
                    q1.append(tsT[r]).append('\t').append(aSym[r]).append('\t').append(lVal).append('\n');
                }
            }
            assertBatch("SELECT * FROM (SELECT ts, a_symbol, lag(a_symbol) OVER (ORDER BY ts) l FROM all_types) WHERE l = a_symbol",
                    q1.toString(), "ts");

            // 2. lead(a_symbol, 2) OVER (ORDER BY a_int, ts) WHERE l IN ('a', 'bb') OR l IS NULL
            final int[] ordIntTs = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = RefWindow.cmpLong(aInt[a], aInt[b], true);
                return c != 0 ? c : Long.compare(ts[a], ts[b]);
            });
            final String[] lead2Val = new String[n];
            final boolean[] lead2Null = new boolean[n];
            for (int i = 0; i < n; i++) {
                final int r = ordIntTs[i];
                if (i + 2 < n && !aSymNull[ordIntTs[i + 2]]) {
                    lead2Val[r] = aSym[ordIntTs[i + 2]];
                } else {
                    lead2Val[r] = "";
                    lead2Null[r] = true;
                }
            }
            final StringBuilder q2 = new StringBuilder("ts\tl\n");
            for (int r = 0; r < n; r++) {
                if (lead2Null[r] || "a".equals(lead2Val[r]) || "bb".equals(lead2Val[r])) {
                    q2.append(tsT[r]).append('\t').append(lead2Val[r]).append('\n');
                }
            }
            assertBatch("SELECT * FROM (SELECT ts, lead(a_symbol, 2) OVER (ORDER BY a_int, ts) l FROM all_types) WHERE l IN ('a', 'bb') OR l IS NULL",
                    q2.toString(), "ts");

            // 3. GROUP BY l over lag(a_symbol) OVER (PARTITION BY a_boolean ORDER BY ts)
            final Map<String, Long> q3Counts = new HashMap<>();
            for (int[] part : RefWindow.partition(n, r -> aBool[r])) {
                for (int i = 0; i < part.length; i++) {
                    final String key = (i == 0 || aSymNull[part[i - 1]]) ? null : aSym[part[i - 1]];
                    q3Counts.merge(key, 1L, Long::sum);
                }
            }
            final StringBuilder q3 = new StringBuilder("l\tc\n");
            for (Map.Entry<String, Long> entry : q3Counts.entrySet()) {
                q3.append(entry.getKey() == null ? "" : entry.getKey()).append('\t').append(entry.getValue()).append('\n');
            }
            assertBatchUnordered("SELECT l, count() c FROM (SELECT lag(a_symbol) OVER (PARTITION BY a_boolean ORDER BY ts) l FROM all_types)", q3.toString());

            // 4. GROUP BY l over lead(a_symbol) OVER (ORDER BY a_varchar)
            // lead() over sorted ORDER BY a_varchar mirrors to lag() over ORDER BY a_varchar DESC (UTF-8 order)
            final int[] ordVarDesc = RefWindow.sortedOrder(n, (a, b) -> RefWindow.cmpVarchar(aVar[a], aVarNull[a], aVar[b], aVarNull[b], false));
            final Map<String, Long> q4Counts = new HashMap<>();
            for (int i = 0; i < n; i++) {
                final String key = (i == 0 || aSymNull[ordVarDesc[i - 1]]) ? null : aSym[ordVarDesc[i - 1]];
                q4Counts.merge(key, 1L, Long::sum);
            }
            final StringBuilder q4 = new StringBuilder("l\tc\n");
            for (Map.Entry<String, Long> entry : q4Counts.entrySet()) {
                q4.append(entry.getKey() == null ? "" : entry.getKey()).append('\t').append(entry.getValue()).append('\n');
            }
            assertBatchUnordered("SELECT l, count() c FROM (SELECT lead(a_symbol) OVER (ORDER BY a_varchar) l FROM all_types)", q4.toString());

            // 5. lag(a_symbol, 3) IGNORE NULLS OVER (ORDER BY ts) ORDER BY l, ts
            final String[] lag3Ign = new String[n];
            final List<String> nonNullSyms = new ArrayList<>(n);
            for (int r = 0; r < n; r++) {
                final int sz = nonNullSyms.size();
                lag3Ign[r] = sz >= 3 ? nonNullSyms.get(sz - 3) : null;
                if (!aSymNull[r]) {
                    nonNullSyms.add(aSym[r]);
                }
            }
            final int[] ordLTs = RefWindow.sortedOrder(n, (a, b) -> {
                final int c = RefWindow.cmpStr(lag3Ign[a], lag3Ign[a] == null, lag3Ign[b], lag3Ign[b] == null, true);
                return c != 0 ? c : Long.compare(ts[a], ts[b]);
            });
            final StringBuilder q5 = new StringBuilder("ts\tl\n");
            for (int r : ordLTs) {
                q5.append(tsT[r]).append('\t').append(lag3Ign[r] == null ? "" : lag3Ign[r]).append('\n');
            }
            assertBatch("SELECT ts, l FROM (SELECT ts, lag(a_symbol, 3) IGNORE NULLS OVER (ORDER BY ts) l FROM all_types) ORDER BY l, ts",
                    q5.toString(), null);

            // 6. nested lag over a_int::symbol
            final StringBuilder q6 = new StringBuilder("ts\tl\tll\n");
            for (int r = 0; r < n; r++) {
                final String l = (r < 1 || aIntNull[r - 1]) ? "" : Long.toString(aInt[r - 1]);
                final String ll = (r < 2 || aIntNull[r - 2]) ? "" : Long.toString(aInt[r - 2]);
                q6.append(tsT[r]).append('\t').append(l).append('\t').append(ll).append('\n');
            }
            assertBatch("SELECT ts, l, lag(l) OVER (ORDER BY ts) ll FROM (SELECT ts, lag(a_int::symbol) OVER (ORDER BY ts) l FROM all_types)",
                    q6.toString(), "ts");
        });
    }

    @Test
    public void testWindowUnderSortByOtherTimestampMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c1 TIMESTAMP, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-02-07', 1, '2024-01-01T00:00'),
                    ('2024-01-03', 2, '2024-01-01T01:00'),
                    (null, 3, '2024-01-02T02:00'),
                    ('2024-01-02', 4, '2024-01-02T03:00')
                    """);
            assertBatch("SELECT v, c1, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1", """
                    v	c1	rn
                    3		3
                    4	2024-01-02T00:00:00.000000Z	4
                    2	2024-01-03T00:00:00.000000Z	2
                    1	2024-02-07T00:00:00.000000Z	1
                    """, "c1");
            assertBatch("SELECT v, c1, rank() OVER (ORDER BY ts) rn FROM t ORDER BY c1, v LIMIT 2", """
                    v	c1	rn
                    3		3
                    4	2024-01-02T00:00:00.000000Z	4
                    """, "c1");
            assertBatch("SELECT v, c1, ts, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1 LIMIT 2", """
                    v	c1	ts	rn
                    3		2024-01-02T02:00:00.000000Z	3
                    4	2024-01-02T00:00:00.000000Z	2024-01-02T03:00:00.000000Z	4
                    """, "c1");
            assertBatch("SELECT v, c1, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1 LIMIT 2", """
                    v	c1	rn
                    3		3
                    4	2024-01-02T00:00:00.000000Z	4
                    """, "c1");
        });
    }

    private void assertBatchFollowingRowsFr(String table, RefTable data, @Nullable String partition, long preceding, long following) throws Exception {
        final String partitionBy = partition == null ? "" : "PARTITION BY " + partition + " ";
        final String frameSql = "ROWS BETWEEN " + (preceding < 0 ? "UNBOUNDED PRECEDING" : preceding == 0 ? "CURRENT ROW" : preceding + " PRECEDING")
                + " AND " + (following == 0 ? "CURRENT ROW" : following == Long.MAX_VALUE ? "UNBOUNDED FOLLOWING" : following + " FOLLOWING");
        final StringBuilder window = new StringBuilder("SELECT ts");
        final StringBuilder header = new StringBuilder("ts");
        for (int i = 0; i < FOLLOWING_ROWS_CALLS.length; i++) {
            window.append(", ").append(FOLLOWING_ROWS_CALLS[i][0]).append(" OVER w f").append(i);
            header.append("\tf").append(i);
        }
        window.append(" FROM ").append(table).append(" WINDOW w AS (").append(partitionBy).append("ORDER BY ts ").append(frameSql).append(')');
        final int n = data.rowCount;
        final String[] pText = data.text("p");
        final boolean[] pNulls = data.nulls("p");
        final int[][] parts = RefWindow.partition(n, partition == null ? null : r -> pNulls[r] ? null : pText[r]);
        final RefWindow.Frame frame = RefWindow.Frame.rows(preceding < 0 ? Long.MIN_VALUE : -preceding, following);
        final double[] vs = data.doubles("v");
        final boolean[] vNulls = data.nulls("v");
        final String[] vText = data.text("v");
        final long[] ls = data.longs("l");
        final boolean[] lNulls = data.nulls("l");
        final String[] lText = data.text("l");
        final BigDecimal[] ds = data.decimals("d");
        final String[][] cols = {
                data.text("ts"),
                RefWindow.sumDouble(n, parts, frame, null, vs),
                RefWindow.avgDouble(n, parts, frame, null, vs),
                RefWindow.countCol(n, parts, frame, null, vNulls),
                RefWindow.countStar(n, parts, frame, null),
                RefWindow.minMaxDouble(n, parts, frame, null, vs, false),
                RefWindow.minMaxDouble(n, parts, frame, null, vs, true),
                RefWindow.firstValue(n, parts, frame, null, false, vNulls, vText, "null"),
                RefWindow.lastValue(n, parts, frame, null, false, vNulls, vText, "null"),
                RefWindow.nthValue(n, parts, frame, null, 2, false, vNulls, vText, "null"),
                RefWindow.decimalSum(n, parts, frame, null, ds, 2),
                RefWindow.minMaxLong(n, parts, frame, null, ls, false),
                RefWindow.minMaxLong(n, parts, frame, null, ls, true),
                RefWindow.countCol(n, parts, frame, null, lNulls),
                RefWindow.firstValue(n, parts, frame, null, false, lNulls, lText, "null"),
                RefWindow.lastValue(n, parts, frame, null, false, lNulls, lText, "null")
        };
        assertBatch(window.toString(), buildTable(header.toString(), n, cols), "ts");
    }

    private void assertBatchFollowingRowsTy(RefTable ty, boolean partitioned, long preceding, long following) throws Exception {
        final String partitionBy = partitioned ? "PARTITION BY p " : "";
        final String frameSql = "ROWS BETWEEN " + (preceding < 0 ? "UNBOUNDED PRECEDING" : preceding == 0 ? "CURRENT ROW" : preceding + " PRECEDING")
                + " AND " + (following == 0 ? "CURRENT ROW" : following == Long.MAX_VALUE ? "UNBOUNDED FOLLOWING" : following + " FOLLOWING");
        final int n = ty.rowCount;
        final long[] ps = ty.longs("p");
        final int[][] parts = RefWindow.partition(n, partitioned ? r -> ps[r] : null);
        final RefWindow.Frame frame = RefWindow.Frame.rows(preceding < 0 ? Long.MIN_VALUE : -preceding, following);
        final List<String> sqlCalls = new ArrayList<>();
        final List<String[]> cols = new ArrayList<>();
        cols.add(ty.text("ts"));
        for (String c : new String[]{"b", "sh", "i", "l", "f", "dbl"}) {
            final boolean isFloat = c.equals("f") || c.equals("dbl");
            final double[] ds = ty.doubles(c);
            final boolean[] ns = ty.nulls(c);
            sqlCalls.add("sum(" + c + ")");
            cols.add(RefWindow.sumDouble(n, parts, frame, null, ds));
            sqlCalls.add("avg(" + c + ")");
            cols.add(RefWindow.avgDouble(n, parts, frame, null, ds));
            sqlCalls.add("min(" + c + ")");
            cols.add(isFloat ? RefWindow.minMaxDouble(n, parts, frame, null, ds, false) : RefWindow.minMaxLong(n, parts, frame, null, ty.longs(c), false));
            sqlCalls.add("max(" + c + ")");
            cols.add(isFloat ? RefWindow.minMaxDouble(n, parts, frame, null, ds, true) : RefWindow.minMaxLong(n, parts, frame, null, ty.longs(c), true));
            sqlCalls.add("count(" + c + ")");
            cols.add(RefWindow.countCol(n, parts, frame, null, ns));
            final String[] fmt = isFloat ? ty.asDoubleText(c) : ty.text(c);
            sqlCalls.add("first_value(" + c + ")");
            cols.add(RefWindow.firstValue(n, parts, frame, null, false, ns, fmt, "null"));
            sqlCalls.add("last_value(" + c + ")");
            cols.add(RefWindow.lastValue(n, parts, frame, null, false, ns, fmt, "null"));
        }
        final String[] temporalAndDec = {"dt", "t", "tn", "d8", "d16", "d32", "d64", "d128", "d256"};
        final int[] decScales = {-1, -1, -1, 1, 2, 3, 4, 6, 10};
        for (int idx = 0; idx < temporalAndDec.length; idx++) {
            final String c = temporalAndDec[idx];
            final int scale = decScales[idx];
            final boolean[] ns = ty.nulls(c);
            final String[] fmt = ty.text(c);
            if (scale >= 0) {
                final BigDecimal[] dec = ty.decimals(c);
                sqlCalls.add("sum(" + c + ")");
                cols.add(RefWindow.decimalSum(n, parts, frame, null, dec, scale));
                sqlCalls.add("avg(" + c + ")");
                cols.add(RefWindow.decimalAvg(n, parts, frame, null, dec, scale));
                sqlCalls.add("min(" + c + ")");
                cols.add(RefWindow.decimalMinMax(n, parts, frame, null, dec, false));
                sqlCalls.add("max(" + c + ")");
                cols.add(RefWindow.decimalMinMax(n, parts, frame, null, dec, true));
            } else {
                final long[] ls = ty.longs(c);
                final int colType = ty.types[ty.col(c)];
                final boolean isDate = ColumnType.tagOf(colType) == ColumnType.DATE;
                final boolean isNanos = ColumnType.isTimestampNano(colType);
                sqlCalls.add("min(" + c + ")");
                cols.add(RefWindow.minMaxTimestamp(n, parts, frame, null, ls, false, isNanos, isDate));
                sqlCalls.add("max(" + c + ")");
                cols.add(RefWindow.minMaxTimestamp(n, parts, frame, null, ls, true, isNanos, isDate));
            }
            sqlCalls.add("count(" + c + ")");
            cols.add(RefWindow.countCol(n, parts, frame, null, ns));
            sqlCalls.add("first_value(" + c + ")");
            cols.add(RefWindow.firstValue(n, parts, frame, null, false, ns, fmt, ""));
            sqlCalls.add("last_value(" + c + ")");
            cols.add(RefWindow.lastValue(n, parts, frame, null, false, ns, fmt, ""));
            sqlCalls.add("nth_value(" + c + ", 2)");
            cols.add(RefWindow.nthValue(n, parts, frame, null, 2, false, ns, fmt, ""));
        }
        final StringBuilder window = new StringBuilder("SELECT ts");
        final StringBuilder header = new StringBuilder("ts");
        for (int i = 0; i < sqlCalls.size(); i++) {
            window.append(", ").append(sqlCalls.get(i)).append(" OVER w f").append(i);
            header.append("\tf").append(i);
        }
        window.append(" FROM ty WINDOW w AS (").append(partitionBy).append("ORDER BY ts ").append(frameSql).append(')');
        assertBatch(window.toString(), buildTable(header.toString(), n, cols.toArray(new String[0][])), "ts");
    }

    private static String horizonJoinRef(
            long[] mId,
            long[] mTs,
            @Nullable String[] mKey,
            @Nullable boolean[] mKeyNull,
            long[] uId,
            long[] uTs,
            @Nullable String[] uKey,
            @Nullable boolean[] uKeyNull,
            long[] offsets,
            boolean includeTimestamp
    ) {
        final Map<String, IntList> keyRows;
        if (mKey != null) {
            keyRows = new HashMap<>();
            for (int j = 0; j < uTs.length; j++) {
                final String k = uKeyNull[j] ? null : uKey[j];
                keyRows.computeIfAbsent(k, ignored -> new IntList()).add(j);
            }
        } else {
            keyRows = null;
        }
        final StringBuilder sb = new StringBuilder(Math.max(1024, mId.length * offsets.length * 20));
        sb.append(includeTimestamp ? "id\toffset\ttimestamp\tid1\n" : "id\toffset\tid1\n");
        final StringSink tsSink = new StringSink();
        for (int r = 0; r < mId.length; r++) {
            final long id = mId[r];
            final long ts = mTs[r];
            final IntList list = keyRows == null ? null : keyRows.get(mKeyNull[r] ? null : mKey[r]);
            for (long off : offsets) {
                final long target = ts + off;
                final int matchedRow;
                if (keyRows == null) {
                    int lo = 0;
                    int hi = uTs.length;
                    while (lo < hi) {
                        final int mid = (lo + hi) >>> 1;
                        if (uTs[mid] <= target) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    matchedRow = lo - 1;
                } else if (list == null) {
                    matchedRow = -1;
                } else {
                    int lo = 0;
                    int hi = list.size();
                    while (lo < hi) {
                        final int mid = (lo + hi) >>> 1;
                        if (uTs[list.getQuick(mid)] <= target) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    matchedRow = lo > 0 ? list.getQuick(lo - 1) : -1;
                }
                sb.append(id).append('\t').append(off).append('\t');
                if (includeTimestamp) {
                    tsSink.clear();
                    MicrosTimestampDriver.INSTANCE.append(tsSink, target);
                    sb.append(tsSink).append('\t');
                }
                if (matchedRow >= 0) {
                    sb.append(uId[matchedRow]);
                } else {
                    sb.append("null");
                }
                sb.append('\n');
            }
        }
        return sb.toString();
    }

    // ---- Batch-only execution and independent Java reference helpers ----

    private String printBatch(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static String printBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return printRows(compiler, context, sql, QueryEngine.BATCH);
    }

    private static void assertParallelBatch(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int i = 0; i < 2; i++) {
                actual.clear();
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                TestUtils.assertEquals(sql, expected, actual);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertParallelBatchWithStatistics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            String... statistics
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int i = 0; i < 2; i++) {
                actual.clear();
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                assertRowsWithStatistics(sql, expected, actual, statistics);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchExact(String sql, String expected) throws Exception {
        TestUtils.assertEquals(sql, expected, printBatch(sql));
    }

    private void assertBatchWithStatistics(String sql, String expected, String... statistics) throws Exception {
        assertRowsWithStatistics(sql, expected, printBatch(sql), statistics);
    }

    private void assertBatchWithStatisticsTolerance(String sql, String expected, double tolerance, String... statistics) throws Exception {
        final String actual = printBatch(sql);
        final String[] expectedRows = expected.split("\n");
        final String[] actualRows = actual.split("\n");
        Assert.assertEquals(sql, expectedRows[0], actualRows[0]);
        Assert.assertEquals(sql, expectedRows.length, actualRows.length);
        final String[] names = expectedRows[0].split("\t");
        for (int row = 1; row < expectedRows.length; row++) {
            final String[] expectedCells = expectedRows[row].split("\t", -1);
            final String[] actualCells = actualRows[row].split("\t", -1);
            for (int c = 0; c < names.length; c++) {
                final String e = expectedCells[c];
                final String a = actualCells[c];
                if (!e.equals(a)) {
                    final String message = names[c] + " of row " + row + " in " + sql;
                    if (Arrays.stream(statistics).noneMatch(names[c]::startsWith) || e.equals("null") || a.equals("null")) {
                        Assert.assertEquals(message, e, a);
                    }
                    final double value = Double.parseDouble(e);
                    final double colTol = names[c].equals("corr_df") ? tolerance : 1e-9;
                    Assert.assertEquals(message, value, Double.parseDouble(a), colTol * Math.max(Math.abs(value), 1));
                }
            }
        }
    }

    private void assertBatchFails(String sql, String expectedMessage) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
            Assert.fail("expected failure containing [" + expectedMessage + "] for: " + sql);
        } catch (SqlException | CairoException | ImplicitCastException e) {
            TestUtils.assertContains(sql, e.getFlyweightMessage(), expectedMessage);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private String batchFailureWithPosition(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
        } catch (SqlException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (CairoException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (ImplicitCastException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (NumericException e) {
            return e.getFlyweightMessage().toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        throw new AssertionError("expected a failure: " + sql);
    }

    private void assertBatchPendingMatches(String sql, int period, String expected) throws Exception {
        assertBatchPendingMatches(sql, period, expected, TestUtils::assertEquals);
    }

    private void assertBatchPendingMatches(
            String sql,
            int period,
            String expected,
            BiConsumer<String, String> comparison
    ) throws Exception {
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
            comparison.accept(expected, actual.toString());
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

    private void assertBatchWindowValuesOncePerRow(String template, @Nullable Rnd rnd, String... statistics) throws Exception {
        final ObjList<String> values = new ObjList<>();
        final String table = template.replaceAll("(?s).* FROM (\\w+).*", "$1");
        final String reference = Pattern.compile("\\{([^}]*)}").matcher(template).replaceAll(match -> {
            values.add(match.group(1));
            return "v" + values.size();
        }).replace(" FROM " + table, " FROM values_of_rows");
        final Pattern id = Pattern.compile("(pg_catalog\\.)?txid_current\\(\\)");
        int idCount = 0;
        for (int i = 0, n = values.size(); i < n; i++) {
            idCount += id.matcher(values.getQuick(i)).find() ? 1 : 0;
        }
        final String sql = template.replaceAll("[{}]", "");
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int seed : new int[]{621, 77}) {
                if (rnd != null) {
                    rnd.reset(seed, 33);
                }
                final long firstId = TxIDCurrentFunctionFactory.getTxID() + 1;
                final String actual = print(factory);
                final long nextId = TxIDCurrentFunctionFactory.getTxID() + 1;
                final long next = rnd != null ? rnd.nextLong() : 0;

                final StringSink columns = new StringSink();
                for (int i = 0, n = values.size(), ids = 0; i < n; i++) {
                    final Matcher call = id.matcher(values.getQuick(i));
                    final String value = call.find() ? call.replaceAll("(" + (firstId + ids++) + " + (x - 1) * " + idCount + ")") : values.getQuick(i);
                    columns.put(", ").put(value).put(" v").put(i + 1);
                }
                if (rnd != null) {
                    rnd.reset(seed, 33);
                }
                execute("CREATE TABLE values_of_rows AS (SELECT *" + columns + " FROM " + table + ") TIMESTAMP(ts)");
                if (rnd != null) {
                    Assert.assertEquals(sql, rnd.nextLong(), next);
                }
                final String expected = printBatch(reference);
                assertRowsWithStatistics(sql, expected, actual, statistics);
                final String countStr = printBatch("SELECT count() FROM values_of_rows");
                Assert.assertEquals(sql, idCount * Long.parseLong(countStr.split("\n")[1]), nextId - firstId);
                execute("DROP TABLE values_of_rows");
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private RefTable loadTable(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            return RefTable.read(cursor, factory.getMetadata());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static RefTable loadTable(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            return RefTable.read(cursor, factory.getMetadata());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rpad(String str, int len, char fill) {
        final int strLen = str.length();
        if (len <= strLen) {
            return str.substring(strLen - len);
        }
        final StringBuilder sb = new StringBuilder(len);
        sb.append(str);
        for (int i = strLen; i < len; i++) {
            sb.append(fill);
        }
        return sb.toString();
    }

    private static String formatTs(long micros) {
        if (micros == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        MicrosTimestampDriver.INSTANCE.append(sink, micros);
        return sink.toString();
    }

    private static String formatTsNs(long nanos) {
        if (nanos == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        NanosTimestampDriver.INSTANCE.append(sink, nanos);
        return sink.toString();
    }

    private static String formatDate(long millis) {
        if (millis == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        DateFormatUtils.appendDateTime(sink, millis);
        return sink.toString();
    }

    private static String formatDouble(double v) {
        if (!Numbers.isFinite(v)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(v);
        return sink.toString();
    }

    private static String formatDecimal(@Nullable BigDecimal v) {
        return v == null ? "" : v.toPlainString();
    }

    private static String formatDoubleArray(@Nullable double[] arr) {
        if (arr == null) {
            return "null";
        }
        final StringBuilder sb = new StringBuilder();
        sb.append('[');
        for (int i = 0; i < arr.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(formatDouble(arr[i]));
        }
        sb.append(']');
        return sb.toString();
    }

    private static String buildTable(String header, int rowCount, String[]... columns) {
        final StringBuilder sb = new StringBuilder();
        sb.append(header).append('\n');
        for (int r = 0; r < rowCount; r++) {
            for (int c = 0; c < columns.length; c++) {
                if (c > 0) {
                    sb.append('\t');
                }
                sb.append(columns[c][r]);
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static String buildTableOrdered(String header, int[] order, String[]... columns) {
        final StringBuilder sb = new StringBuilder();
        sb.append(header).append('\n');
        for (int r : order) {
            for (int c = 0; c < columns.length; c++) {
                if (c > 0) {
                    sb.append('\t');
                }
                sb.append(columns[c][r]);
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    /**
     * Raw input table snapshot loaded via a plain scan (never window/aggregate/join SQL),
     * used to drive independent plain-Java reference models for tables with random columns.
     */
    private static final class RefTable {
        final int rowCount;
        final int colCount;
        final String[] names;
        final int[] types;
        final String[][] text;
        final long[][] longs;
        final double[][] doubles;
        final BigDecimal[][] decimals;
        final boolean[][] nulls;

        private RefTable(
                int rowCount,
                int colCount,
                String[] names,
                int[] types,
                String[][] text,
                long[][] longs,
                double[][] doubles,
                BigDecimal[][] decimals,
                boolean[][] nulls
        ) {
            this.rowCount = rowCount;
            this.colCount = colCount;
            this.names = names;
            this.types = types;
            this.text = text;
            this.longs = longs;
            this.doubles = doubles;
            this.decimals = decimals;
            this.nulls = nulls;
        }

        static RefTable read(RecordCursor cursor, RecordMetadata metadata) {
            final int colCount = metadata.getColumnCount();
            final String[] names = new String[colCount];
            final int[] types = new int[colCount];
            for (int c = 0; c < colCount; c++) {
                names[c] = metadata.getColumnName(c);
                types[c] = metadata.getColumnType(c);
            }
            final List<String[]> textRows = new ArrayList<>();
            final List<long[]> longRows = new ArrayList<>();
            final List<double[]> doubleRows = new ArrayList<>();
            final List<BigDecimal[]> decRows = new ArrayList<>();
            final List<boolean[]> nullRows = new ArrayList<>();
            final StringSink sink = new StringSink();
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final String[] tr = new String[colCount];
                final long[] lr = new long[colCount];
                final double[] dr = new double[colCount];
                final BigDecimal[] br = new BigDecimal[colCount];
                final boolean[] nr = new boolean[colCount];
                for (int c = 0; c < colCount; c++) {
                    sink.clear();
                    CursorPrinter.printColumn(rec, metadata, c, sink);
                    tr[c] = sink.toString();
                    final short tag = ColumnType.tagOf(types[c]);
                    switch (tag) {
                        case ColumnType.BOOLEAN -> {
                            lr[c] = rec.getBool(c) ? 1L : 0L;
                            dr[c] = lr[c];
                        }
                        case ColumnType.BYTE -> {
                            lr[c] = rec.getByte(c);
                            dr[c] = lr[c];
                        }
                        case ColumnType.SHORT -> {
                            lr[c] = rec.getShort(c);
                            dr[c] = lr[c];
                        }
                        case ColumnType.CHAR -> {
                            final char ch = rec.getChar(c);
                            lr[c] = ch;
                            nr[c] = ch == 0;
                        }
                        case ColumnType.INT -> {
                            final int v = rec.getInt(c);
                            nr[c] = v == Numbers.INT_NULL;
                            lr[c] = nr[c] ? Numbers.LONG_NULL : v;
                            dr[c] = nr[c] ? Double.NaN : v;
                        }
                        case ColumnType.LONG -> {
                            final long v = rec.getLong(c);
                            nr[c] = v == Numbers.LONG_NULL;
                            lr[c] = v;
                            dr[c] = nr[c] ? Double.NaN : v;
                        }
                        case ColumnType.DATE -> {
                            final long v = rec.getDate(c);
                            nr[c] = v == Numbers.LONG_NULL;
                            lr[c] = v;
                        }
                        case ColumnType.TIMESTAMP -> {
                            final long v = rec.getTimestamp(c);
                            nr[c] = v == Numbers.LONG_NULL;
                            lr[c] = v;
                        }
                        case ColumnType.FLOAT -> {
                            final float v = rec.getFloat(c);
                            nr[c] = !Numbers.isFinite(v);
                            dr[c] = v;
                        }
                        case ColumnType.DOUBLE -> {
                            final double v = rec.getDouble(c);
                            nr[c] = !Numbers.isFinite(v);
                            dr[c] = v;
                        }
                        case ColumnType.IPv4 -> {
                            final int v = rec.getIPv4(c);
                            nr[c] = v == Numbers.IPv4_NULL;
                            lr[c] = Integer.toUnsignedLong(v);
                        }
                        case ColumnType.SYMBOL -> nr[c] = rec.getSymA(c) == null;
                        case ColumnType.STRING -> nr[c] = rec.getStrA(c) == null;
                        case ColumnType.VARCHAR -> nr[c] = rec.getVarcharA(c) == null;
                        case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                             ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                            nr[c] = tr[c].isEmpty();
                            if (!nr[c]) {
                                br[c] = new BigDecimal(tr[c]);
                            }
                        }
                        case ColumnType.ARRAY -> nr[c] = tr[c].equals("null");
                        default -> nr[c] = tr[c].isEmpty();
                    }
                }
                textRows.add(tr);
                longRows.add(lr);
                doubleRows.add(dr);
                decRows.add(br);
                nullRows.add(nr);
            }
            final int rowCount = textRows.size();
            final String[][] text = new String[colCount][rowCount];
            final long[][] longs = new long[colCount][rowCount];
            final double[][] doubles = new double[colCount][rowCount];
            final BigDecimal[][] decimals = new BigDecimal[colCount][rowCount];
            final boolean[][] nulls = new boolean[colCount][rowCount];
            for (int r = 0; r < rowCount; r++) {
                final String[] tr = textRows.get(r);
                final long[] lr = longRows.get(r);
                final double[] dr = doubleRows.get(r);
                final BigDecimal[] br = decRows.get(r);
                final boolean[] nr = nullRows.get(r);
                for (int c = 0; c < colCount; c++) {
                    text[c][r] = tr[c];
                    longs[c][r] = lr[c];
                    doubles[c][r] = dr[c];
                    decimals[c][r] = br[c];
                    nulls[c][r] = nr[c];
                }
            }
            return new RefTable(rowCount, colCount, names, types, text, longs, doubles, decimals, nulls);
        }

        int col(String name) {
            for (int i = 0; i < colCount; i++) {
                if (names[i].equalsIgnoreCase(name)) {
                    return i;
                }
            }
            throw new IllegalArgumentException("unknown column: " + name);
        }

        String[] text(String name) {
            return text[col(name)];
        }

        long[] longs(String name) {
            return longs[col(name)];
        }

        double[] doubles(String name) {
            return doubles[col(name)];
        }

        BigDecimal[] decimals(String name) {
            return decimals[col(name)];
        }

        boolean[] nulls(String name) {
            return nulls[col(name)];
        }

        String[] asDoubleText(String name) {
            final int c = col(name);
            final String[] out = new String[rowCount];
            for (int r = 0; r < rowCount; r++) {
                out[r] = formatDouble(doubles[c][r]);
            }
            return out;
        }
    }

    /**
     * Independent plain-Java reference model for SQL window functions, frames, percentiles,
     * EMA/VWEMA, and SUBSAMPLE algorithms.
     */
    private static final class RefWindow {
        enum FrameKind {
            WHOLE, RUNNING, ROWS, TIME_RANGE
        }

        record Frame(FrameKind kind, long lo, long hi, boolean excludeCurrent) {
            boolean isUnboundedPreceding() {
                return kind == FrameKind.WHOLE || kind == FrameKind.RUNNING || lo == Long.MIN_VALUE;
            }

            static Frame whole() {
                return new Frame(FrameKind.WHOLE, Long.MIN_VALUE, Long.MAX_VALUE, false);
            }

            static Frame wholeExcludeCurrent() {
                return new Frame(FrameKind.WHOLE, Long.MIN_VALUE, Long.MAX_VALUE, true);
            }

            static Frame running() {
                return new Frame(FrameKind.RUNNING, Long.MIN_VALUE, 0, false);
            }

            static Frame runningExcludeCurrent() {
                return new Frame(FrameKind.RUNNING, Long.MIN_VALUE, 0, true);
            }

            static Frame rows(long lo, long hi) {
                return new Frame(FrameKind.ROWS, lo, hi, false);
            }

            static Frame rows(long lo, long hi, boolean excludeCurrent) {
                return new Frame(FrameKind.ROWS, lo, hi, excludeCurrent);
            }

            static Frame timeRange(long lo, long hi, boolean excludeCurrent) {
                return new Frame(FrameKind.TIME_RANGE, lo, hi, excludeCurrent);
            }

            static Frame parse(String sql, boolean isOrdered) {
                String s = sql.trim();
                if (s.isEmpty()) {
                    return isOrdered ? running() : whole();
                }
                boolean excl = false;
                if (s.endsWith(" EXCLUDE CURRENT ROW")) {
                    excl = true;
                    s = s.substring(0, s.length() - " EXCLUDE CURRENT ROW".length()).trim();
                } else if (s.endsWith(" EXCLUDE NO OTHERS")) {
                    s = s.substring(0, s.length() - " EXCLUDE NO OTHERS".length()).trim();
                }
                final boolean isRange;
                if (s.startsWith("ROWS ")) {
                    isRange = false;
                    s = s.substring(5).trim();
                } else if (s.startsWith("RANGE ")) {
                    isRange = true;
                    s = s.substring(6).trim();
                } else {
                    throw new IllegalArgumentException("Unsupported frame: " + sql);
                }
                final String loStr;
                final String hiStr;
                if (s.startsWith("BETWEEN ")) {
                    final String rest = s.substring(8).trim();
                    final int andIdx = rest.indexOf(" AND ");
                    loStr = rest.substring(0, andIdx).trim();
                    hiStr = rest.substring(andIdx + 5).trim();
                } else {
                    loStr = s;
                    hiStr = "CURRENT ROW";
                }
                if (loStr.equals("UNBOUNDED PRECEDING") && hiStr.equals("UNBOUNDED FOLLOWING")) {
                    return excl ? wholeExcludeCurrent() : whole();
                }
                if (isRange) {
                    if (loStr.equals("UNBOUNDED PRECEDING") && hiStr.equals("CURRENT ROW")) {
                        if (!isOrdered) {
                            return excl ? wholeExcludeCurrent() : whole();
                        }
                        return excl ? timeRange(Long.MIN_VALUE, 0, true) : running();
                    }
                    return timeRange(parseBound(loStr, true), parseBound(hiStr, true), excl);
                }
                if (loStr.equals("UNBOUNDED PRECEDING") && hiStr.equals("CURRENT ROW")) {
                    return excl ? runningExcludeCurrent() : running();
                }
                return rows(parseBound(loStr, false), parseBound(hiStr, false), excl);
            }

            private static long parseBound(String bound, boolean isRange) {
                if (bound.equals("UNBOUNDED PRECEDING")) {
                    return Long.MIN_VALUE;
                }
                if (bound.equals("UNBOUNDED FOLLOWING")) {
                    return Long.MAX_VALUE;
                }
                if (bound.equals("CURRENT ROW")) {
                    return 0L;
                }
                final String[] parts = bound.split("\\s+");
                final long mag = Long.parseLong(parts[0].replace("_", ""));
                final String dir = parts[parts.length - 1];
                final long mult;
                if (!isRange || parts.length == 2) {
                    mult = 1L;
                } else {
                    mult = switch (parts[1].toUpperCase()) {
                        case "MICROSECOND", "MICROSECONDS" -> 1L;
                        case "MILLISECOND", "MILLISECONDS" -> 1_000L;
                        case "SECOND", "SECONDS" -> 1_000_000L;
                        case "MINUTE", "MINUTES" -> 60_000_000L;
                        case "HOUR", "HOURS" -> 3_600_000_000L;
                        case "DAY", "DAYS" -> 86_400_000_000L;
                        default -> throw new IllegalArgumentException("Unsupported time unit: " + bound);
                    };
                }
                final long scaled = mag * mult;
                return dir.equals("PRECEDING") ? -scaled : scaled;
            }
        }

        static String[] canonicalizeNegZero(String[] col) {
            final String[] out = new String[col.length];
            for (int i = 0; i < col.length; i++) {
                out[i] = "-0.0".equals(col[i]) ? "0.0" : col[i];
            }
            return out;
        }

        static int[][] partition(int rowCount, @Nullable IntFunction<Object> keyFn) {
            if (keyFn == null) {
                final int[] all = new int[rowCount];
                for (int i = 0; i < rowCount; i++) {
                    all[i] = i;
                }
                return new int[][]{all};
            }
            final Map<Object, IntList> groups = new LinkedHashMap<>();
            for (int r = 0; r < rowCount; r++) {
                final Object key = keyFn.apply(r);
                groups.computeIfAbsent(key, k -> new IntList()).add(r);
            }
            final int[][] result = new int[groups.size()][];
            int p = 0;
            for (IntList list : groups.values()) {
                final int[] arr = new int[list.size()];
                for (int i = 0; i < arr.length; i++) {
                    arr[i] = list.getQuick(i);
                }
                result[p++] = arr;
            }
            return result;
        }

        static int[][] partitionAndSort(int rowCount, @Nullable IntFunction<Object> keyFn, @Nullable IntBinaryOperator cmp) {
            final int[][] parts = partition(rowCount, keyFn);
            if (cmp != null) {
                for (int[] part : parts) {
                    sortRows(part, cmp);
                }
            }
            return parts;
        }

        static void sortRows(int[] rows, IntBinaryOperator cmp) {
            final Integer[] boxed = new Integer[rows.length];
            for (int i = 0; i < rows.length; i++) {
                boxed[i] = rows[i];
            }
            Arrays.sort(boxed, (a, b) -> cmp.applyAsInt(a, b));
            for (int i = 0; i < rows.length; i++) {
                rows[i] = boxed[i];
            }
        }

        static int[] sortedOrder(int rowCount, IntBinaryOperator cmp) {
            final int[] order = new int[rowCount];
            for (int i = 0; i < rowCount; i++) {
                order[i] = i;
            }
            sortRows(order, cmp);
            return order;
        }

        static int cmpLong(long a, long b, boolean asc) {
            final boolean an = a == Numbers.LONG_NULL;
            final boolean bn = b == Numbers.LONG_NULL;
            if (an || bn) {
                if (an && bn) {
                    return 0;
                }
                final int c = an ? -1 : 1;
                return asc ? c : -c;
            }
            final int c = Long.compare(a, b);
            return asc ? c : -c;
        }

        static int cmpDouble(double a, double b, boolean asc) {
            final boolean an = !Numbers.isFinite(a);
            final boolean bn = !Numbers.isFinite(b);
            if (an || bn) {
                if (an && bn) {
                    return 0;
                }
                final int c = an ? -1 : 1;
                return asc ? c : -c;
            }
            final double ca = a == 0.0 ? 0.0 : a;
            final double cb = b == 0.0 ? 0.0 : b;
            final int c = Double.compare(ca, cb);
            return asc ? c : -c;
        }

        static int cmpStr(@Nullable String a, boolean aNull, @Nullable String b, boolean bNull, boolean asc) {
            if (aNull || bNull) {
                if (aNull && bNull) {
                    return 0;
                }
                final int c = aNull ? -1 : 1;
                return asc ? c : -c;
            }
            final int c = a.compareTo(b);
            return asc ? c : -c;
        }

        // Compares VARCHAR strings in unsigned UTF-8 byte order (identical to Unicode code-point order).
        static int cmpVarchar(@Nullable String a, boolean aNull, @Nullable String b, boolean bNull, boolean asc) {
            if (aNull || bNull) {
                if (aNull && bNull) {
                    return 0;
                }
                final int c = aNull ? -1 : 1;
                return asc ? c : -c;
            }
            final int la = a.length();
            final int lb = b.length();
            int ia = 0;
            int ib = 0;
            while (ia < la && ib < lb) {
                final int ca = a.codePointAt(ia);
                final int cb = b.codePointAt(ib);
                if (ca != cb) {
                    final int c = Integer.compare(ca, cb);
                    return asc ? c : -c;
                }
                ia += Character.charCount(ca);
                ib += Character.charCount(cb);
            }
            final int c = Integer.compare(la - ia, lb - ib);
            return asc ? c : -c;
        }

        static int cmpDecimal(@Nullable BigDecimal a, @Nullable BigDecimal b, boolean asc) {
            if (a == null || b == null) {
                if (a == null && b == null) {
                    return 0;
                }
                final int c = a == null ? -1 : 1;
                return asc ? c : -c;
            }
            final int c = a.compareTo(b);
            return asc ? c : -c;
        }

        static boolean peerDouble(double a, double b, boolean exact) {
            if (!Numbers.isFinite(a) && !Numbers.isFinite(b)) {
                return true;
            }
            if (!Numbers.isFinite(a) || !Numbers.isFinite(b)) {
                return false;
            }
            return exact ? a == b : Math.abs(a - b) <= 1e-10;
        }

        static boolean peerFloat(float a, float b, boolean exact) {
            if (!Numbers.isFinite(a) && !Numbers.isFinite(b)) {
                return true;
            }
            if (!Numbers.isFinite(a) || !Numbers.isFinite(b)) {
                return false;
            }
            return exact ? a == b : Math.abs((double) a - (double) b) <= 1e-10;
        }

        private static void computeBounds(int[] part, Frame frame, @Nullable long[] ts, int[] los, int[] his, boolean[] excl) {
            final int n = part.length;
            switch (frame.kind) {
                case WHOLE -> {
                    for (int i = 0; i < n; i++) {
                        los[i] = 0;
                        his[i] = n - 1;
                        excl[i] = frame.excludeCurrent;
                    }
                }
                case RUNNING -> {
                    for (int i = 0; i < n; i++) {
                        los[i] = 0;
                        his[i] = frame.excludeCurrent ? i - 1 : i;
                        excl[i] = false;
                    }
                }
                case ROWS -> {
                    if (frame.lo > frame.hi) {
                        for (int i = 0; i < n; i++) {
                            los[i] = 1;
                            his[i] = 0;
                            excl[i] = false;
                        }
                    } else {
                        for (int i = 0; i < n; i++) {
                            int s = (int) Math.max(0L, frame.lo == Long.MIN_VALUE ? 0L : (long) i + frame.lo);
                            int e = (int) Math.min(n - 1L, frame.hi == Long.MAX_VALUE ? n - 1L : (long) i + frame.hi);
                            boolean ex = false;
                            if (frame.excludeCurrent && s <= e) {
                                if (e == i) {
                                    e = i - 1;
                                } else if (s == i) {
                                    s = i + 1;
                                } else if (i > s && i < e) {
                                    ex = true;
                                }
                            }
                            los[i] = s;
                            his[i] = e;
                            excl[i] = ex;
                        }
                    }
                }
                case TIME_RANGE -> {
                    assert ts != null;
                    final long effHi = frame.excludeCurrent && frame.hi == 0 ? -1L : frame.hi;
                    if (frame.lo > effHi) {
                        for (int i = 0; i < n; i++) {
                            los[i] = 1;
                            his[i] = 0;
                            excl[i] = false;
                        }
                    } else {
                        final long minDiff = -effHi;
                        final long maxDiff = frame.lo == Long.MIN_VALUE ? Long.MAX_VALUE : -frame.lo;
                        int loPtr = 0;
                        int afterPtr = 0;
                        for (int i = 0; i < n; i++) {
                            final long curTs = ts[part[i]];
                            while (loPtr <= i && Numbers.saturatedAbsDiff(curTs, ts[part[loPtr]]) > maxDiff) {
                                loPtr++;
                            }
                            while (afterPtr <= i && Numbers.saturatedAbsDiff(curTs, ts[part[afterPtr]]) >= minDiff) {
                                afterPtr++;
                            }
                            los[i] = loPtr;
                            his[i] = afterPtr - 1;
                            excl[i] = false;
                        }
                    }
                }
            }
        }

        private static boolean isAllWholeNoExcl(int n, int[] los, int[] his, boolean[] excl) {
            for (int i = 0; i < n; i++) {
                if (los[i] != 0 || his[i] != n - 1 || excl[i]) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isAllPrefixNoExcl(int n, int[] los, int[] his, boolean[] excl) {
            for (int i = 0; i < n; i++) {
                if (excl[i] || (los[i] <= his[i] && los[i] != 0)) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isLower(double value, double than) {
            return Numbers.isFinite(value) && !(than - value <= 1e-10);
        }

        static String[] rowNumber(int rowCount, int[][] parts) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                for (int i = 0; i < part.length; i++) {
                    out[part[i]] = Long.toString(i + 1L);
                }
            }
            return out;
        }

        static String[] rank(int rowCount, int[][] parts, IntBinaryOperator peerEq) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                long rank = 1;
                for (int i = 0; i < part.length; i++) {
                    if (i > 0 && peerEq.applyAsInt(part[i - 1], part[i]) != 0) {
                        rank = i + 1L;
                    }
                    out[part[i]] = Long.toString(rank);
                }
            }
            return out;
        }

        static String[] denseRank(int rowCount, int[][] parts, IntBinaryOperator peerEq) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                long dr = 1;
                for (int i = 0; i < part.length; i++) {
                    if (i > 0 && peerEq.applyAsInt(part[i - 1], part[i]) != 0) {
                        dr++;
                    }
                    out[part[i]] = Long.toString(dr);
                }
            }
            return out;
        }

        static String[] percentRank(int rowCount, int[][] parts, IntBinaryOperator peerEq) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                long rank = 1;
                for (int i = 0; i < n; i++) {
                    if (i > 0 && peerEq.applyAsInt(part[i - 1], part[i]) != 0) {
                        rank = i + 1L;
                    }
                    final double pr = n <= 1 ? 0.0 : (double) (rank - 1L) / (double) (n - 1);
                    out[part[i]] = formatDouble(pr);
                }
            }
            return out;
        }

        static String[] cumeDist(int rowCount, int[][] parts, IntBinaryOperator peerEq) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                int i = 0;
                while (i < n) {
                    int end = i + 1;
                    while (end < n && peerEq.applyAsInt(part[end - 1], part[end]) == 0) {
                        end++;
                    }
                    final String val = formatDouble((double) end / (double) n);
                    for (int k = i; k < end; k++) {
                        out[part[k]] = val;
                    }
                    i = end;
                }
            }
            return out;
        }

        static String[] ntile(int rowCount, int[][] parts, long buckets) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final long n = part.length;
                final long base = n / buckets;
                final long rem = n % buckets;
                int idx = 0;
                for (long b = 1; b <= buckets && idx < n; b++) {
                    final long size = base + (b <= rem ? 1 : 0);
                    for (long c = 0; c < size && idx < n; c++) {
                        out[part[idx++]] = Long.toString(b);
                    }
                }
            }
            return out;
        }

        static String[] lagLead(
                int rowCount,
                int[][] parts,
                boolean isLead,
                long offset,
                boolean ignoreNulls,
                boolean[] isNull,
                String[] formatted,
                String defaultVal
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                for (int i = 0; i < n; i++) {
                    if (offset == 0) {
                        out[part[i]] = formatted[part[i]];
                    } else if (!ignoreNulls) {
                        final long target = isLead ? i + offset : i - offset;
                        if (target >= 0 && target < n) {
                            out[part[i]] = formatted[part[(int) target]];
                        } else {
                            out[part[i]] = defaultVal;
                        }
                    } else {
                        final int step = isLead ? 1 : -1;
                        long seen = 0;
                        String found = defaultVal;
                        for (int j = i + step; j >= 0 && j < n; j += step) {
                            if (!isNull[part[j]]) {
                                seen++;
                                if (seen == offset) {
                                    found = formatted[part[j]];
                                    break;
                                }
                            }
                        }
                        out[part[i]] = found;
                    }
                }
            }
            return out;
        }

        static String[] lagLeadPerRowDefault(
                int rowCount,
                int[][] parts,
                boolean isLead,
                long offset,
                boolean ignoreNulls,
                boolean[] isNull,
                String[] formatted,
                String[] defaultCol
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                for (int i = 0; i < n; i++) {
                    if (offset == 0) {
                        out[part[i]] = formatted[part[i]];
                    } else if (!ignoreNulls) {
                        final long target = isLead ? i + offset : i - offset;
                        if (target >= 0 && target < n) {
                            out[part[i]] = formatted[part[(int) target]];
                        } else {
                            out[part[i]] = defaultCol[part[i]];
                        }
                    } else {
                        final int step = isLead ? 1 : -1;
                        long seen = 0;
                        String found = defaultCol[part[i]];
                        for (int j = i + step; j >= 0 && j < n; j += step) {
                            if (!isNull[part[j]]) {
                                seen++;
                                if (seen == offset) {
                                    found = formatted[part[j]];
                                    break;
                                }
                            }
                        }
                        out[part[i]] = found;
                    }
                }
            }
            return out;
        }

        static String[] firstValue(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                boolean ignoreNulls,
                boolean[] isNull,
                String[] formatted,
                String nullVal
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (!ignoreNulls) {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi) {
                            out[part[i]] = nullVal;
                        } else {
                            final int p = excl[i] && lo == i ? lo + 1 : lo;
                            out[part[i]] = p <= hi ? formatted[part[p]] : nullVal;
                        }
                    }
                } else {
                    final int[] nextNonNull = new int[n + 1];
                    nextNonNull[n] = n;
                    for (int i = n - 1; i >= 0; i--) {
                        nextNonNull[i] = !isNull[part[i]] ? i : nextNonNull[i + 1];
                    }
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi) {
                            out[part[i]] = nullVal;
                        } else {
                            int p = nextNonNull[lo];
                            if (excl[i] && p == i) {
                                p = nextNonNull[i + 1];
                            }
                            out[part[i]] = p <= hi ? formatted[part[p]] : nullVal;
                        }
                    }
                }
            }
            return out;
        }

        static String[] lastValue(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                boolean ignoreNulls,
                boolean[] isNull,
                String[] formatted,
                String nullVal
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (!ignoreNulls) {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi) {
                            out[part[i]] = nullVal;
                        } else {
                            final int p = excl[i] && hi == i ? hi - 1 : hi;
                            out[part[i]] = p >= lo ? formatted[part[p]] : nullVal;
                        }
                    }
                } else {
                    final int[] prevNonNull = new int[n];
                    int last = -1;
                    for (int i = 0; i < n; i++) {
                        if (!isNull[part[i]]) {
                            last = i;
                        }
                        prevNonNull[i] = last;
                    }
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi) {
                            out[part[i]] = nullVal;
                        } else {
                            int p = prevNonNull[hi];
                            if (excl[i] && p == i) {
                                p = i > 0 ? prevNonNull[i - 1] : -1;
                            }
                            out[part[i]] = p >= lo ? formatted[part[p]] : nullVal;
                        }
                    }
                }
            }
            return out;
        }

        static String[] nthValue(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                long nth,
                boolean ignoreNulls,
                boolean[] isNull,
                String[] formatted,
                String nullVal
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (!ignoreNulls) {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi || nth <= 0) {
                            out[part[i]] = nullVal;
                        } else {
                            long pos = lo + nth - 1;
                            if (excl[i] && i >= lo && i <= pos) {
                                pos++;
                            }
                            out[part[i]] = pos <= hi ? formatted[part[(int) pos]] : nullVal;
                        }
                    }
                } else {
                    final int[] pref = new int[n + 1];
                    final int[] nonNullPos = new int[n];
                    int nnCount = 0;
                    for (int i = 0; i < n; i++) {
                        if (!isNull[part[i]]) {
                            nonNullPos[nnCount++] = i;
                        }
                        pref[i + 1] = nnCount;
                    }
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        if (lo > hi || nth <= 0) {
                            out[part[i]] = nullVal;
                        } else {
                            final int beforeLo = pref[lo];
                            long targetRank = beforeLo + nth - 1;
                            if (excl[i] && i >= lo && i <= hi && !isNull[part[i]] && pref[i] <= targetRank) {
                                targetRank++;
                            }
                            if (targetRank < nnCount && nonNullPos[(int) targetRank] <= hi) {
                                out[part[i]] = formatted[part[nonNullPos[(int) targetRank]]];
                            } else {
                                out[part[i]] = nullVal;
                            }
                        }
                    }
                }
            }
            return out;
        }

        static String[] countStar(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                for (int i = 0; i < n; i++) {
                    final int lo = los[i];
                    final int hi = his[i];
                    final int len = lo > hi ? 0 : (hi - lo + 1) - (excl[i] && i >= lo && i <= hi ? 1 : 0);
                    out[part[i]] = Long.toString(len);
                }
            }
            return out;
        }

        static String[] countCol(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, boolean[] isNull) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                final int[] pref = new int[n + 1];
                for (int i = 0; i < n; i++) {
                    pref[i + 1] = pref[i] + (isNull[part[i]] ? 0 : 1);
                }
                for (int i = 0; i < n; i++) {
                    final int lo = los[i];
                    final int hi = his[i];
                    int c = lo > hi ? 0 : pref[hi + 1] - pref[lo];
                    if (excl[i] && i >= lo && i <= hi && !isNull[part[i]]) {
                        c--;
                    }
                    out[part[i]] = Long.toString(c);
                }
            }
            return out;
        }

        static String[] sumDouble(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, double[] vals) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    double sum = 0.0;
                    long cnt = 0;
                    for (int r : part) {
                        if (Numbers.isFinite(vals[r])) {
                            sum += vals[r];
                            cnt++;
                        }
                    }
                    final String val = cnt == 0 ? "null" : formatDouble(sum);
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    double sum = 0.0;
                    long cnt = 0;
                    for (int i = 0; i < n; i++) {
                        final double v = vals[part[i]];
                        if (Numbers.isFinite(v)) {
                            sum += v;
                            cnt++;
                        }
                        pref[i] = cnt == 0 ? "null" : formatDouble(sum);
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        double sum = 0.0;
                        long cnt = 0;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final double v = vals[part[j]];
                            if (Numbers.isFinite(v)) {
                                sum += v;
                                cnt++;
                            }
                        }
                        out[part[i]] = cnt == 0 ? "null" : formatDouble(sum);
                    }
                }
            }
            return out;
        }

        static String[] ksumDouble(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, double[] vals) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    double sum = 0.0;
                    double rest = 0.0;
                    long cnt = 0;
                    for (int r : part) {
                        final double v = vals[r];
                        if (Numbers.isFinite(v)) {
                            final double y = v + rest;
                            final double next = sum + y;
                            rest = y - (next - sum);
                            sum = next;
                            cnt++;
                        }
                    }
                    final String val = cnt == 0 ? "null" : formatDouble(sum);
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    double sum = 0.0;
                    double rest = 0.0;
                    long cnt = 0;
                    for (int i = 0; i < n; i++) {
                        final double v = vals[part[i]];
                        if (Numbers.isFinite(v)) {
                            final double y = v + rest;
                            final double next = sum + y;
                            rest = y - (next - sum);
                            sum = next;
                            cnt++;
                        }
                        pref[i] = cnt == 0 ? "null" : formatDouble(sum);
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        double sum = 0.0;
                        double rest = 0.0;
                        long cnt = 0;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final double v = vals[part[j]];
                            if (Numbers.isFinite(v)) {
                                final double y = v + rest;
                                final double next = sum + y;
                                rest = y - (next - sum);
                                sum = next;
                                cnt++;
                            }
                        }
                        out[part[i]] = cnt == 0 ? "null" : formatDouble(sum);
                    }
                }
            }
            return out;
        }

        static String[] avgDouble(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, double[] vals) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    double sum = 0.0;
                    long cnt = 0;
                    for (int r : part) {
                        if (Numbers.isFinite(vals[r])) {
                            sum += vals[r];
                            cnt++;
                        }
                    }
                    final String val = cnt == 0 ? "null" : formatDouble(sum / cnt);
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    double sum = 0.0;
                    long cnt = 0;
                    for (int i = 0; i < n; i++) {
                        final double v = vals[part[i]];
                        if (Numbers.isFinite(v)) {
                            sum += v;
                            cnt++;
                        }
                        pref[i] = cnt == 0 ? "null" : formatDouble(sum / cnt);
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        double sum = 0.0;
                        long cnt = 0;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final double v = vals[part[j]];
                            if (Numbers.isFinite(v)) {
                                sum += v;
                                cnt++;
                            }
                        }
                        out[part[i]] = cnt == 0 ? "null" : formatDouble(sum / cnt);
                    }
                }
            }
            return out;
        }

        static String[] minMaxDouble(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, double[] vals, boolean isMax) {
            final String[] out = new String[rowCount];
            final boolean isSlidingMin = !isMax && !(frame.isUnboundedPreceding() && !frame.excludeCurrent);
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    final String val;
                    if (isMax) {
                        double best = Double.NaN;
                        boolean has = false;
                        for (int r : part) {
                            final double v = vals[r];
                            if (Numbers.isFinite(v) && (!has || Double.compare(v, best) > 0)) {
                                best = v;
                                has = true;
                            }
                        }
                        val = has ? formatDouble(best) : "null";
                    } else if (!isSlidingMin) {
                        double kept = Double.NaN;
                        for (int r : part) {
                            if (isLower(vals[r], kept)) {
                                kept = vals[r];
                            }
                        }
                        val = Numbers.isFinite(kept) ? formatDouble(kept) : "null";
                    } else {
                        double least = Double.NaN;
                        double last = Double.NaN;
                        for (int r : part) {
                            final double v = vals[r];
                            if (Numbers.isFinite(v)) {
                                if (isLower(v, least)) {
                                    last = v;
                                }
                                least = Double.isNaN(least) ? v : Math.min(least, v);
                            }
                        }
                        val = Numbers.isFinite(last) ? formatDouble(last) : "null";
                    }
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    if (isMax) {
                        double best = Double.NaN;
                        boolean has = false;
                        for (int i = 0; i < n; i++) {
                            final double v = vals[part[i]];
                            if (Numbers.isFinite(v) && (!has || Double.compare(v, best) > 0)) {
                                best = v;
                                has = true;
                            }
                            pref[i] = has ? formatDouble(best) : "null";
                        }
                    } else if (!isSlidingMin) {
                        double kept = Double.NaN;
                        for (int i = 0; i < n; i++) {
                            final double v = vals[part[i]];
                            if (isLower(v, kept)) {
                                kept = v;
                            }
                            pref[i] = Numbers.isFinite(kept) ? formatDouble(kept) : "null";
                        }
                    } else {
                        double least = Double.NaN;
                        double last = Double.NaN;
                        for (int i = 0; i < n; i++) {
                            final double v = vals[part[i]];
                            if (Numbers.isFinite(v)) {
                                if (isLower(v, least)) {
                                    last = v;
                                }
                                least = Double.isNaN(least) ? v : Math.min(least, v);
                            }
                            pref[i] = Numbers.isFinite(last) ? formatDouble(last) : "null";
                        }
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        if (isMax) {
                            double best = Double.NaN;
                            boolean has = false;
                            for (int j = lo; j <= hi; j++) {
                                if (ex && j == i) {
                                    continue;
                                }
                                final double v = vals[part[j]];
                                if (Numbers.isFinite(v) && (!has || Double.compare(v, best) > 0)) {
                                    best = v;
                                    has = true;
                                }
                            }
                            out[part[i]] = has ? formatDouble(best) : "null";
                        } else if (!isSlidingMin || (frame.kind == FrameKind.WHOLE && frame.excludeCurrent)) {
                            double kept = Double.NaN;
                            for (int j = lo; j <= hi; j++) {
                                if (ex && j == i) {
                                    continue;
                                }
                                final double v = vals[part[j]];
                                if (isLower(v, kept)) {
                                    kept = v;
                                }
                            }
                            out[part[i]] = Numbers.isFinite(kept) ? formatDouble(kept) : "null";
                        } else {
                            double least = Double.NaN;
                            double last = Double.NaN;
                            for (int j = lo; j <= hi; j++) {
                                if (ex && j == i) {
                                    continue;
                                }
                                final double v = vals[part[j]];
                                if (Numbers.isFinite(v)) {
                                    if (isLower(v, least)) {
                                        last = v;
                                    }
                                    least = Double.isNaN(least) ? v : Math.min(least, v);
                                }
                            }
                            out[part[i]] = Numbers.isFinite(last) ? formatDouble(last) : "null";
                        }
                    }
                }
            }
            return out;
        }

        static String[] minMaxLong(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, long[] vals, boolean isMax) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    long best = Numbers.LONG_NULL;
                    boolean has = false;
                    for (int r : part) {
                        final long v = vals[r];
                        if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                            best = v;
                            has = true;
                        }
                    }
                    final String val = has ? Long.toString(best) : "null";
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    long best = Numbers.LONG_NULL;
                    boolean has = false;
                    for (int i = 0; i < n; i++) {
                        final long v = vals[part[i]];
                        if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                            best = v;
                            has = true;
                        }
                        pref[i] = has ? Long.toString(best) : "null";
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        long best = Numbers.LONG_NULL;
                        boolean has = false;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final long v = vals[part[j]];
                            if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                                best = v;
                                has = true;
                            }
                        }
                        out[part[i]] = has ? Long.toString(best) : "null";
                    }
                }
            }
            return out;
        }

        static String[] minMaxTimestamp(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, long[] vals, boolean isMax, boolean isNanos, boolean isDate) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    long best = Numbers.LONG_NULL;
                    boolean has = false;
                    for (int r : part) {
                        final long v = vals[r];
                        if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                            best = v;
                            has = true;
                        }
                    }
                    final String val = !has ? "" : isDate ? formatDate(best) : isNanos ? formatTsNs(best) : formatTs(best);
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    long best = Numbers.LONG_NULL;
                    boolean has = false;
                    for (int i = 0; i < n; i++) {
                        final long v = vals[part[i]];
                        if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                            best = v;
                            has = true;
                        }
                        pref[i] = !has ? "" : isDate ? formatDate(best) : isNanos ? formatTsNs(best) : formatTs(best);
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        long best = Numbers.LONG_NULL;
                        boolean has = false;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final long v = vals[part[j]];
                            if (v != Numbers.LONG_NULL && (!has || (isMax ? v > best : v < best))) {
                                best = v;
                                has = true;
                            }
                        }
                        out[part[i]] = !has ? "" : isDate ? formatDate(best) : isNanos ? formatTsNs(best) : formatTs(best);
                    }
                }
            }
            return out;
        }

        private static double finishStat(long cnt, double m2, String kind) {
            return switch (kind) {
                case "var_pop" -> cnt == 0 ? Double.NaN : Math.max(0.0, m2 / cnt);
                case "var_samp" -> cnt <= 1 ? Double.NaN : Math.max(0.0, m2 / (cnt - 1));
                case "stddev_pop" -> cnt == 0 ? Double.NaN : Math.sqrt(Math.max(0.0, m2 / cnt));
                case "stddev_samp" -> cnt <= 1 ? Double.NaN : Math.sqrt(Math.max(0.0, m2 / (cnt - 1)));
                default -> throw new IllegalArgumentException(kind);
            };
        }

        static String[] statDouble(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, double[] vals, String kind) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    long cnt = 0;
                    double mean = 0.0;
                    double m2 = 0.0;
                    for (int r : part) {
                        final double v = vals[r];
                        if (Numbers.isFinite(v)) {
                            cnt++;
                            final double delta = v - mean;
                            mean += delta / cnt;
                            m2 += delta * (v - mean);
                        }
                    }
                    final String val = formatDouble(finishStat(cnt, m2, kind));
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    long cnt = 0;
                    double mean = 0.0;
                    double m2 = 0.0;
                    for (int i = 0; i < n; i++) {
                        final double v = vals[part[i]];
                        if (Numbers.isFinite(v)) {
                            cnt++;
                            final double delta = v - mean;
                            mean += delta / cnt;
                            m2 += delta * (v - mean);
                        }
                        pref[i] = formatDouble(finishStat(cnt, m2, kind));
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        long cnt = 0;
                        double mean = 0.0;
                        double m2 = 0.0;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final double v = vals[part[j]];
                            if (Numbers.isFinite(v)) {
                                cnt++;
                                final double delta = v - mean;
                                mean += delta / cnt;
                                m2 += delta * (v - mean);
                            }
                        }
                        out[part[i]] = formatDouble(finishStat(cnt, m2, kind));
                    }
                }
            }
            return out;
        }

        private static double finishBivariate(long cnt, double cXY, double cXX, double cYY, String kind) {
            return switch (kind) {
                case "covar_pop" -> cnt == 0 ? Double.NaN : cXY / cnt;
                case "covar_samp" -> cnt <= 1 ? Double.NaN : cXY / (cnt - 1);
                case "corr" ->
                        cnt <= 1 ? Double.NaN : Numbers.corrFromSums(cXY, Math.max(0.0, cXX), Math.max(0.0, cYY));
                default -> throw new IllegalArgumentException(kind);
            };
        }

        static String[] bivariateDouble(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                double[] ys,
                double[] xs,
                String kind
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    long cnt = 0;
                    double mx = 0.0;
                    double my = 0.0;
                    double cXY = 0.0;
                    double cXX = 0.0;
                    double cYY = 0.0;
                    for (int r : part) {
                        final double y = ys[r];
                        final double x = xs[r];
                        if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                            cnt++;
                            final double dx = x - mx;
                            final double dy = y - my;
                            mx += dx / cnt;
                            my += dy / cnt;
                            final double dx2 = x - mx;
                            final double dy2 = y - my;
                            cXY += dy * dx2;
                            cXX += dx * dx2;
                            cYY += dy * dy2;
                        }
                    }
                    final String val = formatDouble(finishBivariate(cnt, cXY, cXX, cYY, kind));
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    long cnt = 0;
                    double mx = 0.0;
                    double my = 0.0;
                    double cXY = 0.0;
                    double cXX = 0.0;
                    double cYY = 0.0;
                    for (int i = 0; i < n; i++) {
                        final double y = ys[part[i]];
                        final double x = xs[part[i]];
                        if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                            cnt++;
                            final double dx = x - mx;
                            final double dy = y - my;
                            mx += dx / cnt;
                            my += dy / cnt;
                            final double dx2 = x - mx;
                            final double dy2 = y - my;
                            cXY += dy * dx2;
                            cXX += dx * dx2;
                            cYY += dy * dy2;
                        }
                        pref[i] = formatDouble(finishBivariate(cnt, cXY, cXX, cYY, kind));
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "null" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        long cnt = 0;
                        double mx = 0.0;
                        double my = 0.0;
                        double cXY = 0.0;
                        double cXX = 0.0;
                        double cYY = 0.0;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final double y = ys[part[j]];
                            final double x = xs[part[j]];
                            if (Numbers.isFinite(y) && Numbers.isFinite(x)) {
                                cnt++;
                                final double dx = x - mx;
                                final double dy = y - my;
                                mx += dx / cnt;
                                my += dy / cnt;
                                final double dx2 = x - mx;
                                final double dy2 = y - my;
                                cXY += dy * dx2;
                                cXX += dx * dx2;
                                cYY += dy * dy2;
                            }
                        }
                        out[part[i]] = formatDouble(finishBivariate(cnt, cXY, cXX, cYY, kind));
                    }
                }
            }
            return out;
        }

        static String[] decimalSum(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, BigDecimal[] vals, int scale) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                final BigDecimal[] prefSum = new BigDecimal[n + 1];
                final int[] prefCnt = new int[n + 1];
                prefSum[0] = BigDecimal.ZERO;
                for (int i = 0; i < n; i++) {
                    final BigDecimal v = vals[part[i]];
                    if (v != null) {
                        prefSum[i + 1] = prefSum[i].add(v);
                        prefCnt[i + 1] = prefCnt[i] + 1;
                    } else {
                        prefSum[i + 1] = prefSum[i];
                        prefCnt[i + 1] = prefCnt[i];
                    }
                }
                for (int i = 0; i < n; i++) {
                    final int lo = los[i];
                    final int hi = his[i];
                    if (lo > hi) {
                        out[part[i]] = "";
                    } else {
                        int cnt = prefCnt[hi + 1] - prefCnt[lo];
                        BigDecimal sum = prefSum[hi + 1].subtract(prefSum[lo]);
                        if (excl[i] && i >= lo && i <= hi && vals[part[i]] != null) {
                            cnt--;
                            sum = sum.subtract(vals[part[i]]);
                        }
                        out[part[i]] = cnt == 0 ? "" : sum.setScale(scale, RoundingMode.UNNECESSARY).toPlainString();
                    }
                }
            }
            return out;
        }

        static String[] decimalAvg(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, BigDecimal[] vals, int targetScale) {
            return decimalAvg(rowCount, parts, frame, ts, vals, targetScale, 0);
        }

        static String[] decimalAvg(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, BigDecimal[] vals, int targetScale, int maxPrecision) {
            final BigInteger limit = maxPrecision > 0 ? BigInteger.TEN.pow(maxPrecision) : null;
            final BigInteger clamped = limit != null ? limit.subtract(BigInteger.ONE) : null;
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                final BigDecimal[] prefSum = new BigDecimal[n + 1];
                final int[] prefCnt = new int[n + 1];
                prefSum[0] = BigDecimal.ZERO;
                for (int i = 0; i < n; i++) {
                    final BigDecimal v = vals[part[i]];
                    if (v != null) {
                        prefSum[i + 1] = prefSum[i].add(v);
                        prefCnt[i + 1] = prefCnt[i] + 1;
                    } else {
                        prefSum[i + 1] = prefSum[i];
                        prefCnt[i + 1] = prefCnt[i];
                    }
                }
                for (int i = 0; i < n; i++) {
                    final int lo = los[i];
                    final int hi = his[i];
                    if (lo > hi) {
                        out[part[i]] = "";
                    } else {
                        int cnt = prefCnt[hi + 1] - prefCnt[lo];
                        BigDecimal sum = prefSum[hi + 1].subtract(prefSum[lo]);
                        if (excl[i] && i >= lo && i <= hi && vals[part[i]] != null) {
                            cnt--;
                            sum = sum.subtract(vals[part[i]]);
                        }
                        if (cnt == 0) {
                            out[part[i]] = "";
                        } else {
                            BigDecimal avg = sum.divide(BigDecimal.valueOf(cnt), targetScale, RoundingMode.HALF_EVEN);
                            if (limit != null && avg.unscaledValue().abs().compareTo(limit) >= 0) {
                                // Both Legacy (AvgDecimalRescaleWindowFunctionFactory) and Batch (kernel/agg/decimal.rs)
                                // format rescaled DECIMAL128 via Decimal128.toSink, saturating rounding carry past precision to all-9s.
                                avg = new BigDecimal(avg.signum() < 0 ? clamped.negate() : clamped, targetScale);
                            }
                            out[part[i]] = avg.toPlainString();
                        }
                    }
                }
            }
            return out;
        }

        static String[] decimalMinMax(int rowCount, int[][] parts, Frame frame, @Nullable long[] ts, BigDecimal[] vals, boolean isMax) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    BigDecimal best = null;
                    for (int r : part) {
                        final BigDecimal v = vals[r];
                        if (v != null && (best == null || (isMax ? v.compareTo(best) > 0 : v.compareTo(best) < 0))) {
                            best = v;
                        }
                    }
                    final String val = formatDecimal(best);
                    for (int r : part) {
                        out[r] = val;
                    }
                } else if (isAllPrefixNoExcl(n, los, his, excl)) {
                    final String[] pref = new String[n];
                    BigDecimal best = null;
                    for (int i = 0; i < n; i++) {
                        final BigDecimal v = vals[part[i]];
                        if (v != null && (best == null || (isMax ? v.compareTo(best) > 0 : v.compareTo(best) < 0))) {
                            best = v;
                        }
                        pref[i] = formatDecimal(best);
                    }
                    for (int i = 0; i < n; i++) {
                        out[part[i]] = los[i] > his[i] ? "" : pref[his[i]];
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        BigDecimal best = null;
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            final BigDecimal v = vals[part[j]];
                            if (v != null && (best == null || (isMax ? v.compareTo(best) > 0 : v.compareTo(best) < 0))) {
                                best = v;
                            }
                        }
                        out[part[i]] = formatDecimal(best);
                    }
                }
            }
            return out;
        }

        private static int discretePercentileIndex(double frac, int len) {
            long count = Math.max(1L, (long) Math.ceil(frac * len));
            while (count > 1 && (double) (count - 1) / (double) len >= frac) {
                count--;
            }
            while (count < len && (double) count / (double) len < frac) {
                count++;
            }
            return (int) (count - 1);
        }

        private static double evalPercentileSorted(double[] sorted, int len, double frac, boolean isCont) {
            if (len == 0) {
                return Double.NaN;
            }
            if (!isCont) {
                return sorted[discretePercentileIndex(frac, len)];
            }
            final double pos = frac * (len - 1);
            final int lo = (int) Math.floor(pos);
            final int hi = Math.min(lo + 1, len - 1);
            final double t = pos - lo;
            if (lo == hi || t == 0.0) {
                return sorted[lo];
            }
            final double a = sorted[lo];
            final double b = sorted[hi];
            final double diff = b - a;
            if (Double.isFinite(diff)) {
                return a + diff * t;
            }
            final double halfA = a * 0.5;
            final double halfB = b * 0.5;
            return Math.max(a, Math.min(b, (halfA + (halfB - halfA) * t) * 2.0));
        }

        static String[] percentile(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                double[] vals,
                double frac,
                boolean isCont
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    final double[] buf = new double[n];
                    int len = 0;
                    for (int r : part) {
                        if (Numbers.isFinite(vals[r])) {
                            buf[len++] = vals[r];
                        }
                    }
                    Arrays.sort(buf, 0, len);
                    final String val = formatDouble(evalPercentileSorted(buf, len, frac, isCont));
                    for (int r : part) {
                        out[r] = val;
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        if (lo > hi) {
                            out[part[i]] = "null";
                            continue;
                        }
                        final double[] buf = new double[hi - lo + 1];
                        int len = 0;
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            if (Numbers.isFinite(vals[part[j]])) {
                                buf[len++] = vals[part[j]];
                            }
                        }
                        Arrays.sort(buf, 0, len);
                        out[part[i]] = formatDouble(evalPercentileSorted(buf, len, frac, isCont));
                    }
                }
            }
            return out;
        }

        static String[] percentileDiscLong(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                long[] vals,
                double frac
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    final long[] buf = new long[n];
                    int len = 0;
                    for (int r : part) {
                        if (vals[r] != Numbers.LONG_NULL) {
                            buf[len++] = vals[r];
                        }
                    }
                    final String val;
                    if (len == 0) {
                        val = "null";
                    } else {
                        Arrays.sort(buf, 0, len);
                        val = Long.toString(buf[discretePercentileIndex(frac, len)]);
                    }
                    for (int r : part) {
                        out[r] = val;
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        if (lo > hi) {
                            out[part[i]] = "null";
                            continue;
                        }
                        final long[] buf = new long[hi - lo + 1];
                        int len = 0;
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            if (vals[part[j]] != Numbers.LONG_NULL) {
                                buf[len++] = vals[part[j]];
                            }
                        }
                        if (len == 0) {
                            out[part[i]] = "null";
                        } else {
                            Arrays.sort(buf, 0, len);
                            out[part[i]] = Long.toString(buf[discretePercentileIndex(frac, len)]);
                        }
                    }
                }
            }
            return out;
        }

        static String[] percentileArray(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                double[] vals,
                double[] fracs,
                boolean isCont
        ) {
            return percentileArray(rowCount, parts, frame, ts, vals, fracs, isCont, false);
        }

        static String[] percentileArray(
                int rowCount,
                int[][] parts,
                Frame frame,
                @Nullable long[] ts,
                double[] vals,
                double[] fracs,
                boolean isCont,
                boolean addZero
        ) {
            final String[] out = new String[rowCount];
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                final int[] los = new int[n];
                final int[] his = new int[n];
                final boolean[] excl = new boolean[n];
                computeBounds(part, frame, ts, los, his, excl);
                if (isAllWholeNoExcl(n, los, his, excl)) {
                    final double[] buf = new double[n];
                    int len = 0;
                    for (int r : part) {
                        if (Numbers.isFinite(vals[r])) {
                            buf[len++] = vals[r];
                        }
                    }
                    final String val;
                    if (len == 0) {
                        val = "null";
                    } else {
                        Arrays.sort(buf, 0, len);
                        final double[] res = new double[fracs.length];
                        for (int k = 0; k < fracs.length; k++) {
                            final double p = evalPercentileSorted(buf, len, fracs[k], isCont);
                            res[k] = addZero ? p + 0.0 : p;
                        }
                        val = formatDoubleArray(res);
                    }
                    for (int r : part) {
                        out[r] = val;
                    }
                } else {
                    for (int i = 0; i < n; i++) {
                        final int lo = los[i];
                        final int hi = his[i];
                        final boolean ex = excl[i];
                        if (lo > hi) {
                            out[part[i]] = "null";
                            continue;
                        }
                        final double[] buf = new double[hi - lo + 1];
                        int len = 0;
                        for (int j = lo; j <= hi; j++) {
                            if (ex && j == i) {
                                continue;
                            }
                            if (Numbers.isFinite(vals[part[j]])) {
                                buf[len++] = vals[part[j]];
                            }
                        }
                        if (len == 0) {
                            out[part[i]] = "null";
                        } else {
                            Arrays.sort(buf, 0, len);
                            final double[] res = new double[fracs.length];
                            for (int k = 0; k < fracs.length; k++) {
                                final double p = evalPercentileSorted(buf, len, fracs[k], isCont);
                                res[k] = addZero ? p + 0.0 : p;
                            }
                            out[part[i]] = formatDoubleArray(res);
                        }
                    }
                }
            }
            return out;
        }

        static String[] ema(
                int rowCount,
                int[][] parts,
                double[] vals,
                @Nullable double[] vols,
                @Nullable long[] ts,
                String kind,
                double param
        ) {
            final String[] out = new String[rowCount];
            final double tauMicros = switch (kind) {
                case "microsecond" -> (long) param;
                case "millisecond" -> (long) param * 1_000.0;
                case "second" -> (long) param * 1_000_000.0;
                case "minute" -> (int) param * 60_000_000.0;
                case "hour" -> (int) param * 3_600_000_000.0;
                case "day" -> (int) param * 86_400_000_000.0;
                default -> 0.0;
            };
            final boolean isTime = tauMicros > 0.0;
            final double fixedAlpha = kind.equals("alpha") ? param : kind.equals("period") ? 2.0 / (param + 1.0) : 0.0;
            for (int[] part : parts) {
                boolean hasEma = false;
                double ema = Double.NaN;
                double num = 0.0;
                double den = 0.0;
                long prevTs = 0L;
                for (int r : part) {
                    final double v = vals[r];
                    final long curTs = ts != null ? ts[r] : 0L;
                    final boolean valid = Numbers.isFinite(v) && (vols == null || (Numbers.isFinite(vols[r]) && vols[r] > 0.0));
                    if (valid) {
                        if (vols == null) {
                            if (hasEma && Numbers.isFinite(ema)) {
                                final double alpha = isTime
                                        ? (curTs > prevTs ? 1.0 - StrictMath.exp(-(double) (curTs - prevTs) / tauMicros) : 1.0)
                                        : fixedAlpha;
                                ema = alpha * v + (1.0 - alpha) * ema;
                            } else {
                                ema = v;
                                hasEma = true;
                            }
                        } else {
                            final double w = vols[r];
                            if (!hasEma) {
                                num = v * w;
                                den = w;
                                hasEma = true;
                            } else {
                                final double alpha = isTime
                                        ? (curTs > prevTs ? 1.0 - StrictMath.exp(-(double) (curTs - prevTs) / tauMicros) : 1.0)
                                        : fixedAlpha;
                                num = alpha * v * w + (1.0 - alpha) * num;
                                den = alpha * w + (1.0 - alpha) * den;
                            }
                            ema = num / den;
                        }
                    }
                    prevTs = curTs;
                    out[r] = hasEma ? formatDouble(ema) : "null";
                }
            }
            return out;
        }

        static String[] subsampleCadence(int rowCount, int[][] parts, long stride, @Nullable Long seed) {
            final long offset = stride <= 1 ? 0L : (seed == null ? 0L : CadenceFunctionFactory.deterministicOffset(seed, stride));
            return subsampleCadenceWithOffset(rowCount, parts, stride, offset);
        }

        static String[] subsampleCadenceWithOffset(int rowCount, int[][] parts, long stride, long offset) {
            final String[] out = new String[rowCount];
            Arrays.fill(out, "false");
            for (int[] part : parts) {
                final int n = part.length;
                if (n == 0) {
                    continue;
                }
                if (stride <= 1) {
                    for (int r : part) {
                        out[r] = "true";
                    }
                    continue;
                }
                out[part[0]] = "true";
                if (stride <= n) {
                    out[part[n - 1]] = "true";
                    for (long idx = stride + offset; idx < n; idx += stride) {
                        out[part[(int) idx]] = "true";
                    }
                }
            }
            return out;
        }

        static String[] subsampleUniform(int rowCount, int[][] parts, int target) {
            final String[] out = new String[rowCount];
            Arrays.fill(out, "false");
            for (int[] part : parts) {
                final int n = part.length;
                if (n <= target) {
                    for (int r : part) {
                        out[r] = "true";
                    }
                } else {
                    for (int k = 0; k < target; k++) {
                        final int idx = (int) (((long) k * (n - 1) + (target - 1) / 2L) / (target - 1));
                        out[part[idx]] = "true";
                    }
                }
            }
            return out;
        }

        static String[] subsampleM4OrMinMax(int rowCount, int[][] parts, long[] ts, double[] vals, int target, boolean isM4) {
            final String[] out = new String[rowCount];
            Arrays.fill(out, "false");
            final int perBucket = isM4 ? 4 : 2;
            for (int[] part : parts) {
                final IntList valid = new IntList();
                for (int r : part) {
                    if (Numbers.isFinite(vals[r]) && ts[r] != Numbers.LONG_NULL) {
                        valid.add(r);
                    }
                }
                final int n = valid.size();
                if (n == 0) {
                    continue;
                }
                if (n <= target) {
                    for (int i = 0; i < n; i++) {
                        out[valid.getQuick(i)] = "true";
                    }
                    continue;
                }
                final int numBuckets = Math.max(1, target / perBucket);
                final long minTs = ts[valid.getQuick(0)];
                final long maxTs = ts[valid.getQuick(n - 1)];
                final long span = maxTs - minTs;
                final long q = Long.divideUnsigned(span, numBuckets);
                final long rem = Long.remainderUnsigned(span, numBuckets);
                int pos = 0;
                int selected = 0;
                for (int b = 0; b < numBuckets && pos < n && selected < target; b++) {
                    final long nextStart;
                    if (b + 1 < numBuckets) {
                        final long nextOff = q * (b + 1L) + Long.divideUnsigned(rem * (b + 1L), numBuckets);
                        nextStart = minTs + nextOff;
                    } else {
                        nextStart = maxTs;
                    }
                    final int start = pos;
                    if (b + 1 < numBuckets) {
                        while (pos < n && Long.compareUnsigned(ts[valid.getQuick(pos)] - minTs, nextStart - minTs) < 0) {
                            pos++;
                        }
                    } else {
                        pos = n;
                    }
                    if (pos == start) {
                        continue;
                    }
                    int firstIdx = start;
                    int lastIdx = pos - 1;
                    int minIdx = start;
                    int maxIdx = start;
                    double minVal = vals[valid.getQuick(start)];
                    double maxVal = minVal;
                    for (int i = start + 1; i < pos; i++) {
                        final double v = vals[valid.getQuick(i)];
                        if (v < minVal) {
                            minVal = v;
                            minIdx = i;
                        }
                        if (v > maxVal) {
                            maxVal = v;
                            maxIdx = i;
                        }
                    }
                    final int[] picks = isM4 ? new int[]{firstIdx, minIdx, maxIdx, lastIdx} : new int[]{minIdx, maxIdx};
                    Arrays.sort(picks);
                    int prev = -1;
                    for (int p : picks) {
                        if (p != prev && selected < target) {
                            out[valid.getQuick(p)] = "true";
                            prev = p;
                            selected++;
                        }
                    }
                }
            }
            return out;
        }

        private static double lttbTsDelta(long later, long earlier) {
            final long delta = later - earlier;
            return delta >= 0 ? (double) delta : 2.0 * (double) ((delta >>> 1) | (delta & 1));
        }

        private static void lttbRange(long[] ts, double[] vals, int[] valid, int start, int end, int m, boolean[] keep) {
            final int n = end - start;
            if (n <= m) {
                for (int i = start; i < end; i++) {
                    keep[valid[i]] = true;
                }
                return;
            }
            final int[] cand;
            if (m > 2 && (long) n - 2 > 8L * (m - 2)) {
                final int nInner = n - 2;
                final int bins = 2 * (m - 2);
                final int interiorStart = start + 1;
                final IntList list = new IntList(bins * 2 + 2);
                list.add(start);
                for (int b = 0; b < bins; b++) {
                    final int binStart = interiorStart + (int) ((long) b * nInner / bins);
                    final int binEnd = interiorStart + (int) ((long) (b + 1) * nInner / bins);
                    int minIdx = binStart;
                    int maxIdx = binStart;
                    double minVal = vals[valid[binStart]];
                    double maxVal = minVal;
                    for (int j = binStart + 1; j < binEnd; j++) {
                        final double v = vals[valid[j]];
                        if (v < minVal) {
                            minVal = v;
                            minIdx = j;
                        }
                        if (v > maxVal) {
                            maxVal = v;
                            maxIdx = j;
                        }
                    }
                    if (minIdx == maxIdx) {
                        list.add(minIdx);
                    } else if (minIdx < maxIdx) {
                        list.add(minIdx);
                        list.add(maxIdx);
                    } else {
                        list.add(maxIdx);
                        list.add(minIdx);
                    }
                }
                list.add(end - 1);
                cand = new int[list.size()];
                for (int i = 0; i < cand.length; i++) {
                    cand[i] = list.getQuick(i);
                }
            } else {
                cand = new int[n];
                for (int i = 0; i < n; i++) {
                    cand[i] = start + i;
                }
            }
            final int cn = cand.length;
            if (cn < 2) {
                for (int idx : cand) {
                    keep[valid[idx]] = true;
                }
                return;
            }
            keep[valid[cand[0]]] = true;
            final double bucketSize = (double) (cn - 2) / (m - 2);
            int prevSelected = 0;
            for (int bucket = 0; bucket < m - 2; bucket++) {
                final int bucketStart = (int) (bucket * bucketSize) + 1;
                final int bucketEnd = Math.min((int) ((bucket + 1) * bucketSize) + 1, cn - 1);
                final int nextStart = bucketEnd;
                final int nextEnd = (bucket == m - 3 || (int) ((bucket + 2) * bucketSize) + 1 > cn - 1) ? cn : (int) ((bucket + 2) * bucketSize) + 1;
                final long axTs = ts[valid[cand[prevSelected]]];
                final double ay = vals[valid[cand[prevSelected]]];
                double avgDx = 0.0;
                double avgY = 0.0;
                final int nextLen = nextEnd - nextStart;
                for (int j = nextStart; j < nextEnd; j++) {
                    avgDx += lttbTsDelta(ts[valid[cand[j]]], axTs);
                    avgY += vals[valid[cand[j]]];
                }
                if (nextLen > 0) {
                    avgDx /= nextLen;
                    avgY /= nextLen;
                }
                double maxArea = -1.0;
                int maxIdx = bucketStart;
                boolean nonFinite = false;
                for (int j = bucketStart; j < bucketEnd; j++) {
                    final double dbx = lttbTsDelta(ts[valid[cand[j]]], axTs);
                    final double by = vals[valid[cand[j]]];
                    final double area = Math.abs(dbx * (avgY - ay) - avgDx * (by - ay));
                    nonFinite |= !Numbers.isFinite(area);
                    if (area > maxArea) {
                        maxArea = area;
                        maxIdx = j;
                    }
                }
                if (nonFinite) {
                    double avgYRescaled;
                    if (Numbers.isFinite(avgY)) {
                        avgYRescaled = Math.scalb(avgY, -100);
                    } else {
                        avgYRescaled = 0.0;
                        for (int j = nextStart; j < nextEnd; j++) {
                            avgYRescaled += Math.scalb(vals[valid[cand[j]]], -100);
                        }
                        if (nextLen > 0) {
                            avgYRescaled /= nextLen;
                        }
                    }
                    final double ayRescaled = Math.scalb(ay, -100);
                    final double avgDy = avgYRescaled - ayRescaled;
                    maxArea = -1.0;
                    maxIdx = bucketStart;
                    for (int j = bucketStart; j < bucketEnd; j++) {
                        final double dbx = lttbTsDelta(ts[valid[cand[j]]], axTs);
                        final double dby = Math.scalb(vals[valid[cand[j]]], -100) - ayRescaled;
                        final double area = Math.abs(dbx * avgDy - avgDx * dby);
                        if (area > maxArea) {
                            maxArea = area;
                            maxIdx = j;
                        }
                    }
                }
                keep[valid[cand[maxIdx]]] = true;
                prevSelected = maxIdx;
            }
            keep[valid[cand[cn - 1]]] = true;
        }

        static String[] subsampleLttb(int rowCount, int[][] parts, long[] ts, double[] vals, int target, long gapThreshold) {
            final boolean[] keep = new boolean[rowCount];
            for (int[] part : parts) {
                final IntList validList = new IntList();
                for (int r : part) {
                    if (Numbers.isFinite(vals[r]) && ts[r] != Numbers.LONG_NULL) {
                        validList.add(r);
                    }
                }
                final int n = validList.size();
                if (n == 0) {
                    continue;
                }
                final int[] valid = new int[n];
                for (int i = 0; i < n; i++) {
                    valid[i] = validList.getQuick(i);
                }
                if (gapThreshold == 0 || gapThreshold == -1L) {
                    lttbRange(ts, vals, valid, 0, n, target, keep);
                } else {
                    final IntList segStarts = new IntList();
                    final IntList segSizes = new IntList();
                    int segStart = 0;
                    for (int i = 1; i <= n; i++) {
                        final boolean isGap = i < n && Long.compareUnsigned(ts[valid[i]] - ts[valid[i - 1]], gapThreshold) > 0;
                        if (isGap || i == n) {
                            segStarts.add(segStart);
                            segSizes.add(i - segStart);
                            segStart = i;
                        }
                    }
                    final int segCount = segStarts.size();
                    int floorTotal = 0;
                    for (int s = 0; s < segCount; s++) {
                        floorTotal += Math.min(2, segSizes.getQuick(s));
                    }
                    final int[] segTargets = new int[segCount];
                    if (floorTotal >= target) {
                        for (int s = 0; s < segCount; s++) {
                            segTargets[s] = Math.min(2, segSizes.getQuick(s));
                        }
                    } else {
                        final int budget = target - floorTotal;
                        int allocated = 0;
                        for (int s = 0; s < segCount; s++) {
                            final int sz = segSizes.getQuick(s);
                            final int fl = Math.min(2, sz);
                            final int extra = (int) ((long) sz * budget / n);
                            segTargets[s] = Math.min(fl + extra, sz);
                            allocated += segTargets[s];
                        }
                        for (int s = segCount - 1; allocated > target && s >= 0; s--) {
                            final int fl = Math.min(2, segSizes.getQuick(s));
                            if (segTargets[s] > fl) {
                                final int trim = Math.min(segTargets[s] - fl, allocated - target);
                                segTargets[s] -= trim;
                                allocated -= trim;
                            }
                        }
                    }
                    for (int s = 0; s < segCount; s++) {
                        final int st = segStarts.getQuick(s);
                        final int sz = segSizes.getQuick(s);
                        lttbRange(ts, vals, valid, st, st + sz, segTargets[s], keep);
                    }
                }
            }
            final String[] out = new String[rowCount];
            for (int r = 0; r < rowCount; r++) {
                out[r] = keep[r] ? "true" : "false";
            }
            return out;
        }

        private static @Nullable double[] sdtSlopes(long anchorTs, double anchorVal, long pointTs, double pointVal, double dev) {
            final long time = pointTs - anchorTs;
            final double rise = pointVal - anchorVal;
            final double lo;
            final double hi;
            if (dev == 0.0) {
                final double s = rise / (double) time;
                lo = s;
                hi = s;
            } else {
                if (!Numbers.isFinite(rise)) {
                    return null;
                }
                final double t0 = Math.nextDown(-rise) + dev;
                final double t1 = Math.nextDown(rise) + dev;
                if (!Numbers.isFinite(t0) || !Numbers.isFinite(t1)) {
                    return null;
                }
                final double top0 = Math.nextDown(t0);
                final double top1 = Math.nextDown(t1);
                final double w = (double) time;
                final double w0;
                final double w1;
                if (time > (1L << 53)) {
                    final double up = Math.nextUp(w);
                    final double dn = Math.nextDown(w);
                    w0 = top0 >= 0.0 ? up : dn;
                    w1 = top1 >= 0.0 ? up : dn;
                } else {
                    w0 = w;
                    w1 = w;
                }
                lo = -Math.nextDown(top0 / w0);
                hi = Math.nextDown(top1 / w1);
            }
            return Numbers.isFinite(lo) && Numbers.isFinite(hi) && lo <= hi ? new double[]{lo, hi} : null;
        }

        static String[] subsampleSdt(int rowCount, int[][] parts, long[] ts, double[] vals, double dev, boolean ignoreNulls) {
            final boolean[] keep = new boolean[rowCount];
            for (int[] part : parts) {
                boolean hasDoor = false;
                int anchorRow = -1;
                long anchorTs = 0;
                double anchorVal = 0.0;
                int lastRow = -1;
                long lastTs = 0;
                double lastVal = 0.0;
                double lo = Double.NEGATIVE_INFINITY;
                double hi = Double.POSITIVE_INFINITY;
                for (int r : part) {
                    final long t = ts[r];
                    final double v = vals[r];
                    if (t == Numbers.LONG_NULL || !Numbers.isFinite(v)) {
                        keep[r] = !ignoreNulls;
                        if (!ignoreNulls) {
                            hasDoor = false;
                        }
                        continue;
                    }
                    keep[r] = true;
                    if (!hasDoor) {
                        hasDoor = true;
                        anchorRow = lastRow = r;
                        anchorTs = lastTs = t;
                        anchorVal = lastVal = v;
                        lo = Double.NEGATIVE_INFINITY;
                        hi = Double.POSITIVE_INFINITY;
                        continue;
                    }
                    final boolean isForward = t > lastTs && (t - anchorTs) > 0;
                    final double[] passing = isForward ? sdtSlopes(anchorTs, anchorVal, t, v, dev) : null;
                    if (passing == null) {
                        anchorRow = lastRow = r;
                        anchorTs = lastTs = t;
                        anchorVal = lastVal = v;
                        lo = Double.NEGATIVE_INFINITY;
                        hi = Double.POSITIVE_INFINITY;
                        continue;
                    }
                    final double nextLo = Math.max(passing[0], lo);
                    final double nextHi = Math.min(passing[1], hi);
                    if (nextLo <= nextHi) {
                        if (lastRow != anchorRow) {
                            keep[lastRow] = false;
                        }
                        lastRow = r;
                        lastTs = t;
                        lastVal = v;
                        lo = nextLo;
                        hi = nextHi;
                    } else {
                        anchorRow = lastRow;
                        anchorTs = lastTs;
                        anchorVal = lastVal;
                        final double[] next = sdtSlopes(anchorTs, anchorVal, t, v, dev);
                        if (next != null) {
                            lastRow = r;
                            lastTs = t;
                            lastVal = v;
                            lo = next[0];
                            hi = next[1];
                        } else {
                            anchorRow = lastRow = r;
                            anchorTs = lastTs = t;
                            anchorVal = lastVal = v;
                            lo = Double.NEGATIVE_INFINITY;
                            hi = Double.POSITIVE_INFINITY;
                        }
                    }
                }
            }
            final String[] out = new String[rowCount];
            for (int r = 0; r < rowCount; r++) {
                out[r] = keep[r] ? "true" : "false";
            }
            return out;
        }
    }

    private static String filterByFlags(String header, String[] col1, String[] col2, String[] flags) {
        final StringBuilder sb = new StringBuilder(header).append('\n');
        for (int r = 0; r < flags.length; r++) {
            if ("true".equals(flags[r])) {
                sb.append(col1[r]).append('\t').append(col2[r]).append('\n');
            }
        }
        return sb.toString();
    }

    private static int[][] partitionAndSortDecimalTable(RefTable dw, String window) {
        final int n = dw.rowCount;
        final long[] id = dw.longs("id");
        final long[] k = dw.longs("k");
        final long[] g = dw.longs("g");
        final long[] ts = dw.longs("ts");
        return switch (window) {
            case "" -> RefWindow.partitionAndSort(n, null, null);
            case "PARTITION BY k" -> RefWindow.partitionAndSort(n, r -> k[r], null);
            case "ORDER BY ts" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
            case "PARTITION BY k ORDER BY ts" ->
                    RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[a], ts[b]));
            case "ORDER BY g, id DESC" -> RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(g[a], g[b]);
                return c != 0 ? c : Long.compare(id[b], id[a]);
            });
            case "PARTITION BY g ORDER BY ts DESC" ->
                    RefWindow.partitionAndSort(n, r -> g[r], (a, b) -> Long.compare(ts[b], ts[a]));
            default -> throw new IllegalArgumentException(window);
        };
    }

    private static boolean isBackwardRangeScan(String window, RefWindow.Frame frame) {
        final long effHi = frame.excludeCurrent && frame.hi == 0 ? -1L : frame.hi;
        return window.endsWith("ORDER BY ts DESC") && frame.kind == RefWindow.FrameKind.TIME_RANGE && frame.lo <= effHi;
    }

    private static int[] reverseOrder(int n) {
        final int[] order = new int[n];
        for (int i = 0; i < n; i++) {
            order[i] = n - 1 - i;
        }
        return order;
    }

    private static int[][] partitionAndSortDecimalTableBackward(RefTable dw, String window) {
        final int n = dw.rowCount;
        final long[] g = dw.longs("g");
        final long[] ts = dw.longs("ts");
        if (window.equals("PARTITION BY g ORDER BY ts DESC")) {
            return RefWindow.partitionAndSort(n, r -> g[r], (a, b) -> {
                final int c = Long.compare(ts[b], ts[a]);
                return c != 0 ? c : Integer.compare(b, a);
            });
        }
        throw new IllegalArgumentException(window);
    }

    private void assertBatchFollowupDecimalCalls(String table, RefTable data, int[][] baseParts, String window, String frame) throws Exception {
        final String over = " OVER (" + window + ' ' + frame + ") ";
        final StringSink calls = new StringSink();
        final String[][] columns = {{"d8", "1", "3"}, {"d16", "2", "5"}, {"d32", "3", "6"}, {"d64", "4", "8"}, {"d128", "5", "9"}, {"d256", "6", "4"}};
        final StringBuilder header = new StringBuilder("id");
        final List<String[]> outCols = new ArrayList<>();
        outCols.add(data.text("id"));
        final int n = data.rowCount;
        final long[] ts = data.longs("ts");
        final RefWindow.Frame refFrame = RefWindow.Frame.parse(frame, window.contains("ORDER BY"));
        final boolean isBackwardScan = isBackwardRangeScan(window, refFrame);
        final int[][] parts = isBackwardScan ? partitionAndSortDecimalTableBackward(data, window) : baseParts;
        for (String[] column : columns) {
            final String colName = column[0];
            final int scale = Integer.parseInt(column[1]);
            final int rescale = Integer.parseInt(column[2]);
            final BigDecimal[] vals = data.decimals(colName);
            for (String name : new String[]{"sum", "avg", "min", "max"}) {
                calls.put(name).put('(').put(colName).put(')').put(over).put(name).put('_').put(colName).put(", ");
                header.append('\t').append(name).append('_').append(colName);
            }
            outCols.add(RefWindow.decimalSum(n, parts, refFrame, ts, vals, scale));
            outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, vals, scale));
            outCols.add(RefWindow.decimalMinMax(n, parts, refFrame, ts, vals, false));
            outCols.add(RefWindow.decimalMinMax(n, parts, refFrame, ts, vals, true));
            calls.put("avg(").put(colName).put(", ").put(column[2]).put(')').put(over).put("r_").put(colName).put(", ");
            header.append("\tr_").append(colName);
            outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, vals, rescale));
        }
        calls.put("avg(d32, 1)").put(over).put("rd32, avg(d64, 2)").put(over).put("rd64, avg(d128, 1)").put(over).put("rd128, sum(dn)").put(over)
                .put("sn, avg(dn)").put(over).put("an, max(dn)").put(over).put("mn");
        header.append("\trd32\trd64\trd128\tsn\tan\tmn");
        outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, data.decimals("d32"), 1));
        outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, data.decimals("d64"), 2));
        outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, data.decimals("d128"), 1, 34));
        final BigDecimal[] dn = data.decimals("dn");
        outCols.add(RefWindow.decimalSum(n, parts, refFrame, ts, dn, 4));
        outCols.add(RefWindow.decimalAvg(n, parts, refFrame, ts, dn, 4));
        outCols.add(RefWindow.decimalMinMax(n, parts, refFrame, ts, dn, true));
        final String expected = isBackwardScan
                ? buildTableOrdered(header.toString(), reverseOrder(n), outCols.toArray(new String[0][]))
                : buildTable(header.toString(), n, outCols.toArray(new String[0][]));
        assertBatchExact("SELECT id, " + calls + " FROM " + table, expected);
    }

    private static int[][] partitionAndSortWk(RefTable wk, String window) {
        final int n = wk.rowCount;
        final long[] id = wk.longs("id");
        final long[] k = wk.longs("k");
        final long[] g = wk.longs("g");
        final String[] s = wk.text("s");
        final boolean[] sNull = wk.nulls("s");
        final String[] y = wk.text("y");
        final boolean[] yNull = wk.nulls("y");
        final double[] d = wk.doubles("d");
        final long[] ts = wk.longs("ts");
        return switch (window) {
            case "" -> RefWindow.partitionAndSort(n, null, null);
            case "PARTITION BY k" -> RefWindow.partitionAndSort(n, r -> k[r], null);
            case "ORDER BY ts" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
            case "PARTITION BY k ORDER BY ts" ->
                    RefWindow.partitionAndSort(n, r -> k[r], (a, b) -> Long.compare(ts[a], ts[b]));
            case "ORDER BY g, id DESC" -> RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(g[a], g[b]);
                return c != 0 ? c : Long.compare(id[b], id[a]);
            });
            case "PARTITION BY s ORDER BY g" ->
                    RefWindow.partitionAndSort(n, r -> sNull[r] ? null : s[r], (a, b) -> Long.compare(g[a], g[b]));
            case "PARTITION BY s, k % 3 ORDER BY d DESC" -> RefWindow.partitionAndSort(n,
                    r -> (sNull[r] ? "<NULL>" : "V:" + s[r]) + "|" + (k[r] % 3),
                    (a, b) -> RefWindow.cmpDouble(d[a], d[b], false));
            case "ORDER BY ts DESC" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[b], ts[a]));
            case "PARTITION BY y ORDER BY ts DESC" ->
                    RefWindow.partitionAndSort(n, r -> yNull[r] ? null : y[r], (a, b) -> Long.compare(ts[b], ts[a]));
            default -> throw new IllegalArgumentException(window);
        };
    }

    private static int[][] partitionAndSortWkReversed(RefTable wk, String window) {
        final int n = wk.rowCount;
        final long[] id = wk.longs("id");
        final long[] k = wk.longs("k");
        final long[] g = wk.longs("g");
        final String[] s = wk.text("s");
        final boolean[] sNull = wk.nulls("s");
        final String[] y = wk.text("y");
        final boolean[] yNull = wk.nulls("y");
        final double[] d = wk.doubles("d");
        final long[] ts = wk.longs("ts");
        return switch (window) {
            case "ORDER BY g, id DESC" -> RefWindow.partitionAndSort(n, null, (a, b) -> {
                final int c = Long.compare(g[b], g[a]);
                return c != 0 ? c : Long.compare(id[a], id[b]);
            });
            case "PARTITION BY s ORDER BY g" ->
                    RefWindow.partitionAndSort(n, r -> sNull[r] ? null : s[r], (a, b) -> Long.compare(g[b], g[a]));
            case "PARTITION BY s, k % 3 ORDER BY d DESC" -> RefWindow.partitionAndSort(n,
                    r -> (sNull[r] ? "<NULL>" : "V:" + s[r]) + "|" + (k[r] % 3),
                    (a, b) -> RefWindow.cmpDouble(d[a], d[b], true));
            case "ORDER BY ts DESC" -> RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
            case "PARTITION BY y ORDER BY ts DESC" ->
                    RefWindow.partitionAndSort(n, r -> yNull[r] ? null : y[r], (a, b) -> Long.compare(ts[a], ts[b]));
            default -> throw new IllegalArgumentException(window);
        };
    }

    private static int[][] partitionAndSortWkBackward(RefTable wk, String window) {
        final int n = wk.rowCount;
        final String[] y = wk.text("y");
        final boolean[] yNull = wk.nulls("y");
        final long[] ts = wk.longs("ts");
        final IntBinaryOperator cmpTsDescRevTies = (a, b) -> {
            final int c = Long.compare(ts[b], ts[a]);
            return c != 0 ? c : Integer.compare(b, a);
        };
        return switch (window) {
            case "ORDER BY ts DESC" -> RefWindow.partitionAndSort(n, null, cmpTsDescRevTies);
            case "PARTITION BY y ORDER BY ts DESC" ->
                    RefWindow.partitionAndSort(n, r -> yNull[r] ? null : y[r], cmpTsDescRevTies);
            default -> throw new IllegalArgumentException(window);
        };
    }

    private void assertBatchWindowFrameCalls(
            RefTable wk,
            int[][] baseParts,
            double[] specialVals,
            double[] exactVals,
            boolean[] specialNull,
            long[] extremeVals,
            double[] sparseD,
            String window,
            String frame
    ) throws Exception {
        final String over = " OVER (" + window + ' ' + frame + ") ";
        final String special = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN -id * 1e308 * 10 WHEN 2 THEN 1.7976931348623157e308 "
                + "WHEN 3 THEN 4.9e-324 WHEN 4 THEN -0.0 WHEN 5 THEN 1e17 ELSE d END";
        final String exact = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN -id * 1e308 * 10 WHEN 4 THEN -0.0 ELSE d END";
        final boolean isSliding = !frame.isEmpty() && !frame.contains("UNBOUNDED PRECEDING") && !frame.startsWith("ROWS BETWEEN CURRENT ROW AND CURRENT ROW");
        final String summed = isSliding ? exact : special;
        final double[] summedVals = isSliding ? exactVals : specialVals;
        final boolean isSquaredSpecial = frame.isEmpty() || frame.endsWith("UNBOUNDED PRECEDING AND CURRENT ROW") || frame.endsWith("UNBOUNDED FOLLOWING");
        final String squared = isSquaredSpecial ? special : exact;
        final double[] squaredVals = isSquaredSpecial ? specialVals : exactVals;
        final String extreme = "CASE id % 13 WHEN 0 THEN 9_223_372_036_854_775_807 WHEN 1 THEN -9_223_372_036_854_775_807 WHEN 2 THEN 9_223_372_036_854_775_806 "
                + "WHEN 3 THEN -9_223_372_036_854_775_806 ELSE v END";

        final int n = wk.rowCount;
        final long[] ts = wk.longs("ts");
        final double[] d = wk.doubles("d");
        final double[] f = wk.doubles("f");
        final double[] vD = wk.doubles("v");
        final double[] iD = wk.doubles("i");
        final long[] v = wk.longs("v");
        final long[] iv = wk.longs("i");
        final long[] m = wk.longs("m");
        final long[] nv = wk.longs("n");
        final long[] nn = wk.longs("nn");
        final RefWindow.Frame rf = RefWindow.Frame.parse(frame, window.contains("ORDER BY"));
        final boolean isBackwardScan = isBackwardRangeScan(window, rf);
        final int[][] parts = isBackwardScan ? partitionAndSortWkBackward(wk, window) : baseParts;

        final StringSink calls = new StringSink();
        final StringBuilder header = new StringBuilder("id");
        final List<String[]> cols = new ArrayList<>();
        cols.add(wk.text("id"));

        for (String name : new String[]{"sum", "avg", "ksum", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp"}) {
            final boolean useSummed = name.endsWith("sum") || name.equals("avg");
            calls.put(name).put("(d)").put(over).put("+ 0.0 ").put(name).put("_d, ");
            calls.put(name).put('(').put(useSummed ? summed : squared).put(')').put(over).put("+ 0.0 ").put(name).put("_x, ");
            header.append('\t').append(name).append("_d\t").append(name).append("_x");
            final double[] xVals = useSummed ? summedVals : squaredVals;
            switch (name) {
                case "sum" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.sumDouble(n, parts, rf, ts, d)));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.sumDouble(n, parts, rf, ts, xVals)));
                }
                case "avg" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.avgDouble(n, parts, rf, ts, d)));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.avgDouble(n, parts, rf, ts, xVals)));
                }
                case "ksum" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.ksumDouble(n, parts, rf, ts, d)));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.ksumDouble(n, parts, rf, ts, xVals)));
                }
                case "stddev", "stddev_samp" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, d, "stddev_samp")));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, xVals, "stddev_samp")));
                }
                case "stddev_pop" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, d, "stddev_pop")));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, xVals, "stddev_pop")));
                }
                case "variance", "var_samp" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, d, "var_samp")));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, xVals, "var_samp")));
                }
                case "var_pop" -> {
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, d, "var_pop")));
                    cols.add(RefWindow.canonicalizeNegZero(RefWindow.statDouble(n, parts, rf, ts, xVals, "var_pop")));
                }
                default -> throw new IllegalArgumentException(name);
            }
        }
        calls.put("sum(i)").put(over).put("sum_i, avg(f)").put(over).put("avg_f, stddev(v)").put(over).put("sd_v, ");
        header.append("\tsum_i\tavg_f\tsd_v");
        cols.add(RefWindow.sumDouble(n, parts, rf, ts, iD));
        cols.add(RefWindow.avgDouble(n, parts, rf, ts, f));
        cols.add(RefWindow.statDouble(n, parts, rf, ts, vD, "stddev_samp"));
        for (String name : new String[]{"covar_pop", "covar_samp", "corr"}) {
            calls.put(name).put("(d, f)").put(over).put(name).put("_df, ");
            calls.put(name).put("(v, ").put(squared).put(')').put(over).put(name).put("_vx, ");
            header.append('\t').append(name).append("_df\t").append(name).append("_vx");
            cols.add(RefWindow.bivariateDouble(n, parts, rf, ts, d, f, name));
            cols.add(RefWindow.bivariateDouble(n, parts, rf, ts, vD, squaredVals, name));
        }
        calls.put("count()").put(over).put("c, count(*)").put(over).put("cs, count(d)").put(over).put("cd, count(").put(special).put(')').put(over)
                .put("cx, count(y)").put(over).put("cy, count(i)").put(over).put("ci, count(e8)").put(over).put("c8, count(e64)").put(over)
                .put("c64, count(e128)").put(over).put("c128, count(e256)").put(over).put("c256, ");
        header.append("\tc\tcs\tcd\tcx\tcy\tci\tc8\tc64\tc128\tc256");
        final String[] cntStar = RefWindow.countStar(n, parts, rf, ts);
        cols.add(cntStar);
        cols.add(cntStar);
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("d")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, specialNull));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("y")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("i")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("e8")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("e64")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("e128")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, wk.nulls("e256")));
        for (String name : new String[]{"min", "max"}) {
            final boolean isMax = name.equals("max");
            for (String column : new String[]{"d", "f", "v", "i", "m", "n", "nn"}) {
                calls.put(name).put('(').put(column).put(')').put(over).put(name).put('_').put(column).put(", ");
                header.append('\t').append(name).append('_').append(column);
            }
            cols.add(RefWindow.minMaxDouble(n, parts, rf, ts, d, isMax));
            cols.add(RefWindow.minMaxDouble(n, parts, rf, ts, f, isMax));
            cols.add(RefWindow.minMaxLong(n, parts, rf, ts, v, isMax));
            cols.add(RefWindow.minMaxLong(n, parts, rf, ts, iv, isMax));
            cols.add(RefWindow.minMaxTimestamp(n, parts, rf, ts, m, isMax, false, true));
            cols.add(RefWindow.minMaxTimestamp(n, parts, rf, ts, nv, isMax, false, false));
            cols.add(RefWindow.minMaxTimestamp(n, parts, rf, ts, nn, isMax, true, false));
            calls.put(name).put('(').put(special).put(')').put(over).put(name).put("_x, ");
            calls.put(name).put('(').put(extreme).put(')').put(over).put(name).put("_e, ");
            header.append('\t').append(name).append("_x\t").append(name).append("_e");
            cols.add(RefWindow.minMaxDouble(n, parts, rf, ts, specialVals, isMax));
            cols.add(RefWindow.minMaxLong(n, parts, rf, ts, extremeVals, isMax));
        }
        calls.put("sum(CASE WHEN id % 4 = 0 THEN d END)").put(over).put("+ 0.0 sum_sparse");
        header.append("\tsum_sparse");
        cols.add(RefWindow.canonicalizeNegZero(RefWindow.sumDouble(n, parts, rf, ts, sparseD)));
        final String expected = isBackwardScan
                ? buildTableOrdered(header.toString(), reverseOrder(n), cols.toArray(new String[0][]))
                : buildTable(header.toString(), n, cols.toArray(new String[0][]));
        // Both Legacy and Batch compute sliding-frame corr() in O(1) via sum(y^2) - sum(y)^2/n;
        // on sorted ORDER BY d DESC (d ~ 50, step 1/512) that formula's IEEE-754 condition number
        // is ~6e8 (~5e-9 vs exact Welford). Keep 1e-9 on every other column and window.
        final double corrTol = isSliding && window.contains("ORDER BY d") ? 1e-8 : 1e-9;
        assertBatchWithStatisticsTolerance("SELECT id, " + calls + " FROM wk",
                expected,
                corrTol,
                "stddev", "var", "sd_", "covar", "corr", "sum_x", "avg_x", "ksum_x");
    }

    private void assertBatchAllTypesFrame(RefTable at, int[][] parts, @Nullable int[][] partsRev, String windowClause, String frameSql, boolean includeInt) throws Exception {
        final String functions = "sum(a_double) OVER w s, avg(a_long) OVER w a, count(a_int) OVER w c, count(*) OVER w cs, "
                + "min(a_double) OVER w mi, max(a_long) OVER w ma, first_value(a_double) OVER w f, last_value(a_long) OVER w l, "
                + "first_value(a_double) IGNORE NULLS OVER w fi, last_value(a_long) IGNORE NULLS OVER w li, nth_value(a_int, 3) OVER w n";
        final String wSpec = frameSql.isEmpty() ? windowClause : windowClause + " " + frameSql;
        final String sql = "SELECT ts, " + (includeInt ? "a_int, " : "") + functions + " FROM all_types WINDOW w AS (" + wSpec + ")";
        final int n = at.rowCount;
        final long[] ts = at.longs("ts");
        final RefWindow.Frame rf = RefWindow.Frame.parse(frameSql, windowClause.contains("ORDER BY"));
        final boolean mirrorLast = partsRev != null && rf.kind == RefWindow.FrameKind.WHOLE && !rf.excludeCurrent;
        final List<String[]> cols = new ArrayList<>();
        cols.add(at.text("ts"));
        if (includeInt) {
            cols.add(at.text("a_int"));
        }
        cols.add(RefWindow.sumDouble(n, parts, rf, ts, at.doubles("a_double")));
        cols.add(RefWindow.avgDouble(n, parts, rf, ts, at.doubles("a_long")));
        cols.add(RefWindow.countCol(n, parts, rf, ts, at.nulls("a_int")));
        cols.add(RefWindow.countStar(n, parts, rf, ts));
        cols.add(RefWindow.minMaxDouble(n, parts, rf, ts, at.doubles("a_double"), false));
        cols.add(RefWindow.minMaxLong(n, parts, rf, ts, at.longs("a_long"), true));
        cols.add(RefWindow.firstValue(n, parts, rf, ts, false, at.nulls("a_double"), at.text("a_double"), "null"));
        cols.add(mirrorLast
                ? RefWindow.firstValue(n, partsRev, rf, ts, false, at.nulls("a_long"), at.text("a_long"), "null")
                : RefWindow.lastValue(n, parts, rf, ts, false, at.nulls("a_long"), at.text("a_long"), "null"));
        cols.add(RefWindow.firstValue(n, parts, rf, ts, true, at.nulls("a_double"), at.text("a_double"), "null"));
        cols.add(mirrorLast
                ? RefWindow.firstValue(n, partsRev, rf, ts, true, at.nulls("a_long"), at.text("a_long"), "null")
                : RefWindow.lastValue(n, parts, rf, ts, true, at.nulls("a_long"), at.text("a_long"), "null"));
        cols.add(RefWindow.nthValue(n, parts, rf, ts, 3, false, at.nulls("a_int"), at.text("a_int"), "null"));
        final String header = (includeInt ? "ts\ta_int\t" : "ts\t") + "s\ta\tc\tcs\tmi\tma\tf\tl\tfi\tli\tn";
        assertBatch(sql, buildTable(header, n, cols.toArray(new String[0][])), "ts");
    }

    private static String wkNullString(String type) {
        return switch (type) {
            case "v", "i", "d", "f" -> "null";
            default -> "";
        };
    }

    private void assertBatchWindowKernelValueCalls(RefTable wk, int[][] parts, @Nullable int[][] partsRev, String window, String frame, String[] types) throws Exception {
        final StringSink calls = new StringSink();
        final String over = " OVER (" + window + ' ' + frame + ") ";
        final int n = wk.rowCount;
        final long[] ts = wk.longs("ts");
        final RefWindow.Frame rf = RefWindow.Frame.parse(frame, window.contains("ORDER BY"));
        final boolean mirrorLast = partsRev != null && rf.kind == RefWindow.FrameKind.WHOLE && !rf.excludeCurrent;
        final StringBuilder header = new StringBuilder("id");
        final List<String[]> cols = new ArrayList<>();
        cols.add(wk.text("id"));
        for (String type : types) {
            calls.put("first_value(").put(type).put(')').put(over).put("f_").put(type).put(", last_value(").put(type).put(')').put(over).put("l_")
                    .put(type).put(", nth_value(").put(type).put(", 3)").put(over).put("n_").put(type).put(", first_value(").put(type)
                    .put(") IGNORE NULLS").put(over).put("fi_").put(type).put(", last_value(").put(type).put(") IGNORE NULLS").put(over)
                    .put("li_").put(type).put(", ");
            header.append("\tf_").append(type).append("\tl_").append(type).append("\tn_").append(type)
                    .append("\tfi_").append(type).append("\tli_").append(type);
            final String[] colT = wk.text(type);
            final boolean[] colNull = wk.nulls(type);
            final String nullVal = wkNullString(type);
            cols.add(RefWindow.firstValue(n, parts, rf, ts, false, colNull, colT, nullVal));
            cols.add(mirrorLast
                    ? RefWindow.firstValue(n, partsRev, rf, ts, false, colNull, colT, nullVal)
                    : RefWindow.lastValue(n, parts, rf, ts, false, colNull, colT, nullVal));
            cols.add(RefWindow.nthValue(n, parts, rf, ts, 3, false, colNull, colT, nullVal));
            cols.add(RefWindow.firstValue(n, parts, rf, ts, true, colNull, colT, nullVal));
            cols.add(mirrorLast
                    ? RefWindow.firstValue(n, partsRev, rf, ts, true, colNull, colT, nullVal)
                    : RefWindow.lastValue(n, parts, rf, ts, true, colNull, colT, nullVal));
        }
        calls.put("nth_value(d, 1)").put(over).put("n1, nth_value(v, 10_000)").put(over).put("nm");
        header.append("\tn1\tnm");
        cols.add(RefWindow.nthValue(n, parts, rf, ts, 1, false, wk.nulls("d"), wk.text("d"), "null"));
        cols.add(RefWindow.nthValue(n, parts, rf, ts, 10_000, false, wk.nulls("v"), wk.text("v"), "null"));
        assertBatchExact("SELECT id, " + calls + " FROM wk", buildTable(header.toString(), n, cols.toArray(new String[0][])));
    }

    private static String evalSubsampleClause(RefTable input, String method, boolean includeSym) {
        final int n = input.rowCount;
        final long[] ts = input.longs("ts");
        final double[] d = input.doubles("d");
        final int[][] partsAsc = RefWindow.partitionAndSort(n, null, (a, b) -> Long.compare(ts[a], ts[b]));
        final String[] flags = switch (method) {
            case "minmax(d, 10)" -> RefWindow.subsampleM4OrMinMax(n, partsAsc, ts, d, 10, false);
            case "minmax(d, 40)" -> RefWindow.subsampleM4OrMinMax(n, partsAsc, ts, d, 40, false);
            case "m4(d, 12)" -> RefWindow.subsampleM4OrMinMax(n, partsAsc, ts, d, 12, true);
            case "lttb(d, 10)" -> RefWindow.subsampleLttb(n, partsAsc, ts, d, 10, 0);
            case "lttb(d, 40)" -> RefWindow.subsampleLttb(n, partsAsc, ts, d, 40, 0);
            case "sdt(d, 0.5)" -> RefWindow.subsampleSdt(n, partsAsc, ts, d, 0.5, false);
            case "uniform(10)" -> RefWindow.subsampleUniform(n, partsAsc, 10);
            case "cadence(3)" -> RefWindow.subsampleCadence(n, partsAsc, 3, null);
            default -> throw new IllegalArgumentException(method);
        };
        final StringBuilder sb = new StringBuilder(includeSym ? "sym\tts\td\n" : "ts\td\n");
        final String[] symT = includeSym ? input.text("sym") : null;
        final String[] tsT = input.text("ts");
        final String[] dT = input.text("d");
        for (int r = 0; r < n; r++) {
            if ("true".equals(flags[r])) {
                if (includeSym) {
                    sb.append(symT[r]).append('\t');
                }
                sb.append(tsT[r]).append('\t').append(dT[r]).append('\n');
            }
        }
        return sb.toString();
    }
}
