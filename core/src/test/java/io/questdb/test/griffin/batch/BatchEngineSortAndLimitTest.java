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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.FullFwdPartitionFrameCursor;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.arr.NoopArrayWriteState;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cutlass.pgwire.PGOids;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchUnionAllSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.sort.BatchMerge;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.ToLongFunction;


public class BatchEngineSortAndLimitTest extends AbstractBatchEngineTest {
    @Test
    public void testBucketWorkersFullSortAndTopK() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 512);
        final TestWorkerPool pool = new TestWorkerPool("batch-sort", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final Thread owner = Thread.currentThread();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final String keys = "select x, case when x % 7 = 0 then null else x * 1597 % 89 end k, "
                    + "('a long shared sort prefix ' || (x % 17))::varchar v from long_sequence(32768) ";
            record BucketRow(long x, @Nullable Long k, String v, String line) {
            }
            final List<BucketRow> baseRows = new ArrayList<>(32_768);
            for (long x = 1; x <= 32_768; x++) {
                final Long k = (x % 7 == 0) ? null : ((x * 1_597L) % 89L);
                final String v = "a long shared sort prefix " + (x % 17);
                baseRows.add(new BucketRow(x, k, v, x + "\t" + (k == null ? "null" : k) + "\t" + v));
            }
            final Comparator<Long> longAsc = (a, b) -> {
                if (a == null || b == null) {
                    return a == b ? 0 : (a == null ? -1 : 1);
                }
                return Long.compare(a, b);
            };
            final String[] orders = {
                    // a LIMIT keeps more rows than the threshold, for the workers to order
                    "order by k",
                    "order by k desc, v limit 19, 5051",
                    "order by k, v desc limit -5051,-19"
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int o = 0; o < orders.length; o++) {
                    final String order = orders[o];
                    final List<BucketRow> sorted = new ArrayList<>(baseRows);
                    final List<BucketRow> sliced;
                    if (o == 0) {
                        sorted.sort(Comparator.comparing((BucketRow r) -> r.k, longAsc));
                        sliced = sorted;
                    } else if (o == 1) {
                        sorted.sort(Comparator.comparing((BucketRow r) -> r.k, longAsc.reversed())
                                .thenComparing(r -> r.v));
                        sliced = applyLimit(sorted, 19, 5_051, true);
                    } else {
                        sorted.sort(Comparator.comparing((BucketRow r) -> r.k, longAsc)
                                .thenComparing(Comparator.comparing((BucketRow r) -> r.v).reversed()));
                        sliced = applyLimit(sorted, -5_051, -19, true);
                    }
                    final StringBuilder expectedSb = new StringBuilder("x\tk\tv\n");
                    for (int i = 0, n = sliced.size(); i < n; i++) {
                        expectedSb.append(sliced.get(i).line).append('\n');
                    }
                    final String expected = expectedSb.toString();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(compiler, keys + order, context)) {
                        for (boolean cancel : new boolean[]{true, false}) {
                            final CountDownLatch worker = new CountDownLatch(1);
                            final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                                // the drivers read it before each step, a part of a round of the sort included
                                @Override
                                public int getState(long millis, long fd) {
                                    if (Thread.currentThread() != owner) {
                                        worker.countDown();
                                        if (cancel) {
                                            return STATE_CANCELLED;
                                        }
                                    } else {
                                        awaitWorker();
                                    }
                                    return super.getState(millis, fd);
                                }

                                @Override
                                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                                    if (Thread.currentThread() == owner) {
                                        awaitWorker();
                                    }
                                }

                                private void awaitWorker() {
                                    if (worker.getCount() > 0
                                            && pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches) {
                                        try {
                                            Assert.assertTrue("sort worker did not run", worker.await(10, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    }
                                }
                            });
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                                Assert.assertFalse("sort worker did not cancel the query", cancel);
                            } catch (CairoException e) {
                                Assert.assertTrue(cancel);
                                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                            } finally {
                                ((SqlExecutionContextImpl) context).with(previous);
                            }
                            Assert.assertEquals("sort worker did not visit the breaker", 0, worker.getCount());
                            Assert.assertNull(context.getMemoryTracker());
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDistinctMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> all = snap.allRowIndices();

            final List<SetRow> q1 = evalSetOp(snap.toSetRows(all, snap.col("a_symbol")), List.of(), "UNION");
            assertBatchUnordered("SELECT DISTINCT a_symbol FROM all_types", formatSetRows("a_symbol\n", q1));

            final List<Integer> boolRows = snap.filterIndices(r -> snap.boolAt("a_boolean", r));
            final List<SetRow> q2 = evalSetOp(snap.toSetRows(boolRows, snap.cols("a_int", "a_varchar")), List.of(), "UNION");
            assertBatchUnordered("SELECT DISTINCT a_int, a_varchar FROM all_types WHERE a_boolean", formatSetRows("a_int\ta_varchar\n", q2));

            final List<SetRow> q3 = evalSetOp(snap.toSetRows(all, snap.cols("a_symbol", "a_long256", "a_uuid")), List.of(), "UNION");
            assertBatchUnordered("SELECT DISTINCT a_symbol, a_long256, a_uuid FROM all_types", formatSetRows("a_symbol\ta_long256\ta_uuid\n", q3));

            final LinkedHashSet<Integer> modSet = new LinkedHashSet<>();
            final StringBuilder q4 = new StringBuilder("k\n");
            for (int r = 0; r < snap.rowCount; r++) {
                final Integer v = snap.intAt("a_int", r);
                final Integer m = v == null ? null : v % 10;
                if (modSet.add(m)) {
                    q4.append(m == null ? "null" : m).append('\n');
                }
            }
            assertBatchUnordered("SELECT DISTINCT a_int % 10 k FROM all_types", q4.toString());

            final Set<TupleKey> distinctVarchar = new HashSet<>();
            final Set<String> distinctSymbol = new HashSet<>();
            for (int r = 0; r < snap.rowCount; r++) {
                final byte[] vc = snap.utf8At("a_varchar", r);
                if (vc != null) {
                    distinctVarchar.add(TupleKey.of((Object) vc));
                }
                final String sym = snap.strAt("a_symbol", r);
                if (sym != null) {
                    distinctSymbol.add(sym);
                }
            }
            assertBatchUnordered(
                    "SELECT count(DISTINCT a_varchar) c, count(DISTINCT a_symbol) s FROM all_types",
                    "c\ts\n" + distinctVarchar.size() + "\t" + distinctSymbol.size() + "\n"
            );

            final Map<Boolean, Set<Long>> longsByBool = new LinkedHashMap<>();
            final Map<Boolean, LinkedHashSet<String>> symsByBool = new LinkedHashMap<>();
            for (int r = 0; r < snap.rowCount; r++) {
                final boolean b = snap.boolAt("a_boolean", r);
                final Set<Long> ls = longsByBool.computeIfAbsent(b, ignored -> new HashSet<>());
                final LinkedHashSet<String> ss = symsByBool.computeIfAbsent(b, ignored -> new LinkedHashSet<>());
                final Long lv = snap.longAt("a_long", r);
                if (lv != null) {
                    ls.add(lv);
                }
                final String sv = snap.strAt("a_symbol", r);
                if (sv != null) {
                    ss.add(sv);
                }
            }
            final StringBuilder q6 = new StringBuilder("a_boolean\tc\ts\n");
            for (Boolean b : longsByBool.keySet()) {
                final LinkedHashSet<String> ss = symsByBool.get(b);
                q6.append(b).append('\t').append(longsByBool.get(b).size()).append('\t')
                        .append(String.join(",", ss)).append('\n');
            }
            assertBatchUnordered(
                    "SELECT a_boolean, count(DISTINCT a_long) c, string_agg(DISTINCT a_symbol, ',') s FROM all_types",
                    q6.toString()
            );
        });
    }

    @Test
    public void testDistinctPerTimestampKeepsOneTimestampsTuples() throws Exception {
        assertMemoryLeak(() -> {
            // every tuple differs, which a set of every tuple seen holds at once
            execute("CREATE TABLE tab AS (SELECT (x * 1_000_000L)::TIMESTAMP ts, x v FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE one AS (SELECT 0::TIMESTAMP ts, x v FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final StringSink expected = new StringSink();
            expected.put("ts\tv\tm\n");
            for (long x = 1; x <= 100_000; x++) {
                MicrosTimestampDriver.INSTANCE.append(expected, x * 1_000_000L);
                expected.put('\t').put(x).put("\t100000\n");
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select("SELECT DISTINCT ts, v, max(v) OVER () m FROM tab");
                    RecordCursorFactory oneTimestamp = select("SELECT DISTINCT ts, v, max(v) OVER () m FROM one")
            ) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
                assertFactory(expected, factory);
                assertFactoryFails(oneTimestamp, "query memory limit exceeded");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExceptAndIntersectMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE l AS (
                        SELECT (x % 7)::int k, rnd_symbol('a', 'b', 'c', NULL) s, CASE WHEN x % 5 = 0 THEN NULL ELSE 'v' || (x % 4) END v,
                        (x % 3)::long g, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE r AS (
                        SELECT (x % 4)::int k, rnd_symbol('b', 'c', 'd', NULL) s, CASE WHEN x % 3 = 0 THEN NULL ELSE 'v' || (x % 6) END v,
                        (x % 2)::long g, timestamp_sequence('2024-01-01', 1_200_000_000) ts
                        FROM long_sequence(150)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE e (k INT, s SYMBOL, v VARCHAR, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableSnapshot lSnap = TableSnapshot.read(engine, sqlExecutionContext, "l");
            final TableSnapshot rSnap = TableSnapshot.read(engine, sqlExecutionContext, "r");
            final TableSnapshot eSnap = TableSnapshot.read(engine, sqlExecutionContext, "e");
            final List<Integer> lAll = lSnap.allRowIndices();
            final List<Integer> rAll = rSnap.allRowIndices();
            final List<Integer> eAll = eSnap.allRowIndices();
            final List<Integer> rGt1 = rSnap.filterIndices(row -> {
                final Integer k = rSnap.intAt("k", row);
                return k != null && k > 1;
            });
            for (String operation : new String[]{"EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"}) {
                final boolean ordered = operation.endsWith("ALL");
                for (String columns : new String[]{"k", "k, s", "s, v", "v, k, g"}) {
                    final String[] colNames = columns.split(", ");
                    final int[] lCols = lSnap.cols(colNames);
                    final int[] rCols = rSnap.cols(colNames);
                    final int[] eCols = eSnap.cols(colNames);
                    final String header = lSnap.header(lCols);
                    final List<SetRow> lRows = lSnap.toSetRows(lAll, lCols);
                    final List<SetRow> rRows = rSnap.toSetRows(rAll, rCols);
                    final List<SetRow> eRows = eSnap.toSetRows(eAll, eCols);
                    final List<SetRow> lOne = lRows.subList(0, 1);
                    final Object[][] pairs = {
                            {"SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM r", evalSetOp(lRows, rRows, operation)},
                            {"SELECT " + columns + " FROM r " + operation + " SELECT " + columns + " FROM l", evalSetOp(rRows, lRows, operation)},
                            {"SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM l", evalSetOp(lRows, lRows, operation)},
                            {"SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM e", evalSetOp(lRows, eRows, operation)},
                            {"SELECT " + columns + " FROM e " + operation + " SELECT " + columns + " FROM l", evalSetOp(eRows, lRows, operation)},
                            {"(SELECT " + columns + " FROM l LIMIT 1) " + operation + " SELECT " + columns + " FROM r", evalSetOp(lOne, rRows, operation)}
                    };
                    for (Object[] p : pairs) {
                        @SuppressWarnings("unchecked") final String expected = formatSetRows(header, (List<SetRow>) p[1]);
                        if (ordered) {
                            assertBatch((String) p[0], expected, null);
                        } else {
                            assertBatchUnordered((String) p[0], expected);
                        }
                    }
                }
                final List<SetRow> lKts = lSnap.toSetRows(lAll, lSnap.cols("k", "ts"));
                final List<SetRow> rKts = rSnap.toSetRows(rAll, rSnap.cols("k", "ts"));
                assertBatch("SELECT k, ts FROM l " + operation + " SELECT k, ts FROM r",
                        formatSetRows("k\tts\n", evalSetOp(lKts, rKts, operation)), "ts");

                final List<SetRow> lTss = lSnap.toSetRows(lAll, lSnap.cols("ts", "s"));
                final List<SetRow> rTss = rSnap.toSetRows(rGt1, rSnap.cols("ts", "s"));
                assertBatch("SELECT ts, s FROM l " + operation + " SELECT ts, s FROM r WHERE k > 1",
                        formatSetRows("ts\ts\n", evalSetOp(lTss, rTss, operation)), "ts");

                final List<SetRow> lKLongTs = new ArrayList<>(lSnap.rowCount);
                for (int i = 0; i < lSnap.rowCount; i++) {
                    final Integer k = lSnap.intAt("k", i);
                    final Long kl = k == null ? null : k.longValue();
                    final Long ts = lSnap.longAt("ts", i);
                    lKLongTs.add(new SetRow(TupleKey.of(kl, ts), lSnap.cell("k", i) + "\t" + lSnap.cell("ts", i)));
                }
                final List<SetRow> rGTs = rSnap.toSetRows(rAll, rSnap.cols("g", "ts"));
                final String kTsExpected = formatSetRows("k\tts\n", evalSetOp(lKLongTs, rGTs, operation));
                if (ordered) {
                    assertBatch("SELECT k, ts FROM l " + operation + " SELECT g, ts FROM r", kTsExpected, null);
                } else {
                    assertBatchUnordered("SELECT k, ts FROM l " + operation + " SELECT g, ts FROM r", kTsExpected);
                }

                final List<SetRow> lSVarchar = new ArrayList<>(lSnap.rowCount);
                for (int i = 0; i < lSnap.rowCount; i++) {
                    lSVarchar.add(castSetValue(lSnap.raw("s", i), lSnap.cell("s", i), ColumnType.SYMBOL, ColumnType.VARCHAR));
                }
                final List<SetRow> rVVarchar = rSnap.toSetRows(rAll, rSnap.col("v"));
                final String sVsVExpected = formatSetRows("s\n", evalSetOp(lSVarchar, rVVarchar, operation));
                if (ordered) {
                    assertBatch("SELECT s FROM l " + operation + " SELECT v FROM r", sVsVExpected, null);
                } else {
                    assertBatchUnordered("SELECT s FROM l " + operation + " SELECT v FROM r", sVsVExpected);
                }

                final List<SetRow> lVVarchar = lSnap.toSetRows(lAll, lSnap.col("v"));
                final List<SetRow> rSVarchar = new ArrayList<>(rSnap.rowCount);
                for (int i = 0; i < rSnap.rowCount; i++) {
                    rSVarchar.add(castSetValue(rSnap.raw("s", i), rSnap.cell("s", i), ColumnType.SYMBOL, ColumnType.VARCHAR));
                }
                final String vVsSExpected = formatSetRows("v\n", evalSetOp(lVVarchar, rSVarchar, operation));
                if (ordered) {
                    assertBatch("SELECT v FROM l " + operation + " SELECT s FROM r", vVsSExpected, null);
                } else {
                    assertBatchUnordered("SELECT v FROM l " + operation + " SELECT s FROM r", vVsSExpected);
                }

                final List<SetRow> lSStr = lSnap.toSetRows(lAll, lSnap.col("s"));
                final List<SetRow> rSStr = rSnap.toSetRows(rAll, rSnap.col("s"));
                final String sVsStrExpected = formatSetRows("s\n", evalSetOp(lSStr, rSStr, operation));
                if (ordered) {
                    assertBatch("SELECT s FROM l " + operation + " SELECT s::string FROM r", sVsStrExpected, null);
                } else {
                    assertBatchUnordered("SELECT s FROM l " + operation + " SELECT s::string FROM r", sVsStrExpected);
                }
            }
        });
    }

    @Test
    public void testLimitBatchAndFrameBoundariesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final long baseTs = parseTs("2024-01-01");
            final List<String> allLines = new ArrayList<>(10_000);
            final List<String> evenLines = new ArrayList<>(5_000);
            for (int x = 1; x <= 10_000; x++) {
                final String line = x + "\t" + formatTs(baseTs + (x - 1L) * 30_000_000L);
                allLines.add(line);
                if (x % 2 == 0) {
                    evenLines.add(line);
                }
            }
            final String[] limits = {
                    "2_047", "2_048", "2_049", "4_096", "4_097", "-2_047", "-2_048", "-2_049", "-4_096", "-4_097",
                    "2_047, 2_049", "2_048, 4_097", "-4_097, -2_047", "-6_000, -2_048", "2_048, -2_048", "0, -2_049",
                    "4_097, -4_097", "1, -1", "-9_999, -1"
            };
            final String[] queries = {
                    "SELECT a, ts FROM t",
                    "SELECT a, ts FROM t WHERE a > 0",
                    "SELECT a, ts FROM t WHERE a % 2 = 0"
            };
            final List<List<String>> sources = List.of(allLines, allLines, evenLines);
            for (int q = 0; q < queries.length; q++) {
                for (String limit : limits) {
                    final String expected = formatLines("a\tts\n", applyLimitSql(sources.get(q), limit));
                    assertBatch(queries[q] + " LIMIT " + limit, expected, "ts");
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (int q = 0; q < queries.length; q++) {
                    for (String limit : limits) {
                        final String expected = formatLines("a\tts\n", applyLimitSql(sources.get(q), limit));
                        assertBatch(queries[q] + " LIMIT " + limit, expected, "ts");
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLimitBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final long baseTs = parseTs("2024-01-01");
            final List<String> allLines = new ArrayList<>(100);
            final List<String> filteredLines = new ArrayList<>(67);
            for (int x = 1; x <= 100; x++) {
                final String line = x + "\t" + formatTs(baseTs + (x - 1L) * 3_600_000_000L);
                allLines.add(line);
                if (x % 3 != 0) {
                    filteredLines.add(line);
                }
            }
            final long max = Long.MAX_VALUE;
            final long min = Long.MIN_VALUE + 1;
            final long nul = Numbers.LONG_NULL;
            final long[][] values = {
                    {nul}, {0}, {1}, {5}, {99}, {100}, {101}, {max}, {-1}, {-5}, {-99}, {-100}, {-101}, {min}, {3_000_000_000L}
            };
            final long[][] pairs = {
                    {nul, nul}, {nul, 5}, {nul, -5}, {nul, 0}, {5, nul}, {-5, nul}, {0, nul}, {0, 0}, {5, 5}, {-5, -5},
                    {2, 5}, {5, 2}, {-2, -5}, {-5, -2}, {5, -2}, {0, -2}, {-2, 0}, {2, 0}, {0, 2}, {99, 101}, {101, 200},
                    {-200, -101}, {-101, -99}, {max, max - 1}, {max - 1, max}, {min, -1}, {-1, min}, {min, 0}, {0, min},
                    {max, -1}, {3, min}, {2_147_483_648L, 2_147_483_650L}, {98, -1}, {0, -100}, {0, -101}
            };
            final String[] queries = {"SELECT a, ts FROM t", "SELECT a, ts FROM t WHERE a % 3 <> 0"};
            final List<List<String>> sources = List.of(allLines, filteredLines);
            for (int q = 0; q < queries.length; q++) {
                final List<String> rows = sources.get(q);
                assertBatchBindings(queries[q] + " LIMIT $1", values,
                        b -> formatLines("a\tts\n", applyLimit(rows, b[0], 0, false)), true);
                assertBatchBindings(queries[q] + " LIMIT $1, $2", pairs,
                        b -> formatLines("a\tts\n", applyLimit(rows, b[0], b[1], true)), true);
            }
            final String sql = "SELECT a, ts FROM t WHERE a % 3 <> 0 LIMIT $1, $2";
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                bindVariableService.setLong(0, -5);
                bindVariableService.setLong(1, 2);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the bounds to be rejected");
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("$1"), e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "LIMIT <negative>, <positive> is not allowed");
                }
                bindVariableService.setLong(0, -2);
                bindVariableService.setLong(1, 0);
                assertFactory("a\tts\n98\t2024-01-05T01:00:00.000000Z\n100\t2024-01-05T03:00:00.000000Z\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final List<String> notDiv3 = new ArrayList<>(6_667);
            for (int a = 1; a <= 10_000; a++) {
                if (a % 3 != 0) {
                    notDiv3.add(Integer.toString(a));
                }
            }
            final String expected = formatLines("a\n", applyLimit(notDiv3, -5_000, 0, false));
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory tail = select("SELECT a FROM t WHERE a % 3 <> 0 LIMIT -5_000");
                    RecordCursorFactory skip = select("SELECT a FROM t LIMIT -3")
            ) {
                try (RecordCursor cursor = tail.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while keeping the tail");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                try (RecordCursor cursor = skip.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    cursor.toTop();
                    cursor.hasNext();
                    Assert.fail("expected cancellation after rewinding");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                assertFactory(expected, tail);
                assertFactory("a\n9998\n9999\n10000\n", skip);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testLimitEmptyAndSingleRowTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (a INT)");
            for (String query : new String[]{"SELECT a FROM t", "SELECT a FROM t WHERE a > 0", "SELECT a FROM u", "SELECT a FROM u WHERE a > 0"}) {
                for (String limit : new String[]{"3", "-3", "0", "2, 5", "-5, -2", "5, -2", "-5, 0", "0, -1"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n", null);
                }
            }
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 7)");
            execute("INSERT INTO u VALUES (7)");
            for (String query : new String[]{"SELECT a FROM t", "SELECT a FROM t WHERE a > 0", "SELECT a FROM u", "SELECT a FROM u WHERE a > 0"}) {
                for (String limit : new String[]{"1", "-1", "5", "-5", "0, 1", "-1, 0", "-5, 0", "0, 5"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n7\n", null);
                }
                for (String limit : new String[]{"0", "1, 2", "-1, -1", "-5, -1", "0, -1", "1, -1"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n", null);
                }
            }
        });
    }

    @Test
    public void testLimitEmptyRangeOverBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x l, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final List<String> lDesc = new ArrayList<>(10);
            final List<String> lTsDesc = new ArrayList<>(10);
            for (long x = 10; x >= 1; x--) {
                lDesc.add(Long.toString(x));
                lTsDesc.add(x + "\t" + formatTs((x - 1) * 1_000_000L));
            }
            for (String limit : new String[]{"0", "8, 8", "-8, -8", "11, 12", "-11, -15", "5, 8", "-8, -5"}) {
                assertBatch("SELECT l FROM tab ORDER BY ts DESC LIMIT " + limit,
                        formatLines("l\n", applyLimitSql(lDesc, limit)), null);
                assertBatch("SELECT l, ts FROM tab ORDER BY ts DESC LIMIT " + limit,
                        formatLines("l\tts\n", applyLimitSql(lTsDesc, limit)), "ts", true);
            }
        });
    }

    @Test
    public void testLimitFailsOnlyWhereSerialExecutionFails() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory head = select("SELECT a FROM t WHERE test_fault() LIMIT 3");
                    RecordCursorFactory empty = select("SELECT a FROM t WHERE test_fault() LIMIT 2, 2");
                    RecordCursorFactory tail = select("SELECT a FROM t WHERE test_fault() LIMIT -2")
            ) {
                TestFaultFunctionFactory.armToFailAfter(BATCH_ROW_COUNT);
                assertFactory("a\n1\n2\n3\n", head);
                TestFaultFunctionFactory.armToFailAfter(0);
                assertFactory("a\n", empty);
                Assert.assertEquals(0, TestFaultFunctionFactory.faultsTriggered());
                TestFaultFunctionFactory.disarm();
                TestFaultFunctionFactory.armToFailAfter(2);
                assertFactoryFails(head, "test_fault: injected failure");
                TestFaultFunctionFactory.armToFailAfter(9_999);
                assertFactoryFails(tail, "test_fault: injected failure");
                Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                assertFactory("a\n1\n2\n3\n", head);
                assertFactory("a\n9999\n10000\n", tail);
            } finally {
                TestFaultFunctionFactory.disarm();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitFormsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, x % 5 = 0 b, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tops AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE tops ADD COLUMN v VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN d DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN arr DOUBLE[]");
            execute("INSERT INTO tops SELECT (60 + x)::int, timestamp_sequence('2024-01-03T12', 3_600_000_000), 'v' || x, x / 2.0, ARRAY[x::double] FROM long_sequence(60)");
            final TableSnapshot tSnap = TableSnapshot.read(engine, sqlExecutionContext, "t");
            final TableSnapshot topsSnap = TableSnapshot.read(engine, sqlExecutionContext, "tops");
            final int[] tAllCols = tSnap.allCols();
            final int[] topsAllCols = topsSnap.allCols();

            final List<String> q0 = new ArrayList<>(tSnap.rowCount);
            final List<String> q1 = new ArrayList<>(tSnap.rowCount);
            final List<String> q2 = new ArrayList<>();
            final List<String> q3All = new ArrayList<>(tSnap.rowCount);
            final List<String> q4Base = new ArrayList<>();
            final List<String> q5 = new ArrayList<>();
            for (int r = 0; r < tSnap.rowCount; r++) {
                final int a = tSnap.intAt("a", r);
                final boolean b = tSnap.boolAt("b", r);
                final String ts = tSnap.cell("ts", r);
                q0.add(tSnap.rowLine(r, tAllCols));
                q1.add((a * 2) + "\t" + ts);
                q3All.add(a + "\t" + ts);
                if (a % 7 != 3) {
                    q2.add(a + "\t" + ts);
                    q4Base.add(a + "\t" + b + "\t" + ts);
                }
                if (a > 10) {
                    q5.add((a + 1) + "\t" + ts);
                }
            }
            final List<String> q3 = applyLimit(q3All, 2, -2, true);
            final List<String> q4 = new ArrayList<>();
            for (String line : applyLimit(q4Base, -600, 0, false)) {
                if (line.contains("\ttrue\t")) {
                    q4.add(line);
                }
            }
            final List<String> q6 = new ArrayList<>(topsSnap.rowCount);
            final List<String> q7 = new ArrayList<>(topsSnap.rowCount / 2);
            for (int r = 0; r < topsSnap.rowCount; r++) {
                final String line = topsSnap.rowLine(r, topsAllCols);
                q6.add(line);
                if (topsSnap.intAt("a", r) % 2 == 0) {
                    q7.add(line);
                }
            }
            final String[] limits = {
                    "0", "1", "5", "999", "1_000", "1_001", "3_000_000_000", "-1", "-5", "-999", "-1_000", "-1_001",
                    "-3_000_000_000", "9_223_372_036_854_775_807", "-9_223_372_036_854_775_807", "2, 5", "5, 2", "0, 5",
                    "5, 0", "5, 5", "0, 0", ",5", "5,", "-5, -2", "-2, -5", "-5, 0", "0, -5", "-5, -5", "5, -2", "2, -5",
                    "998, -1", "999, -1", "1_000, -1", "0, -1_000", "0, -1_001", "3, -3_000_000_000", "-1_001, -2",
                    "-3_000_000_000, -2", "-2, -3_000_000_000", "2_147_483_648, 2_147_483_650",
                    "-2_147_483_650, -2_147_483_648", "NULL::long", "-(2 * 3)", "1 + 2, 10 - 1"
            };
            final String[] queries = {
                    "SELECT * FROM t",
                    "SELECT a * 2 AS c, ts FROM t",
                    "SELECT a, ts FROM t WHERE a % 7 <> 3",
                    "SELECT * FROM (SELECT a, ts FROM t LIMIT 2, -2)",
                    "SELECT * FROM (SELECT a, b, ts FROM t WHERE a % 7 <> 3 LIMIT -600) WHERE b",
                    "WITH c AS (SELECT a + 1 AS c, ts FROM t WHERE a > 10) SELECT * FROM c",
                    "SELECT * FROM tops",
                    "SELECT * FROM tops WHERE a % 2 = 0"
            };
            final String[] headers = {
                    "a\tb\tts\n", "c\tts\n", "a\tts\n", "a\tts\n", "a\tb\tts\n", "c\tts\n",
                    "a\tts\tv\td\tarr\n", "a\tts\tv\td\tarr\n"
            };
            final List<List<String>> sources = List.of(q0, q1, q2, q3, q4, q5, q6, q7);
            for (int q = 0; q < queries.length; q++) {
                for (String limit : limits) {
                    final String expected = formatLines(headers[q], applyLimitSql(sources.get(q), limit));
                    assertBatch(queries[q] + " LIMIT " + limit, expected, "ts");
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT a FROM t LIMIT -5, 2", 22, "LIMIT <negative>, <positive> is not allowed");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitFreesItsFunctions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String three = "alloc_ts('1970-01-01T00:00:00.000003Z'::timestamp)::long";
            assertBatch("SELECT a FROM t LIMIT -" + three, "a\n98\n99\n100\n", null);
            assertBatch("SELECT a FROM t WHERE a > 1 LIMIT 1, " + three, "a\n3\n4\n", null);
            assertBatch("SELECT a, row_number() OVER () rn FROM (SELECT a FROM t LIMIT -" + three + ")", "a\trn\n98\t1\n99\t2\n100\t3\n", null);
            assertBatch("SELECT DISTINCT a, count() n FROM (SELECT a, ts FROM t LIMIT " + three + ") ORDER BY a", "a\tn\n1\t1\n2\t1\n3\t1\n", null);
            assertBatch(
                    "SELECT * FROM (SELECT a, ts FROM t LIMIT " + three + ") LATEST ON ts PARTITION BY a",
                    """
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T02:00:00.000000Z
                            """,
                    null
            );
        });
    }

    @Test
    public void testLimitIntervalScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final long baseTs = parseTs("2024-01-01");
            final long day2Start = parseTs("2024-01-02");
            final long day2Hour3 = parseTs("2024-01-02T03");
            final long day3Start = parseTs("2024-01-03");
            final List<String> q0 = new ArrayList<>();
            final List<String> q1 = new ArrayList<>();
            for (int x = 1; x <= 10_000; x++) {
                final long ts = baseTs + (x - 1L) * 30_000_000L;
                final String line = x + "\t" + formatTs(ts);
                if (ts > day2Hour3) {
                    q0.add(line);
                }
                if (ts >= day2Start && ts < day3Start && x % 2 == 0) {
                    q1.add(line);
                }
            }
            final String[] queries = {
                    "SELECT a, ts FROM t WHERE ts > '2024-01-02T03'",
                    "SELECT a, ts FROM t WHERE ts IN '2024-01-02' AND a % 2 = 0",
                    "SELECT a, ts FROM t WHERE ts IN '2025'"
            };
            final List<List<String>> sources = List.of(q0, q1, List.of());
            for (int q = 0; q < queries.length; q++) {
                for (String limit : new String[]{"0", "5", "100, 200", "-5", "-3_000", "2, -2", "-100, -50", "0, -5"}) {
                    final String expected = formatLines("a\tts\n", applyLimitSql(sources.get(q), limit));
                    assertBatch(queries[q] + " LIMIT " + limit, expected, "ts");
                }
            }
        });
    }

    @Test
    public void testLimitOverBackwardScanSkipsPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // ten partitions of ten rows, which a backward scan reads from partition 9
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 360_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY HOUR");
            final long baseTs = parseTs("2024-01-01");
            final List<String> allDesc = new ArrayList<>(100);
            final List<String> aDesc = new ArrayList<>(100);
            for (int x = 100; x >= 1; x--) {
                aDesc.add(Integer.toString(x));
                allDesc.add(x + "\t" + formatTs(baseTs + (x - 1L) * 360_000_000L));
            }
            final String[][] cases = {
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 20, 30", "[7]", formatLines("a\tts\n", applyLimit(allDesc, 20, 30, true))},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 25, 35", "[7,6]", formatLines("a\tts\n", applyLimit(allDesc, 25, 35, true))},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT -10", "[0]", formatLines("a\tts\n", applyLimit(allDesc, -10, 0, false))},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT -15, -5", "[1,0]", formatLines("a\tts\n", applyLimit(allDesc, -15, -5, true))},
                    {"SELECT a FROM t ORDER BY ts DESC LIMIT 95, 200", "[0]", formatLines("a\n", applyLimit(aDesc, 95, 200, true))},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 8, 8", "[]", "a\tts\n"}
            };
            final IntList opened = new IntList();
            // explicit reads open the column files of the partitions they read, and no partition of the reader
            final IntList read = new IntList();
            ff = partitionReads("/t~", "/2024-01-01T", 0, read);
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    // a Parquet frame is one row group, which the skip lands inside
                    execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T09'");
                    assertParquetPartitions("t", 9);
                }
                for (String[] c : cases) {
                    engine.releaseAllReaders();
                    opened.clear();
                    read.clear();
                    engine.setReaderListener((tableToken, partitionIndex) -> opened.add(partitionIndex));
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(c[0])) {
                        count(factory, sqlExecutionContext);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                        engine.setReaderListener(null);
                    }
                    Assert.assertEquals(c[0], c[1], (isExplicitRead() ? read : opened).toString());
                    final boolean hasTs = c[0].startsWith("SELECT *");
                    assertBatch(c[0], c[2], hasTs ? "ts" : null, hasTs);
                }
            }
        });
    }

    @Test
    public void testLimitParquetPartitionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final int[] allCols = snap.allCols();
            final List<Integer> all = snap.allRowIndices();
            final List<Integer> filtered = snap.filterIndices(r -> {
                final Integer v = snap.intAt("a_int", r);
                return v != null && v > -500;
            });
            final String[][] queries = {
                    {"SELECT * FROM all_types LIMIT 150, 160", snap.formatRows(applyLimit(all, 150, 160, true), allCols)},
                    {"SELECT * FROM all_types LIMIT 1_000, 1_005", snap.formatRows(applyLimit(all, 1_000, 1_005, true), allCols)},
                    {"SELECT * FROM all_types LIMIT -3", snap.formatRows(applyLimit(all, -3, 0, false), allCols)},
                    {"SELECT * FROM all_types LIMIT -1_500, -1_490", snap.formatRows(applyLimit(all, -1_500, -1_490, true), allCols)},
                    {"SELECT * FROM all_types WHERE a_int > -500 LIMIT -3_000", snap.formatRows(applyLimit(filtered, -3_000, 0, false), allCols)},
                    {"SELECT * FROM all_types WHERE a_int > -500 LIMIT 100, -2_100", snap.formatRows(applyLimit(filtered, 100, -2_100, true), allCols)},
                    {"SELECT * FROM all_types WHERE a_int > -500 LIMIT -2_500, -100", snap.formatRows(applyLimit(filtered, -2_500, -100, true), allCols)},
                    {"SELECT * FROM all_types WHERE a_int > -500 LIMIT 1_000, 1_010", snap.formatRows(applyLimit(filtered, 1_000, 1_010, true), allCols)}
            };
            for (String[] query : queries) {
                assertBatch(query[0], query[1], "ts");
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T09'");
            assertParquetPartitions("all_types", 9);
            for (String[] query : queries) {
                assertBatch(query[0], query[1], "ts");
            }
        });
    }

    @Test
    public void testLimitPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a FROM t WHERE a > 0 LIMIT 3", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Limit        |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - limit: 3
                      1 - filter: a > 0
                    """);
            bindVariableService.clear();
            assertExplain("SELECT * FROM (SELECT a + 1 AS b, ts FROM t LIMIT -5, $1) LIMIT 2", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Limit            |       |       1 |
                    |  1 | └─Limit          |       |       1 |
                    |  2 |   └─Projection   |       |       1 |
                    |  3 |     └─Table Scan | t     |       1 |
                    -------------------------------------------
                    
                      0 - limit: 2
                      1 - limit: -5, $1
                      2 - columns: [a + 1 AS b, ts]
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testLimitReadsOnlyTheRowsItNeeds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            bindVariableService.clear();
            bindVariableService.setLong(0, Numbers.LONG_NULL);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 5", "a\n1\n2\n3\n4\n5\n", 5);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT -3", "c\ta\ntrue\t9998\ntrue\t9999\ntrue\t10000\n", 3);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT 9_000, 9_002", "c\ta\ntrue\t9001\ntrue\t9002\n", 2);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t WHERE ts > '2024-01-02' LIMIT -2", "c\ta\ntrue\t9999\ntrue\t10000\n", 2);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT 20_000, 20_005", "c\ta\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 0", "a\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 7, 7", "a\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 5, $1", "a\n", 0);
            assertRowsEvaluated("SELECT * FROM (SELECT a FROM t WHERE test_latched_counter() LIMIT 5, -5) LIMIT 0", "a\n", 0);
        });
    }

    @Test
    public void testLimitServesInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("INSERT INTO u SELECT a, ts FROM t WHERE a % 2 = 0 LIMIT -3");
                execute("CREATE TABLE w AS (SELECT a, ts FROM t LIMIT 2, 4) TIMESTAMP(ts) PARTITION BY DAY");
                assertQuery("SELECT * FROM u UNION ALL SELECT * FROM w")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a\tts
                                6\t2024-01-01T05:00:00.000000Z
                                8\t2024-01-01T07:00:00.000000Z
                                10\t2024-01-01T09:00:00.000000Z
                                3\t2024-01-01T02:00:00.000000Z
                                4\t2024-01-01T03:00:00.000000Z
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitZeroReadsNoInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp (k INT, g INT)");
            execute("INSERT INTO lp VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE lb (k INT, w INT)");
            execute("INSERT INTO lb VALUES (1, 10), (2, 20)");
            // every row fails these conditions, so the query fails wherever its input runs
            final String lpPoison = "(g * 100_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            final String lbPoison = "(lb.w * 100_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            assertBatch("SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT 0", "k\n", null);
            assertBatch("SELECT count() c FROM (SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT 0)", "c\n0\n", null);
            assertBatch("SELECT lp.g, count() c, sum(lb.w) w FROM lp LEFT JOIN lb ON lp.k = lb.k AND " + lbPoison + " GROUP BY lp.g LIMIT 0", "g\tc\tw\n", null);
            assertBatch("SELECT lp.k, l.w FROM lp JOIN (SELECT k, w FROM lb WHERE " + lbPoison + " ORDER BY w LIMIT 0) l ON lp.k = l.k", "k\tw\n", null);
            assertBatch("SELECT lp.k, l.w FROM (SELECT k, w FROM lb WHERE " + lbPoison + " ORDER BY w LIMIT 0) l JOIN lp ON lp.k = l.k", "k\tw\n", null);

            assertRowsEvaluated("SELECT k FROM lp WHERE test_latched_counter() ORDER BY k LIMIT 0", "k\n", 0);
            assertRowsEvaluated("SELECT k FROM lp WHERE test_latched_counter() ORDER BY k LIMIT -2, -2", "k\n", 0);
            assertRowsEvaluated("SELECT g, count() c FROM lp WHERE test_latched_counter() GROUP BY g LIMIT 0", "g\tc\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k LIMIT 0", "k\tw\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k ORDER BY lb.w LIMIT 0", "k\tw\n", 0);

            // a LIMIT bound to zero reads nothing, bound to a row it reads the input and fails
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory sorted = select("SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT $1");
                    RecordCursorFactory joined = select("SELECT lp.g, count() c, sum(lb.w) w FROM lp LEFT JOIN lb ON lp.k = lb.k AND " + lbPoison + " GROUP BY lp.g LIMIT $1")
            ) {
                for (int i = 0; i < 2; i++) {
                    bindVariableService.setLong(0, 0);
                    assertFactory("k\n", sorted);
                    assertFactory("g\tc\tw\n", joined);
                    bindVariableService.setLong(0, 1);
                    TestUtils.assertContains(assertCastFails(sorted, sqlExecutionContext), "inconvertible value: 100000 [INT -> DECIMAL(4,0)]");
                    TestUtils.assertContains(assertCastFails(joined, sqlExecutionContext), "inconvertible value: 1000000 [INT -> DECIMAL(4,0)]");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitsOverParquetAndCompositePartitionsMatchLegacy() throws Exception {
        // the query fuzzer's shapes: a LIMIT that ends in a parquet day stops the gather while a driver may still be
        // finishing the morsel of the last batch, whose rows the outer LIMIT, a DISTINCT and calculateSize() read
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, k INT, c4 LONG, c5 DOUBLE, c8 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // 48 rows a day over 2024-01-01 to 2024-01-04; c8 is NULL on the second day
            execute("""
                    INSERT INTO t SELECT 's' || (x % 6), (x % 16)::INT, x * 7, CASE WHEN x % 5 = 0 THEN NULL ELSE x / 4.0 END,
                        CASE WHEN x BETWEEN 49 AND 96 OR x % 16 = 0 THEN NULL ELSE (x * 60_000_000L)::TIMESTAMP END,
                        timestamp_sequence('2024-01-01', 1_800_000_000L)
                    FROM long_sequence(150)""");
            drainWalQueue();
            // three rows between the rows of the second day leave it a composite partition
            execute("""
                    INSERT INTO t SELECT 'b' || x, x::INT, -x, x / 2.0, NULL, timestamp_sequence('2024-01-02T00:15', 1_800_000_000L)
                    FROM long_sequence(3)""");
            drainWalQueue();
            final TableSnapshot tSnap = TableSnapshot.read(engine, sqlExecutionContext, "t");
            final int[] tAllCols = tSnap.allCols();
            final List<Integer> c5NotNull = tSnap.filterIndices(r -> tSnap.raw("c5", r) != null);
            final String expectedQ1 = tSnap.formatRows(applyLimit(applyLimit(c5NotNull, 96, 0, false), 27, 0, false), tAllCols);
            final List<Integer> c8NotNull = applyLimit(tSnap.filterIndices(r -> tSnap.raw("c8", r) != null), 51, 0, false);
            final LinkedHashSet<Long> distinctC4 = new LinkedHashSet<>();
            final StringBuilder q2Sb = new StringBuilder("cast\tc4\n");
            for (int i = 0, n = c8NotNull.size(); i < n; i++) {
                final Long c4 = tSnap.longAt("c4", c8NotNull.get(i));
                if (distinctC4.add(c4)) {
                    q2Sb.append("2024-01-01T00:00:00.000000Z\t").append(c4).append('\n');
                }
            }
            final String expectedQ2 = q2Sb.toString();
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
            drainWalQueue();
            assertQuery("SELECT name, isParquet, deadRows > 0 composite FROM table_partitions('t')")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tisParquet\tcomposite
                            2024-01-01\ttrue\tfalse
                            2024-01-02\tfalse\ttrue
                            2024-01-03\ttrue\tfalse
                            2024-01-04\tfalse\tfalse
                            """);
            final TestWorkerPool pool = new TestWorkerPool("limit-shapes", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                assertBatchExecutions(compiler, context, "SELECT t0.* FROM (SELECT * FROM t WHERE c5 IS NOT NULL LIMIT 96) t0 LIMIT 27", expectedQ1, true, 100);
                assertBatchExecutions(compiler, context, """
                        WITH cte0 AS (SELECT * FROM t WHERE c8 IS NOT NULL LIMIT 51)
                        SELECT DISTINCT '2024-01-01T00:00:00.000000Z'::TIMESTAMP, c4 FROM cte0""", expectedQ2, false, 100);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testLocatorRetentionCompactsSparseStorage() throws Exception {
        assertMemoryLeak(() -> {
            // one row of each batch of the scan passes the filter, with a payload the drivers compute into a buffer
            // sized for a whole batch, as the sort key is a value of the same projection: holding every such buffer
            // takes about fifty times what the rows hold; a buffer takes what its rows hold, so the sort keeps it
            execute("CREATE TABLE t AS (SELECT x id FROM long_sequence(4_000_000))");
            final String sql = "SELECT -id k, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t WHERE id % 2048 = 0 ORDER BY k";
            final StringSink expected = new StringSink();
            expected.put("k\tp\n");
            for (int i = 4_000_000 / 2_048; i >= 1; i--) {
                final long id = i * 2_048L;
                expected.put(-id).put('\t').put(rpad(Long.toString(id), 1_024, 'p')).put('\n');
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 24L << 20);
            try {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                final long copied = retainedCopyBytes(sql);
                // a row's payload moves to the copy at most once, when the storage it keeps exceeds four times what it
                // reads: its VARCHAR entry and its bytes
                Assert.assertTrue(copied <= 1953L * (2 * Long.BYTES + 1024));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testLocatorSortOverFailingAggregateReadsOnlyEmittedRows() throws Exception {
        // DECIMAL(76, 4) holds 72 integer digits: the sum of key a passes the largest value and fails when it is read
        final String big = "4" + "0".repeat(71) + ".0000m";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ds (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ds VALUES ('a', " + big + ", '1970-01-01T00'), ('a', " + big + ", '1970-01-01T01'), ('a', " + big + ", '1970-01-01T02'),"
                    + " ('b', 1.5m, '1970-01-01T03'), ('c', 2.5m, '1970-01-01T04'), ('d', -1.0m, '1970-01-01T05')");
            final String groups = "SELECT k, sum(v) s FROM ds GROUP BY k";
            // the sort reads the keys of every group and the sums of the groups it emits
            assertBatch(groups + " ORDER BY k DESC LIMIT 1", "k\ts\nd\t-1.0000\n", null);
            assertBatch(groups + " ORDER BY k DESC LIMIT 3", "k\ts\nd\t-1.0000\nc\t2.5000\nb\t1.5000\n", null);
            assertBatch(groups + " ORDER BY k LIMIT 1, 3", "k\ts\nb\t1.5000\nc\t2.5000\n", null);
            assertBatch(groups + " ORDER BY k LIMIT -3", "k\ts\nb\t1.5000\nc\t2.5000\nd\t-1.0000\n", null);
            assertBatchRowsBeforeError(groups + " ORDER BY k DESC", "d\t-1.0000\nc\t2.5000\nb\t1.5000\n", "sum aggregation failed: an overflow occurred");
            assertBatchFails(groups + " ORDER BY k LIMIT 1", "sum aggregation failed: an overflow occurred");
            // a sort by the sum reads every sum
            assertBatchFails(groups + " ORDER BY s DESC LIMIT 1", "sum aggregation failed: an overflow occurred");
            // groups of several batches: the failing group of the first batch sorts between groups of the second, so
            // the sort's output gathers it from several of its input batches and keeps its error for its reader
            execute("INSERT INTO ds SELECT CASE WHEN x <= 3 THEN 'k2500x' ELSE 'k' || lpad((x - 3)::VARCHAR, 4, '0') END,"
                    + " CASE WHEN x <= 3 THEN " + big + " ELSE 1.5m END, '1970-01-02'::TIMESTAMP + x FROM long_sequence(5_003)");
            final StringSink prefix = new StringSink();
            for (int k = 5_000; k > 2_500; k--) {
                prefix.put('k').put(String.format("%04d", k)).put("\t1.5000\n");
            }
            assertBatchRowsBeforeError(groups + " ORDER BY k DESC", prefix.toString(), "sum aggregation failed: an overflow occurred");
            final StringBuilder limit1To2500 = new StringBuilder("k\ts\nb\t1.5000\nc\t2.5000\nd\t-1.0000\n");
            for (int k = 1; k <= 2_496; k++) {
                limit1To2500.append('k').append(String.format("%04d", k)).append("\t1.5000\n");
            }
            assertBatch(groups + " ORDER BY k LIMIT 1, 2_500", limit1To2500.toString(), null);
            assertBatch(groups + " ORDER BY k DESC LIMIT 2_500", "k\ts\n" + prefix, null);
            // a failing value of variable size, which the sort gathers from the pages of two batches, fails when it is
            // read; legacy reads every value of the rows of UNNEST as it sorts them, so it fails before the first row
            final String unnest = "SELECT x, u.n, u.s FROM long_sequence(3_000), UNNEST('[{\"s\":\"a\"},{\"s\":\"" + "x".repeat(5_000)
                    + "\"},{\"s\":\"c\"}]'::VARCHAR COLUMNS(s VARCHAR)) WITH ORDINALITY u(s, n) ORDER BY x DESC, u.n";
            final String tooLarge = "JSON UNNEST: value exceeds maximum size of 4096 bytes for column 's' at array index 1";
            assertBatchRowsBeforeError(unnest, "3000\t1\ta\n", tooLarge);
            assertBatchFails(unnest + " LIMIT 2, 10", tooLarge);
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE dp (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO dp SELECT CASE WHEN x <= 3 THEN 'a' ELSE 'k' || lpad(x::VARCHAR, 5, '0') END,"
                    + " CASE WHEN x <= 3 THEN " + big + " ELSE 1.5m END, (x * 10_000_000L)::TIMESTAMP FROM long_sequence(20_000)", context);
            final String groups = "SELECT k, sum(v) s, count() c FROM dp GROUP BY k";
            final StringBuilder desc10 = new StringBuilder("k\ts\tc\n");
            for (int k = 20_000; k > 19_990; k--) {
                desc10.append('k').append(String.format("%05d", k)).append("\t1.5000\t1\n");
            }
            final StringBuilder asc1To40 = new StringBuilder("k\ts\tc\n");
            for (int k = 4; k <= 42; k++) {
                asc1To40.append('k').append(String.format("%05d", k)).append("\t1.5000\t1\n");
            }
            final StringBuilder last19996 = new StringBuilder("k\ts\tc\n");
            for (int k = 5; k <= 20_000; k++) {
                last19996.append('k').append(String.format("%05d", k)).append("\t1.5000\t1\n");
            }
            final StringBuilder countDesc7 = new StringBuilder("k\ts\tc\n");
            for (int k = 20_000; k > 19_993; k--) {
                countDesc7.append('k').append(String.format("%05d", k)).append("\t1.5000\t1\n");
            }
            final String[][] cases = {
                    {" ORDER BY k DESC LIMIT 10", desc10.toString()},
                    {" ORDER BY k LIMIT 1, 40", asc1To40.toString()},
                    {" ORDER BY k LIMIT -19_996", last19996.toString()},
                    {" ORDER BY c, k DESC LIMIT 7", countDesc7.toString()}
            };
            for (String[] c : cases) {
                assertParallelBatch(compiler, context, groups + c[0], c[1], true);
            }
        });
    }

    @Test
    public void testLocatorSortsKeepWidePayloadInPlace() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // ties of k and of payload prefixes, a payload of 1 KiB, an array, two parquet hours among native ones
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, rpad((x % 5)::VARCHAR, 1024, 'p')::VARCHAR payload,
                            ARRAY[x::DOUBLE, (x % 3)::DOUBLE] a, timestamp_sequence('2024-01-01', 600_000) ts
                        FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rpad(x::VARCHAR, 512, 'u')::VARCHAR w FROM long_sequence(30_000))", context);
            final String[] payloads5 = new String[5];
            for (int i = 0; i < 5; i++) {
                payloads5[i] = rpad(Integer.toString(i), 1_024, 'p');
            }
            final long baseTs = parseTs("2024-01-01");
            // inputs whose rows are not a scan's: driver projections, a hash join and an aggregate
            final String[] inputs = {
                    "SELECT id, k, payload || '' p, a FROM t",
                    "SELECT t.id, t.k, u.w p, t.a FROM t JOIN u ON (id)",
                    "SELECT k id, k, first(payload) p, count() c FROM t GROUP BY k",
                    // a build that keeps the values its input computes, which the join's output reads in place
                    "SELECT t.id, t.k, u.w p, t.a FROM t JOIN (SELECT id, w || '' w FROM u WHERE id % 3 <> 0) u ON (id)"
            };
            // the sort of the first, whose payload computes p for the rows it emits, keeps the rows of the scan by locator.
            // Over explicit reads, which keep no pages, it copies the arrays of a, which take less than 64 bytes a row of
            // their data, of every row, and no payload. The sort of the groups keeps them where the aggregate has them, and
            // those of the joins copy the values of their input
            final long arrayRowBytes = columnBytes(engine, "t", "a") / 30_000;
            for (int i = 0; i < inputs.length; i++) {
                final String sql = "SELECT * FROM (" + inputs[i] + ") ORDER BY k DESC, id";
                if (i == 0) {
                    assertRetainedCopy(compiler, context, sql, arrayRowBytes, 30_000, 30_000);
                } else {
                    assertRetainedCopy(compiler, context, sql, i != 2);
                }
            }
            // the Top K keeps the rows of the scan on its pages, or by locator over explicit reads: it copies no value of
            // payload, and reads back those of the 40 rows it emits, and copies the arrays of a of its candidates, whole
            // rows of them, each at most once
            final String topK = "SELECT * FROM t ORDER BY k DESC, id LIMIT -40";
            assertRetainedCopy(compiler, context, topK, arrayRowBytes, 40, 30_000);
            if (isExplicitRead()) {
                final StringBuilder topKExpected = new StringBuilder("id\tk\tpayload\ta\tts\n");
                for (int m = 4_285 - 39; m <= 4_285; m++) {
                    final long x = m * 7L;
                    topKExpected.append(x).append("\t0\t").append(payloads5[(int) (x % 5)])
                            .append("\t[").append((double) x).append(',').append((double) (x % 3)).append("]\t")
                            .append(formatTs(baseTs + (x - 1L) * 600_000L)).append('\n');
                }
                Assert.assertEquals(40, decodeEvidence(compiler, context, topK, topKExpected.toString()).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
            }
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T03'", context);

            record WideRow(long id, int k, String p, String tail) {
            }
            final List<WideRow> in0 = new ArrayList<>(30_000);
            final List<WideRow> in1 = new ArrayList<>(30_000);
            final List<WideRow> in3 = new ArrayList<>(20_000);
            for (int x = 1; x <= 30_000; x++) {
                final int k = x % 7;
                final String arr = "[" + (double) x + "," + (double) (x % 3) + "]";
                in0.add(new WideRow(x, k, payloads5[x % 5], arr));
                final String w = rpad(Integer.toString(x), 512, 'u');
                final WideRow joined = new WideRow(x, k, w, arr);
                in1.add(joined);
                if (x % 3 != 0) {
                    in3.add(joined);
                }
            }
            final List<WideRow> in2 = new ArrayList<>(7);
            for (int k = 0; k < 7; k++) {
                final int firstX = k == 0 ? 7 : k;
                final int cnt = (k >= 1 && k <= 5) ? 4_286 : 4_285;
                in2.add(new WideRow(k, k, payloads5[firstX % 5], Integer.toString(cnt)));
            }
            final List<List<WideRow>> inputRows = List.of(in0, in1, in2, in3);
            final String[] headers = {"id\tk\tp\ta\n", "id\tk\tp\ta\n", "id\tk\tp\tc\n", "id\tk\tp\ta\n"};
            final Map<String, Comparator<WideRow>> orderCmps = new LinkedHashMap<>();
            orderCmps.put("k, id", Comparator.comparingInt((WideRow r) -> r.k).thenComparingLong(r -> r.id));
            orderCmps.put("k DESC, id DESC", Comparator.comparingInt((WideRow r) -> r.k).reversed()
                    .thenComparing(Comparator.comparingLong((WideRow r) -> r.id).reversed()));
            orderCmps.put("k", Comparator.comparingInt((WideRow r) -> r.k));
            orderCmps.put("k DESC", Comparator.comparingInt((WideRow r) -> r.k).reversed());
            orderCmps.put("p DESC, id", Comparator.comparing((WideRow r) -> r.p).reversed()
                    .thenComparingLong(r -> r.id));
            for (int idx = 0; idx < inputs.length; idx++) {
                final String input = inputs[idx];
                final String header = headers[idx];
                final List<WideRow> base = inputRows.get(idx);
                for (Map.Entry<String, Comparator<WideRow>> entry : orderCmps.entrySet()) {
                    final String order = entry.getKey();
                    final List<WideRow> sorted = new ArrayList<>(base);
                    sorted.sort(entry.getValue());
                    for (String limit : new String[]{"", " LIMIT 10", " LIMIT -10", " LIMIT 3, 20", " LIMIT -20, -3", " LIMIT 4_000"}) {
                        final List<WideRow> sliced = limit.isEmpty() ? sorted : applyLimitSql(sorted, limit.substring(" LIMIT ".length()));
                        final StringBuilder sb = new StringBuilder(header.length() + sliced.size() * 64);
                        sb.append(header);
                        for (int i = 0, n = sliced.size(); i < n; i++) {
                            final WideRow r = sliced.get(i);
                            sb.append(r.id).append('\t').append(r.k).append('\t').append(r.p).append('\t').append(r.tail).append('\n');
                        }
                        assertParallelBatch(compiler, context, "SELECT * FROM (" + input + ") ORDER BY " + order + limit, sb.toString(), true);
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDrainsPrefixBeforeEitherSourceWaits() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final TaskWait.Sink sink = wait -> Assert.fail();
            for (boolean waitOnLeft : new boolean[]{true, false}) {
                final AtomicInteger reads = new AtomicInteger();
                final BatchSource delayed = batchSource(new long[][]{{1, 11}, {3, 33}}, () -> {
                    if (reads.incrementAndGet() == 2) {
                        Assert.assertSame(sink, TaskWait.current());
                        throw QueryPendingException.INSTANCE;
                    }
                });
                final BatchSource other = batchSource(new long[][]{{4, 44}});
                final BatchMerge merge = new BatchMerge(metadata, new ObjList<>(waitOnLeft ? delayed : other, waitOnLeft ? other : delayed), 0, true);
                try (BatchPipeline pipeline = new BatchPipeline(merge, new ObjList<>()); BatchRecord record = new BatchRecord()) {
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    final TaskWait.Sink previous = TaskWait.enter(sink);
                    try {
                        BatchView batch = pipeline.next();
                        Assert.assertEquals(1, batch.getRowCount());
                        record.of(batch);
                        Assert.assertEquals(11, record.getLong(1));
                        Assert.assertEquals(1, reads.get());
                        Assert.assertThrows(QueryPendingException.class, pipeline::next);
                        final List<Long> rest = new ArrayList<>();
                        while ((batch = pipeline.next()) != null) {
                            record.of(batch);
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                record.setRow(row);
                                rest.add(record.getLong(1));
                            }
                        }
                        Assert.assertEquals(List.of(33L, 44L), rest);
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test
    public void testMergeFixKernelsOpenAgainAfterAWalWait() throws Exception {
        // an aggregation of kernels whose key or argument waits for the WAL as it opens runs in row mode, and the
        // pipeline opens it again once the wait completes: the second open reuses what the first allocated, and the
        // execution frees it all, so the tracker the query returns is clean for the next one
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final long[] counts = new long[3];
            final long[] sums = new long[3];
            final long[] mins = {Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE};
            final long[] maxs = new long[3];
            final String[] maxPads = new String[3];
            for (long x = 1; x <= 50; x++) {
                final int k = (int) (x % 3);
                counts[k]++;
                sums[k] += x;
                mins[k] = Math.min(mins[k], x);
                maxs[k] = Math.max(maxs[k], x);
                final String padded = rpad(Long.toString(x), 256, 'p');
                if (maxPads[k] == null || padded.compareTo(maxPads[k]) > 0) {
                    maxPads[k] = padded;
                }
            }
            final StringBuilder q2 = new StringBuilder("ts\tk\tcount\ts\tm\n");
            final StringBuilder q3 = new StringBuilder("k\ts\tm\n");
            final StringBuilder q4 = new StringBuilder("ready\tk\tm\n");
            for (int k = 0; k < 3; k++) {
                q2.append("1970-01-01T00:10:00.000000Z\t").append(k).append('\t')
                        .append(counts[k]).append('\t').append(sums[k]).append('\t').append(maxs[k]).append('\n');
                q3.append(k).append('\t').append(sums[k] + counts[k]).append('\t').append(mins[k]).append('\n');
                q4.append("true\t").append(k).append('\t').append(maxPads[k]).append('\n');
            }
            final String[][] queries = {
                    {"SELECT ts, count() FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END",
                            "ts\tcount\n1970-01-01T00:10:00.000000Z\t50\n"},
                    {"SELECT ts, k, count(), sum(v) s, max(v) m FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END ORDER BY ts, k",
                            q2.toString()},
                    {"SELECT k, sum(v + " + waits + "1 END) s, min(v) m FROM w ORDER BY k",
                            q3.toString()},
                    {"SELECT wait_wal_table('waiting') ready, k, max(rpad(v::VARCHAR, 256, 'p')) m FROM w GROUP BY ready, k ORDER BY k",
                            q4.toString()}
            };
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String expected = query[1];
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    // a transaction that the WAL has not applied yet makes the open wait
                    execute("INSERT INTO waiting VALUES (1)");
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 1, pollWalWaits(compiler, sqlExecutionContext, sql, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testMergeFixOrderFamiliesReadTheTableOrderUnderAnIndexedFilter() throws Exception {
        // An aggregate without keys whose values follow the order of their input, string_agg(),
        // string_distinct_agg(), mode() ties, and array_agg() reads the table order in the batch engine,
        // serially and in parallel, with or without an index on the filtered symbol column.
        final String rows = """
                ('b', 1, '2024-01-01T00:00'), ('a', 2, '2024-01-01T01:00'), ('c', 3, '2024-01-01T02:00'), ('a', 4, '2024-01-01T03:00'),
                ('c', 5, '2024-01-02T00:00'), ('b', 6, '2024-01-02T01:00')""";
        final String[][] queries = {
                {"SELECT string_distinct_agg(s, ',') d, string_agg(s, ',') a FROM %s WHERE s != 'z'", "d\ta\nb,a,c\tb,a,c,a,c,b\n"},
                // 'b', 'a', 'c' all appear twice with table symbol keys 0, 1, 2; Hash.hashLong64(0) & 7 == 0 puts 'b' first
                {"SELECT mode(s) m FROM %s WHERE s != 'z'", "m\nb\n"},
                {"SELECT array_agg(v::DOUBLE) a FROM %s WHERE s != 'z'", "a\n[1.0,2.0,3.0,4.0,5.0,6.0]\n"}
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tp (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO ti VALUES " + rows);
            execute("INSERT INTO tp VALUES " + rows);
            for (String[] query : queries) {
                assertBatch(query[0].formatted("tp"), query[1], null);
                assertBatch(query[0].formatted("ti"), query[1], null);
            }
            execute("DROP TABLE ti");
            execute("DROP TABLE tp");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ti (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE tp (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO ti VALUES " + rows, context);
            engine.execute("INSERT INTO tp VALUES " + rows, context);
            for (String[] query : queries) {
                for (int j = 0; j < 2; j++) {
                    TestUtils.assertEquals(query[0], query[1], printRows(compiler, context, query[0].formatted("tp"), QueryEngine.BATCH));
                    TestUtils.assertEquals(query[0], query[1], printRows(compiler, context, query[0].formatted("ti"), QueryEngine.BATCH));
                }
            }
        });
    }

    @Test
    public void testMergeFixOrderModeTiesFollowLegacysSerialPlan() throws Exception {
        // mode() of a value other than a BOOLEAN takes the first value of the highest count in the slot order of a map
        // that the values build in input order; the batch engine keeps the place of the first row of each value, so states
        // that merge in any order break a tie deterministically, keyless and keyed, serially and on any number of drivers,
        // over 100 values of every type mode() reads that each appear four times
        final String table = """
                CREATE TABLE t AS (
                    SELECT (x % 3)::INT k, ((x * 7_919) % 100 - 50)::SHORT s, ((x * 7_919) % 100 - 50) * 1.5 d,
                        'v' || ((x * 7_919) % 100) vc, ('s' || (x % 100))::SYMBOL sym, timestamp_sequence('2024-01-01', 3_600_000_000) ts
                    FROM long_sequence(400)
                ) TIMESTAMP(ts) PARTITION BY DAY""";
        final String[] queries = {
                "SELECT mode(s) ms, mode(d) md, mode(vc) mv, mode(sym) my, count() c FROM t",
                "SELECT k, mode(s) ms, mode(d) md, mode(vc) mv, mode(sym) my, count() c FROM t ORDER BY k"
        };
        final List<Short> allS = new ArrayList<>(400);
        final List<Double> allD = new ArrayList<>(400);
        final List<String> allVc = new ArrayList<>(400);
        final List<Integer> allSymKey = new ArrayList<>(400);
        final String[] symByKey = new String[100];
        @SuppressWarnings("unchecked") final List<Short>[] grpS = new List[]{new ArrayList<>(), new ArrayList<>(), new ArrayList<>()};
        @SuppressWarnings("unchecked") final List<Double>[] grpD = new List[]{new ArrayList<>(), new ArrayList<>(), new ArrayList<>()};
        @SuppressWarnings("unchecked") final List<String>[] grpVc = new List[]{new ArrayList<>(), new ArrayList<>(), new ArrayList<>()};
        @SuppressWarnings("unchecked") final List<Integer>[] grpSymKey = new List[]{new ArrayList<>(), new ArrayList<>(), new ArrayList<>()};
        for (int x = 1; x <= 400; x++) {
            final int k = x % 3;
            final short s = (short) ((x * 7_919L) % 100 - 50);
            final double d = s * 1.5;
            final String vc = "v" + ((x * 7_919L) % 100);
            final int mod100 = x % 100;
            // x=1..100 inserts 's1'..'s99','s0' in order, so key 0='s1', ..., 98='s99', 99='s0'
            final int symKey = mod100 == 0 ? 99 : mod100 - 1;
            symByKey[symKey] = "s" + mod100;
            allS.add(s);
            allD.add(d);
            allVc.add(vc);
            allSymKey.add(symKey);
            grpS[k].add(s);
            grpD[k].add(d);
            grpVc[k].add(vc);
            grpSymKey[k].add(symKey);
        }
        final ToLongFunction<Short> shortHash = v -> Hash.hashLong64(v);
        final ToLongFunction<Double> doubleHash = v -> Hash.hashLong64(Double.doubleToRawLongBits(v + 0.0));
        final ToLongFunction<String> vcHash = v -> utf8HashCode(v.getBytes(StandardCharsets.UTF_8));
        final ToLongFunction<Integer> symHash = v -> Hash.hashLong64(v);
        final String expectedKeyless = "ms\tmd\tmv\tmy\tc\n"
                + modeMapWinner(allS, shortHash) + "\t"
                + modeMapWinner(allD, doubleHash) + "\t"
                + modeMapWinner(allVc, vcHash) + "\t"
                + symByKey[modeMapWinner(allSymKey, symHash)] + "\t400\n";
        final StringBuilder expectedKeyedSb = new StringBuilder("k\tms\tmd\tmv\tmy\tc\n");
        for (int k = 0; k < 3; k++) {
            expectedKeyedSb.append(k).append('\t')
                    .append(modeMapWinner(grpS[k], shortHash)).append('\t')
                    .append(modeMapWinner(grpD[k], doubleHash)).append('\t')
                    .append(modeMapWinner(grpVc[k], vcHash)).append('\t')
                    .append(symByKey[modeMapWinner(grpSymKey[k], symHash)]).append('\t')
                    .append(grpS[k].size()).append('\n');
        }
        final String[] expected = {expectedKeyless, expectedKeyedSb.toString()};
        assertMemoryLeak(() -> {
            execute(table);
            // every value ties at four rows
            assertBatch("SELECT count() c FROM (SELECT s, count() n FROM t GROUP BY s) WHERE n = 4", "c\n100\n", null);
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], null);
            }
            execute("DROP TABLE t");
        });
        for (int workers : new int[]{2, 4, 7}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(table, context);
                for (int i = 0; i < queries.length; i++) {
                    TestUtils.assertContains(queries[i], explainBatch(compiler, context, queries[i]), "Partial Group By");
                    assertParallelBatch(compiler, context, queries[i], expected[i], true);
                }
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testMergeFixWideArgumentFailsInALaterSliceAndRunsAgain() throws Exception {
        // under a limit, a wide argument that fails at a row of a slice past the first of its batch fails the aggregation
        // with the cast error, and the same factory then runs again from the first slice of its first batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final long[] counts = new long[11];
            final String[] maxPads = new String[11];
            for (int id = 1; id <= MEMORY_FLOOR_ROWS; id++) {
                final int k = id % 11;
                counts[k]++;
                final String padded = rpad(Integer.toString(id + 1), 1_024, 'p');
                if (maxPads[k] == null || padded.compareTo(maxPads[k]) > 0) {
                    maxPads[k] = padded;
                }
            }
            final StringBuilder expectedRows = new StringBuilder("k\tc\tm\n");
            for (int k = 0; k < 11; k++) {
                expectedRows.append(k).append('\t').append(counts[k]).append('\t').append(maxPads[k]).append('\n');
            }
            // id 5_000 is row 1_400 of the first batch of the second partition, and id 7_000 row 1_352 of its second; a CHAR
            // that is no digit fails its cast to INT
            final String sql = "SELECT k, count() c, max(rpad((CASE WHEN id = $1 THEN 'x' ELSE '1' END::INT + id::INT)::VARCHAR, 1024, 'p')) m "
                    + "FROM t GROUP BY k ORDER BY k";
            bindVariableService.clear();
            bindVariableService.setLong(0, 5_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (long failingId : new long[]{5_000, -1, 7_000, -1}) {
                    bindVariableService.setLong(0, failingId);
                    final String outcome = mergeFixOutcome(factory, MEMORY_FLOOR_MIN_LIMIT);
                    if (failingId > 0) {
                        TestUtils.assertContains(outcome, "inconvertible value: x [CHAR -> INT]");
                    } else {
                        TestUtils.assertContains(outcome, "\t1091\t");
                        TestUtils.assertEquals("rows " + expectedRows, outcome);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentGathersTheEntriesOfASlice() throws Exception {
        // an argument of computed text gathers an entry of 16 bytes for each row the kernels update at a time: under a
        // limit for the rows of a slice, a few dozen rows of 2 KiB values, and without one for every row of a batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final String sql = "SELECT k, max(rpad(id::VARCHAR, 1024, 'p')) m FROM t";
            final long[] heldApart = new long[2];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try (RecordCursorFactory factory = select(sql)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                for (int i = 0; i < 2; i++) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, i == 0 ? 0 : MEMORY_FLOOR_MIN_LIMIT);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        heldApart[i] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    assertIdleGroupMemory(sql, before);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the entries of a batch less those of 128 rows, more than any slice takes at 2 KiB a row under the limit
            Assert.assertTrue(heldApart[0] + " vs " + heldApart[1], heldApart[0] - heldApart[1] >= (BatchRuntime.BATCH_ROW_COUNT - 128) * 16L);
        });
    }

    @Test
    public void testMergeFixWideArgumentResumesTheSliceAWaitInterrupted() throws Exception {
        // under a limit, an argument that waits pauses the slice of its batch before any group of the slice updates, and
        // the aggregate resumes that slice: every row updates its groups once
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final long[] counts = new long[11];
            final String[] maxPads = new String[11];
            for (int id = 1; id <= MEMORY_FLOOR_ROWS; id++) {
                final int k = id % 11;
                counts[k]++;
                final String padded = rpad(Integer.toString(id), 1_024, 'p');
                if (maxPads[k] == null || padded.compareTo(maxPads[k]) > 0) {
                    maxPads[k] = padded;
                }
            }
            final StringBuilder expected = new StringBuilder("k\tc\tm\n");
            for (int k = 0; k < 11; k++) {
                expected.append(k).append('\t').append(counts[k]).append('\t').append(maxPads[k]).append('\n');
            }
            // count(id) makes id, a LONG, the first input column, whose value the latched counter reads as the row's
            final String sql = "SELECT k, count(id) c, max(CASE WHEN test_latched_counter() THEN rpad(id::VARCHAR, 1024, 'p') END) m FROM t ORDER BY k";
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, MEMORY_FLOOR_MIN_LIMIT);
            try {
                assertBatchPending(sql, expected.toString(), 97);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentRunsAgainAfterAClosedWait() throws Exception {
        // under a limit, an execution that closes while an argument waits in a slice past the first of its batch leaves
        // no slice to resume: the same factory then runs from the first slice of its first batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final long[] counts = new long[11];
            final String[] maxPads = new String[11];
            for (int id = 1; id <= MEMORY_FLOOR_ROWS; id++) {
                final int k = id % 11;
                counts[k]++;
                final String padded = rpad(Integer.toString(id), 1_024, 'p');
                if (maxPads[k] == null || padded.compareTo(maxPads[k]) > 0) {
                    maxPads[k] = padded;
                }
            }
            final StringBuilder expected = new StringBuilder("k\tc\tm\n");
            for (int k = 0; k < 11; k++) {
                expected.append(k).append('\t').append(counts[k]).append('\t').append(maxPads[k]).append('\n');
            }
            // count(id) makes id, a LONG, the first input column, whose value the latched counter reads as the row's
            final String sql = "SELECT k, count(id) c, max(CASE WHEN test_latched_counter() THEN rpad(id::VARCHAR, 1024, 'p') END) m FROM t ORDER BY k";
            final AtomicBoolean isWaiting = new AtomicBoolean(true);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            // the function takes the callback as it compiles
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    // id 1_000 is in a slice past the first of the first batch
                    if (rec.getLong(0) == 1_000 && TaskWait.current() != null && isWaiting.compareAndSet(true, false)) {
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, MEMORY_FLOOR_MIN_LIMIT);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    // explicit reads may wait for their files before the argument does
                    ResultBatch.Status status;
                    do {
                        status = result.poll();
                        Assert.assertEquals(ResultBatch.Status.PENDING, status);
                    } while (isWaiting.get());
                }
                // the run that follows blocks for what it reads
                TaskWait.enter(previous);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                }
                TestUtils.assertEquals(expected, actual);
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentsComputeInSlicesOfTheirShare() throws Exception {
        // an aggregate computes text and arrays of up to 1 KiB a row for as many rows of a batch at a time as fit the
        // share of a batch of the query's memory limit, on one worker and on four. A computed-key parallel aggregate
        // holds a partial map per driver, including when its argument comes from an ordinary stored column.
        final CustomisableRunnable shapes = (engine, compiler, context) -> {
            engine.execute(MERGE_FIX_WIDE_TABLE, context);
            final TableSnapshot tSnap = TableSnapshot.read(engine, context, "t");
            final long[] kCounts = new long[11];
            final String[] kMaxP1024 = new String[11];
            final String[] kMinP1024 = new String[11];
            final double[][] kArrayMax = new double[11][];
            final String[] gMaxP256 = new String[300];
            String globalMinP1024 = null;
            String globalMaxQ1024 = null;
            for (int r = 0; r < tSnap.rowCount; r++) {
                final int id = r + 1;
                final int k = id % 11;
                final int g = id % 300;
                final String sId = Integer.toString(id);
                final String p1024 = rpad(sId, 1_024, 'p');
                final String q1024 = rpad(sId, 1_024, 'q');
                final String p256 = rpad(sId, 256, 'p');
                kCounts[k]++;
                if (kMaxP1024[k] == null || p1024.compareTo(kMaxP1024[k]) > 0) {
                    kMaxP1024[k] = p1024;
                }
                if (kMinP1024[k] == null || p1024.compareTo(kMinP1024[k]) < 0) {
                    kMinP1024[k] = p1024;
                }
                if (globalMinP1024 == null || p1024.compareTo(globalMinP1024) < 0) {
                    globalMinP1024 = p1024;
                }
                if (globalMaxQ1024 == null || q1024.compareTo(globalMaxQ1024) > 0) {
                    globalMaxQ1024 = q1024;
                }
                if (gMaxP256[g] == null || p256.compareTo(gMaxP256[g]) > 0) {
                    gMaxP256[g] = p256;
                }
                final double[] arr = tSnap.arrayAt("a", r);
                if (kArrayMax[k] == null) {
                    kArrayMax[k] = new double[arr.length];
                    for (int j = 0; j < arr.length; j++) {
                        kArrayMax[k][j] = arr[j] + arr[j];
                    }
                } else {
                    for (int j = 0; j < arr.length; j++) {
                        final double doubled = arr[j] + arr[j];
                        if (doubled > kArrayMax[k][j]) {
                            kArrayMax[k][j] = doubled;
                        }
                    }
                }
            }
            final StringBuilder s0 = new StringBuilder("k\tm\tc\n");
            final StringBuilder s3 = new StringBuilder("k\tm\nnull\t").append(globalMinP1024).append('\n');
            final StringBuilder s4 = new StringBuilder("k\tm\n");
            for (int k = 0; k < 11; k++) {
                s0.append(k).append('\t').append(kMaxP1024[k]).append('\t').append(kCounts[k]).append('\n');
                s3.append(k).append('\t').append(kMinP1024[k]).append('\n');
                s4.append(k).append('\t').append(formatDoubleArray(kArrayMax[k])).append('\n');
            }
            final String s1 = "m\tx\n" + globalMinP1024 + "\t" + globalMaxQ1024 + "\n";
            final StringBuilder s2 = new StringBuilder("g\tm\n");
            final List<String> symKeys = new ArrayList<>(300);
            for (int g = 0; g < 300; g++) {
                s2.append(g).append('\t').append(gMaxP256[g]).append('\n');
                symKeys.add(Integer.toString(g));
            }
            Collections.sort(symKeys);
            final StringBuilder symExpected = new StringBuilder("g\tm\n");
            for (String key : symKeys) {
                symExpected.append(key).append('\t').append(gMaxP256[Integer.parseInt(key)]).append('\n');
            }
            final String[] shapeExpected = {s0.toString(), s1, s2.toString(), s3.toString(), s4.toString()};
            for (int i = 0; i < MERGE_FIX_WIDE_SHAPES.length; i++) {
                final String sql = MERGE_FIX_WIDE_SHAPES[i];
                if (sql.equals(MERGE_FIX_COMPUTED_GROUPS) && context.getSharedQueryWorkerCount() > 1) {
                    // The parallel plan keeps up to 300 string maxima per driver, and each driver that may read the groups
                    // opens a map of 27 KiB to merge them into. It fits in 1,472 KiB with bounded arguments and merge
                    // scratch sized to its shards. Four whole argument batches alone need 4 MiB.
                    // So does the plan of the drivers that claim the batches of a LIMIT, which admits every row here.
                    // The drivers share the dictionary of a computed SYMBOL key, so its groups are partial as well.
                    final String symbols = "SELECT (id % 300)::SYMBOL g, max(rpad(id::VARCHAR, 256, 'p')) m FROM t GROUP BY g ORDER BY g";
                    final String limited = "SELECT id % 300 g, max(rpad(id::VARCHAR, 256, 'p')) m FROM (SELECT id FROM t LIMIT "
                            + MEMORY_FLOOR_ROWS + ") GROUP BY g ORDER BY g";
                    final String[][] parallelCases = {
                            {sql, s2.toString()},
                            {symbols, symExpected.toString()},
                            {limited, s2.toString()}
                    };
                    for (String[] parallel : parallelCases) {
                        TestUtils.assertContains(explainBatch(compiler, context, parallel[0]), "Partial Group By");
                        assertBatchMemoryFloorAt(compiler, context, parallel[0], parallel[1], 1472L << 10);
                    }
                } else {
                    assertBatchMemoryFloorAt(compiler, context, sql, shapeExpected[i], MEMORY_FLOOR_MIN_LIMIT);
                }
            }
            // the partial states of a keyed aggregate, and those of one with a stream key, whose groups the drivers deliver
            // in the order of their first rows: they emit the rows of each slice that created groups at their places in
            // the batch
            final StringBuilder grp0 = new StringBuilder("g\tf\tm\n");
            final StringBuilder grp1 = new StringBuilder("d\tg\tf\tc\n");
            for (int g = 0; g < 300; g++) {
                final int firstId = g == 0 ? 300 : g;
                grp0.append(g).append('\t').append(firstId).append('\t').append(gMaxP256[g]).append('\n');
                grp1.append("2024-01-01T00:00:00.000000Z\t").append(g).append('\t').append(firstId).append('\t')
                        .append(MEMORY_FLOOR_ROWS / 300).append('\n');
            }
            final String[][] groups = {
                    {"SELECT g, first(id) f, max(rpad(id::VARCHAR, 256, 'p')) m FROM t GROUP BY g", "merges partial groups", grp0.toString()},
                    {"SELECT timestamp_floor('1d', ts) d, g, first(id) f, count(rpad(id::VARCHAR, 256, 'p')) c FROM t GROUP BY d, g",
                            "Stream Group By", grp1.toString()}
            };
            for (String[] group : groups) {
                final String sql = group[0];
                if (context.getSharedQueryWorkerCount() > 1) {
                    TestUtils.assertContains(explainBatch(compiler, context, sql), group[1]);
                }
                final String expectedRows = sortedRows(group[2]);
                // the partial state of each driver holds the values of the 300 groups, and its slices take a few dozen rows
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * MEMORY_FLOOR_MIN_LIMIT);
                try {
                    TestUtils.assertEquals(sql, expectedRows, sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
            engine.execute("DROP TABLE t", context);
        };
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            for (String sql : MERGE_FIX_WIDE_SHAPES) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            execute("DROP TABLE t");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                shapes.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, shapes);
    }

    @Test
    public void testMergeOfDescendingSources() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final long[][] first = {{9, 100, 7, 101, 7, 102, 3, 103}, {2, 104, 1, 105}};
            final long[][] second = {{8, 200, 7, 201}, {5, 202}};
            try (BatchMerge merge = new BatchMerge(metadata, new ObjList<>(batchSource(first), batchSource(second)), 0, false)) {
                for (int pass = 0; pass < 2; pass++) {
                    BatchOpen.openInPlace(merge, sqlExecutionContext);
                    final StringSink sink = new StringSink();
                    final BatchRecord record = new BatchRecord();
                    BatchView batch;
                    while ((batch = merge.next()) != null) {
                        record.of(batch);
                        for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                            record.setRow(row);
                            sink.put(record.getTimestamp(0)).put(':').put(record.getLong(1)).put(' ');
                        }
                    }
                    TestUtils.assertEquals("9:100 8:200 7:101 7:102 7:201 5:202 3:103 2:104 1:105 ", sink);
                    CairoException.rethrowCleanupFailure(merge.release(null));
                }
            }
        });
    }

    @Test
    public void testMergeOfManySourcesResumesWithoutPartialOutput() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final TaskWait.Sink sink = wait -> Assert.fail();
            final AtomicInteger reads = new AtomicInteger();
            // the middle source waits on its second read; equal timestamps come in source order
            final BatchSource delayed = batchSource(new long[][]{{1, 21, 5, 22}, {5, 23, 9, 24}}, () -> {
                if (reads.incrementAndGet() == 2) {
                    throw QueryPendingException.INSTANCE;
                }
            });
            final BatchSource first = batchSource(new long[][]{{1, 11, 5, 12, 7, 13}, {9, 14}});
            final BatchSource last = batchSource(new long[][]{{1, 31}, {5, 32, 9, 33, 10, 34}});
            final BatchMerge merge = new BatchMerge(metadata, new ObjList<>(first, delayed, last), 0, true);
            try (BatchPipeline pipeline = new BatchPipeline(merge, new ObjList<>()); BatchRecord record = new BatchRecord()) {
                for (int pass = 0; pass < 2; pass++) {
                    reads.set(pass == 0 ? 0 : 2);
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    final TaskWait.Sink previous = TaskWait.enter(sink);
                    final StringSink rows = new StringSink();
                    try {
                        int pauses = 0;
                        while (true) {
                            final BatchView batch;
                            try {
                                batch = pipeline.next();
                            } catch (QueryPendingException e) {
                                pauses++;
                                rows.put("| ");
                                continue;
                            }
                            if (batch == null) {
                                break;
                            }
                            record.of(batch);
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                record.setRow(row);
                                rows.put(record.getLong(1)).put(' ');
                            }
                        }
                        Assert.assertEquals(pass == 0 ? 1 : 0, pauses);
                        TestUtils.assertEquals(pass == 0 ? "11 21 31 12 22 | 23 32 13 14 24 33 34 " : "11 21 31 12 22 23 32 13 14 24 33 34 ", rows);
                    } finally {
                        TaskWait.enter(previous);
                        CairoException.rethrowCleanupFailure(pipeline.release(null));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeRunsAtEveryLimitAboveItsFloor() throws Exception {
        // the merge of two scans of rows of 600-byte VARCHARs whose timestamps interleave copies every row into a batch
        // of its own, at limits from 1 MiB in steps of 128 KiB: from the first limit at which it runs at four steps
        // running, every limit up to twice it runs it as well. The batch takes the rows the share of its sources' batches
        // holds, and its buffers grow to what it needs. Before, they grew by page steps, which doubled the buffer of the
        // values past 1 MiB: the merge ran from 3.3 MB and failed from 4.2 MB to 5.2 MB. Explicit reads on the driver, so
        // that every execution takes the same memory
        readOnTheDriver();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        final String sql = "SELECT * FROM (SELECT id, p, ts FROM st UNION ALL SELECT id, p, ts FROM su) ORDER BY ts";
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE st AS (SELECT x id, rpad(x::VARCHAR, 600, 'm')::VARCHAR p, timestamp_sequence('2024-01-01', 100_000) ts"
                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE su AS (SELECT x id, rpad(x::VARCHAR, 600, 'u')::VARCHAR p, timestamp_sequence('2024-01-01T00:00:00.05', 100_000) ts"
                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Merge");
            final long stBase = parseTs("2024-01-01");
            final long suBase = parseTs("2024-01-01T00:00:00.05");
            final StringSink expectedSink = new StringSink();
            expectedSink.put("id\tp\tts\n");
            for (int x = 1; x <= 60_000; x++) {
                final String xs = Integer.toString(x);
                expectedSink.put(x).put('\t').put(rpad(xs, 600, 'm')).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expectedSink, stBase + (x - 1L) * 100_000L);
                expectedSink.put('\n');
                expectedSink.put(x).put('\t').put(rpad(xs, 600, 'u')).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expectedSink, suBase + (x - 1L) * 100_000L);
                expectedSink.put('\n');
            }
            final String expected = expectedSink.toString();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                final long step = 1L << 17;
                long floor = 0;
                int runs = 0;
                for (long limit = 1L << 20; floor == 0 || limit <= 2 * floor; limit += step) {
                    Assert.assertTrue(limit < 32L << 20);
                    final boolean isRun = memoryFloorRows(factory, context, limit, actual) != null;
                    if (floor > 0) {
                        Assert.assertTrue("ran from " + floor + " and failed at " + limit, isRun);
                        TestUtils.assertEquals(expected, actual);
                    } else if (!isRun) {
                        runs = 0;
                    } else if (++runs == 4) {
                        floor = limit - 3 * step;
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeUnionAllDescendingMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m1 AS (SELECT x, timestamp_sequence('2024-01-01', 7_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m2 AS (SELECT -x x, timestamp_sequence('2024-01-01', 3_000_000) ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO m2 SELECT x * 1_000 x, ts FROM m1 WHERE x % 50 = 0");
            final TableSnapshot m1Snap = TableSnapshot.read(engine, sqlExecutionContext, "m1");
            final TableSnapshot m2Snap = TableSnapshot.read(engine, sqlExecutionContext, "m2");
            final long cutoff = parseTs("2024-01-01T05:00");
            final List<TsRow> m1Desc = new ArrayList<>(m1Snap.rowCount);
            final List<TsRow> m1Mod3Desc = new ArrayList<>();
            for (int r = m1Snap.rowCount - 1; r >= 0; r--) {
                final long x = m1Snap.longAt("x", r);
                final long ts = m1Snap.longAt("ts", r);
                final TsRow row = new TsRow(ts, x + "\t" + m1Snap.cell("ts", r));
                m1Desc.add(row);
                if (x % 3 == 0) {
                    m1Mod3Desc.add(row);
                }
            }
            final List<TsRow> m2Desc = new ArrayList<>(m2Snap.rowCount);
            final List<TsRow> m2AfterCutoffDesc = new ArrayList<>();
            for (int r = m2Snap.rowCount - 1; r >= 0; r--) {
                final long x = m2Snap.longAt("x", r);
                final long ts = m2Snap.longAt("ts", r);
                final TsRow row = new TsRow(ts, x + "\t" + m2Snap.cell("ts", r));
                m2Desc.add(row);
                if (ts > cutoff) {
                    m2AfterCutoffDesc.add(row);
                }
            }
            assertBatch("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC",
                    formatLines("x\tts\n", mergeByTs(List.of(m1Desc, m2Desc), true).stream().map(r -> r.line).toList()), "ts", true);
            assertBatch("SELECT x, ts FROM m1 WHERE x % 3 = 0 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC LIMIT 2_000",
                    formatLines("x\tts\n", applyLimit(mergeByTs(List.of(m1Mod3Desc, m2Desc), true), 2_000, 0, false).stream().map(r -> r.line).toList()), "ts", true);
            assertBatch("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 WHERE ts > '2024-01-01T05:00' ORDER BY ts DESC",
                    formatLines("x\tts\n", mergeByTs(List.of(m1Desc, m2AfterCutoffDesc), true).stream().map(r -> r.line).toList()), "ts", true);
            assertExplain("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | m1    |       1 |
                    |  2 | └─Table Scan    | m2    |       1 |
                    ------------------------------------------
                    
                      0 - order: ts desc
                      1 - order: ts desc
                      2 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
        });
    }

    @Test
    public void testMergeUnionAllMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 AS (SELECT x::int a, x * 1.5 d, rnd_symbol('a', 'b', NULL) s, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 AS (SELECT (x + 1_000)::int a, x * 2.5 d, rnd_symbol('b', 'c') s, timestamp_sequence('2024-01-01', 2_700_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 AS (SELECT (x + 2_000)::int a, x * 3.5 d, rnd_symbol('c', 'd') s, timestamp_sequence('2024-01-01T00:15', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE e (a INT, d DOUBLE, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableSnapshot s1 = TableSnapshot.read(engine, sqlExecutionContext, "t1");
            final TableSnapshot s2 = TableSnapshot.read(engine, sqlExecutionContext, "t2");
            final TableSnapshot s3 = TableSnapshot.read(engine, sqlExecutionContext, "t3");
            final List<TsRow> t1A = new ArrayList<>(s1.rowCount);
            final List<TsRow> t1ADouble = new ArrayList<>(s1.rowCount);
            final List<TsRow> t1S = new ArrayList<>(s1.rowCount);
            final List<TsRow> t1Even = new ArrayList<>();
            for (int r = 0; r < s1.rowCount; r++) {
                final int a = s1.intAt("a", r);
                final long ts = s1.longAt("ts", r);
                final String tsStr = s1.cell("ts", r);
                final TsRow row = new TsRow(ts, a, a + "\t" + tsStr);
                t1A.add(row);
                t1ADouble.add(new TsRow(ts, (double) a + "\t" + tsStr));
                t1S.add(new TsRow(ts, s1.cell("s", r) + "\t" + tsStr));
                if (a % 2 == 0) {
                    t1Even.add(row);
                }
            }
            final long day3Lo = parseTs("2024-01-03");
            final long day3Hi = parseTs("2024-01-04");
            final List<TsRow> t2A = new ArrayList<>(s2.rowCount);
            final List<TsRow> t2D = new ArrayList<>(s2.rowCount);
            final List<TsRow> t2S = new ArrayList<>(s2.rowCount);
            final List<TsRow> t2Day3 = new ArrayList<>();
            for (int r = 0; r < s2.rowCount; r++) {
                final int a = s2.intAt("a", r);
                final long ts = s2.longAt("ts", r);
                final String tsStr = s2.cell("ts", r);
                final TsRow row = new TsRow(ts, a, a + "\t" + tsStr);
                t2A.add(row);
                t2D.add(new TsRow(ts, s2.cell("d", r) + "\t" + tsStr));
                t2S.add(new TsRow(ts, s2.cell("s", r) + "\t" + tsStr));
                if (ts >= day3Lo && ts < day3Hi) {
                    t2Day3.add(row);
                }
            }
            final List<TsRow> t3A = new ArrayList<>(s3.rowCount);
            final List<TsRow> t3S = new ArrayList<>(s3.rowCount);
            for (int r = 0; r < s3.rowCount; r++) {
                final long ts = s3.longAt("ts", r);
                final String tsStr = s3.cell("ts", r);
                t3A.add(new TsRow(ts, s3.cell("a", r) + "\t" + tsStr));
                t3S.add(new TsRow(ts, s3.cell("s", r) + "\t" + tsStr));
            }
            final List<TsRow> t1t2 = mergeByTs(List.of(t1A, t2A), false);
            final List<TsRow> seqLast5Asc = new ArrayList<>(5);
            for (int x = 26; x <= 30; x++) {
                final long ts = x * 600_000_000L;
                seqLast5Asc.add(new TsRow(ts, x + "\t" + formatTs(ts)));
            }
            final List<TsRow> empty = List.of();
            final Object[][] tsCases = {
                    {"SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts", "a\tts\n", t1t2},
                    {"SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t1 ORDER BY ts", "a\tts\n", mergeByTs(List.of(t2A, t1A), false)},
                    {"SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t1 ORDER BY ts", "a\tts\n", mergeByTs(List.of(t1A, t1A), false)},
                    {"SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t3 ORDER BY ts", "a\tts\n", mergeByTs(List.of(t1A, t2A, t3A), false)},
                    {"SELECT a, ts FROM t3 UNION ALL (SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t1) ORDER BY ts", "a\tts\n", mergeByTs(List.of(t3A, t2A, t1A), false)},
                    {"SELECT a, ts FROM t1 UNION ALL SELECT d, ts FROM t2 ORDER BY ts", "a\tts\n", mergeByTs(List.of(t1ADouble, t2D), false)},
                    {"SELECT s, ts FROM t1 UNION ALL SELECT s, ts FROM t2 UNION ALL SELECT s, ts FROM t3 ORDER BY ts", "s\tts\n", mergeByTs(List.of(t1S, t2S, t3S), false)},
                    {"SELECT a, ts FROM t1 WHERE a % 2 = 0 UNION ALL SELECT a, ts FROM t2 WHERE ts IN '2024-01-03' ORDER BY ts", "a\tts\n", mergeByTs(List.of(t1Even, t2Day3), false)},
                    {"SELECT a, ts FROM e UNION ALL SELECT a, ts FROM t1 ORDER BY ts", "a\tts\n", t1A},
                    {"SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM e ORDER BY ts", "a\tts\n", t1A},
                    {"SELECT a, ts FROM e UNION ALL SELECT a, ts FROM e ORDER BY ts", "a\tts\n", empty},
                    {"SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) WHERE a > 1_050 OR a < 10", "a\tts\n",
                            t1t2.stream().filter(r -> r.id > 1_050 || r.id < 10).toList()},
                    {"SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT 7", "a\tts\n", applyLimit(t1t2, 7, 0, false)},
                    {"SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT -7", "a\tts\n", applyLimit(t1t2, -7, 0, false)},
                    {"SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT 3, 9", "a\tts\n", applyLimit(t1t2, 3, 9, true)},
                    {"SELECT a, ts FROM t1 UNION ALL (SELECT * FROM ((SELECT x::int a, (x * 600_000_000)::timestamp ts FROM long_sequence(30)) TIMESTAMP(ts)) ORDER BY ts DESC LIMIT 5) ORDER BY ts",
                            "a\tts\n", mergeByTs(List.of(t1A, seqLast5Asc), false)}
            };
            for (Object[] c : tsCases) {
                @SuppressWarnings("unchecked") final List<TsRow> rows = (List<TsRow>) c[2];
                assertBatch((String) c[0], formatLines((String) c[1], rows.stream().map(r -> r.line).toList()), "ts");
            }
            assertBatch("SELECT a FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts)",
                    formatLines("a\n", t1t2.stream().map(r -> Long.toString(r.id)).toList()), null);
            assertExplain("(FORMAT BASIC) SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | t1    |       1 |
                    |  2 | └─Table Scan    | t2    |       1 |
                    ------------------------------------------
                    """);

            // A merged chain casts each branch to the type of the union it belongs to, as a concatenated one does
            execute("CREATE TABLE d1 AS (SELECT (x * 86_400_000)::date d, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d2 AS (SELECT (x * 86_400_000_000)::timestamp d, timestamp_sequence('2024-01-01T00:20', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d3 AS (SELECT x::string d, timestamp_sequence('2024-01-01T00:40', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = """
                    d\tts
                    1970-01-02T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                    1970-01-02T00:00:00.000000Z\t2024-01-01T00:20:00.000000Z
                    1\t2024-01-01T00:40:00.000000Z
                    1970-01-03T00:00:00.000000Z\t2024-01-01T01:00:00.000000Z
                    1970-01-03T00:00:00.000000Z\t2024-01-01T01:20:00.000000Z
                    2\t2024-01-01T01:40:00.000000Z
                    """;
            assertBatch("SELECT d, ts FROM d1 UNION ALL SELECT d, ts FROM d2 UNION ALL SELECT d, ts FROM d3 ORDER BY ts", expected, "ts");
            assertBatch("SELECT * FROM (SELECT d, ts FROM d1 UNION ALL SELECT d, ts FROM d2 UNION ALL SELECT d, ts FROM d3) ORDER BY ts", expected, "ts");
        });
    }

    @Test
    public void testMergeUnionAllOfManyBranchesIsOneMerge() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mb1 AS (SELECT x, timestamp_sequence('2024-01-01', 7_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb2 AS (SELECT -x x, timestamp_sequence('2024-01-01', 3_000_000) ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb3 AS (SELECT 100_000 + x x, timestamp_sequence('2024-01-01', 21_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb4 AS (SELECT 200_000 + x x, timestamp_sequence('2024-01-01', 21_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final long baseTs = parseTs("2024-01-01");
            final List<TsRow> mb1 = new ArrayList<>(5_000);
            final List<TsRow> mb1Mod3 = new ArrayList<>();
            for (int x = 1; x <= 5_000; x++) {
                final long ts = baseTs + (x - 1L) * 7_000_000L;
                final TsRow row = new TsRow(ts, x + "\t" + formatTs(ts));
                mb1.add(row);
                if (x % 3 == 0) {
                    mb1Mod3.add(row);
                }
            }
            final List<TsRow> mb2 = new ArrayList<>(9_000);
            final List<TsRow> mb2Mod5 = new ArrayList<>();
            for (int i = 1; i <= 9_000; i++) {
                final long ts = baseTs + (i - 1L) * 3_000_000L;
                final TsRow row = new TsRow(ts, (-i) + "\t" + formatTs(ts));
                mb2.add(row);
                if ((-i) % 5 == 0) {
                    mb2Mod5.add(row);
                }
            }
            final List<TsRow> mb3 = new ArrayList<>(2_000);
            final List<TsRow> mb4 = new ArrayList<>(2_000);
            for (int i = 1; i <= 2_000; i++) {
                final long ts = baseTs + (i - 1L) * 21_000_000L;
                final String tsStr = formatTs(ts);
                mb3.add(new TsRow(ts, (100_000 + i) + "\t" + tsStr));
                mb4.add(new TsRow(ts, (200_000 + i) + "\t" + tsStr));
            }
            final Object[][] unions = {
                    {"SELECT x, ts FROM mb1 UNION ALL SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb3", List.of(mb1, mb2, mb3)},
                    {"SELECT x, ts FROM mb3 UNION ALL (SELECT x, ts FROM mb1 UNION ALL SELECT x, ts FROM mb4)", List.of(mb3, mb1, mb4)},
                    {"SELECT x, ts FROM mb4 UNION ALL SELECT x, ts FROM mb3 UNION ALL SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb1", List.of(mb4, mb3, mb2, mb1)},
                    {"SELECT x, ts FROM mb1 WHERE x % 3 = 0 UNION ALL SELECT x, ts FROM mb3 UNION ALL SELECT x, ts FROM mb2 WHERE x % 5 = 0", List.of(mb1Mod3, mb3, mb2Mod5)}
            };
            for (Object[] u : unions) {
                final String union = (String) u[0];
                @SuppressWarnings("unchecked") final List<List<TsRow>> ascBranches = (List<List<TsRow>>) u[1];
                final List<List<TsRow>> descBranches = new ArrayList<>(ascBranches.size());
                for (List<TsRow> b : ascBranches) {
                    final List<TsRow> rev = new ArrayList<>(b);
                    Collections.reverse(rev);
                    descBranches.add(rev);
                }
                final List<TsRow> mergedAsc = mergeByTs(ascBranches, false);
                final List<TsRow> mergedDesc = mergeByTs(descBranches, true);
                assertBatch(union + " ORDER BY ts", formatLines("x\tts\n", mergedAsc.stream().map(r -> r.line).toList()), "ts");
                assertBatch(union + " ORDER BY ts DESC", formatLines("x\tts\n", mergedDesc.stream().map(r -> r.line).toList()), "ts", true);
                assertBatch(union + " ORDER BY ts DESC LIMIT 3_000",
                        formatLines("x\tts\n", applyLimit(mergedDesc, 3_000, 0, false).stream().map(r -> r.line).toList()), "ts", true);
            }
            assertExplain("SELECT x, ts FROM mb1 UNION ALL (SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb3) UNION ALL SELECT x, ts FROM mb4 ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | mb1   |       1 |
                    |  2 | ├─Table Scan    | mb2   |       1 |
                    |  3 | ├─Table Scan    | mb3   |       1 |
                    |  4 | └─Table Scan    | mb4   |       1 |
                    ------------------------------------------
                    
                      0 - order: ts
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testOrderSensitiveFilterDispatchBoundary() throws Exception {
        assertMemoryLeak(() -> {
            final int capacity = configuration.getPageFrameReduceQueueCapacity();
            execute("CREATE TABLE frames AS (SELECT timestamp_sequence(0, 3600000000L) ts FROM long_sequence(" + (capacity + 1) + ")) TIMESTAMP(ts) PARTITION BY HOUR");
            assertBatchRandomResult("SELECT rnd_long() FROM frames WHERE rnd_double() > 2", "rnd_long\n");
            for (int count = capacity - 1; count <= capacity + 1; count++) {
                final Rnd rnd = new Rnd(42, 7);
                final List<String> rows = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    if (rnd.nextDouble() > 0.5) {
                        final long v = rnd.nextLong();
                        rows.add(v == Numbers.LONG_NULL ? "null" : Long.toString(v));
                    }
                }
                final String sql = "SELECT rnd_long() FROM frames WHERE ts < " + (count * 3_600_000_000L) + "::timestamp AND rnd_double() > 0.5";
                assertBatchRandomResult(sql, formatLines("rnd_long\n", rows));
                assertBatchRandomResult(sql + " LIMIT 3", formatLines("rnd_long\n", applyLimit(rows, 3, 0, false)));
            }
        });
    }

    @Test
    public void testOrderSensitiveFunctionsRunInScanOrder() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final Utf8StringSink u8 = new Utf8StringSink();

            final Rnd rnd1 = new Rnd(42, 7);
            final StringBuilder e1 = new StringBuilder("a\ta_int\tb\tc\n");
            for (int r = 0; r < snap.rowCount; r++) {
                final int a = rnd1.nextInt();
                final long b = rnd1.nextLong();
                final String c = rndVarchar(rnd1, 1, 8, 1, u8);
                e1.append(a == Numbers.INT_NULL ? "null" : a).append('\t')
                        .append(snap.cell("a_int", r)).append('\t')
                        .append(b == Numbers.LONG_NULL ? "null" : b).append('\t')
                        .append(c == null ? "" : c).append('\n');
            }
            final Rnd rnd2 = new Rnd(42, 7);
            final StringBuilder e2 = new StringBuilder("a_int\tts\n");
            for (int r = 0; r < snap.rowCount; r++) {
                if (rnd2.nextDouble() > 0.5) {
                    e2.append(snap.cell("a_int", r)).append('\t').append(snap.cell("ts", r)).append('\n');
                }
            }
            final StringBuilder e3 = new StringBuilder("a_int\ts\n");
            long seq3 = 0;
            for (int r = 0; r < snap.rowCount; r++) {
                final Integer v = snap.intAt("a_int", r);
                if (v != null && v > 0) {
                    e3.append(v).append('\t').append(formatTs(seq3++ * 1_000L)).append('\n');
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatchRandomResult("SELECT rnd_int() a, a_int, rnd_long() b, rnd_varchar(1, 8, 1) c FROM all_types", e1.toString());
                assertBatchRandomResult("SELECT a_int, ts FROM all_types WHERE rnd_double() > 0.5", e2.toString());
                assertBatchRandomResult("SELECT a_int, timestamp_sequence(0, 1_000) s FROM all_types WHERE a_int > 0", e3.toString());
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }

            // all_types (5_000 rows, 10s step, HOUR partitions) has 13 partitions of 360 rows and 1 of 320.
            // With parallel filter enabled and a volatile residual + volatile projection, scanBatchRows takes a whole page frame at once.
            final int[] partSizes = {360, 360, 360, 360, 360, 360, 360, 360, 360, 360, 360, 360, 360, 320};
            final Rnd rnd4 = new Rnd(42, 7);
            final StringBuilder e4 = new StringBuilder("r\n");
            for (int frameRows : partSizes) {
                int kept = 0;
                for (int r = 0; r < frameRows; r++) {
                    if (rnd4.nextDouble() > 0.5) {
                        kept++;
                    }
                }
                for (int k = 0; k < kept; k++) {
                    final int v = rnd4.nextInt();
                    e4.append(v == Numbers.INT_NULL ? "null" : v).append('\n');
                }
            }
            assertBatchRandomResult("SELECT rnd_int() r FROM all_types WHERE rnd_double() > 0.5", e4.toString());

            final Rnd rnd5 = new Rnd(42, 7);
            final StringBuilder e5 = new StringBuilder("a\tr\n");
            for (int r = 0; r < 3_000; r++) {
                final int a = rnd5.nextInt();
                if (a > 0) {
                    final long b = rnd5.nextLong();
                    e5.append(a).append('\t').append(b == Numbers.LONG_NULL ? "null" : b).append('\n');
                }
            }
            assertBatchRandomResult("SELECT a, rnd_long() r FROM (SELECT rnd_int() a, ts FROM all_types LIMIT 3000) WHERE a > 0", e5.toString());

            final Rnd rnd6 = new Rnd(42, 7);
            final StringBuilder e6 = new StringBuilder("rnd_long\ta\n");
            int emitted6 = 0;
            for (int frameRows : partSizes) {
                if (emitted6 >= 3_000) {
                    break;
                }
                int kept = 0;
                for (int r = 0; r < frameRows; r++) {
                    if (rnd6.nextDouble() > 0.5) {
                        kept++;
                    }
                }
                for (int k = 0; k < kept && emitted6 < 3_000; k++) {
                    final long l = rnd6.nextLong();
                    final int a = rnd6.nextInt();
                    e6.append(l == Numbers.LONG_NULL ? "null" : l).append('\t')
                            .append(a == Numbers.INT_NULL ? "null" : a).append('\n');
                    emitted6++;
                }
            }
            assertBatchRandomResult("SELECT rnd_long(), a FROM (SELECT rnd_int() a FROM all_types WHERE rnd_double() > 0.5) LIMIT 3000", e6.toString());

            final Rnd rnd7 = new Rnd(42, 7);
            final StringBuilder e7 = new StringBuilder("a\n");
            for (int r = 0; r < 5_000; r++) {
                if (rnd7.nextDouble() > 0.5) {
                    final long l = rnd7.nextLong();
                    e7.append(l == Numbers.LONG_NULL ? "null" : Long.toString(l)).append('\n');
                }
            }
            assertBatchRandomResult("SELECT rnd_long() a FROM long_sequence(5000, 42, 7) WHERE rnd_double() > 0.5", e7.toString());

            final Rnd rnd8 = new Rnd(42, 7);
            final StringBuilder e8 = new StringBuilder("rnd_long\n");
            for (int partRows : partSizes) {
                for (int off = 0; off < partRows; off += 16) {
                    final int frameRows = Math.min(16, partRows - off);
                    int kept = 0;
                    for (int r = 0; r < frameRows; r++) {
                        if (rnd8.nextDouble() > 0.5) {
                            kept++;
                        }
                    }
                    for (int k = 0; k < kept; k++) {
                        final long l = rnd8.nextLong();
                        e8.append(l == Numbers.LONG_NULL ? "null" : Long.toString(l)).append('\n');
                    }
                }
            }
            sqlExecutionContext.changePageFrameSizes(8, 16);
            try {
                assertBatchRandomResult("SELECT rnd_long() FROM all_types WHERE rnd_double() > 0.5", e8.toString());
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionAggregated() throws Exception {
        assertMemoryLeak(() -> {
            // a projection under an aggregation computes its read columns from left to right for each row that it returns,
            // without unread columns drawing any value
            final String rows = "(SELECT rnd_int() a, rnd_int(0, 3, 0) b, timestamp_sequence(0, 1) s FROM long_sequence(5_000, 42, 7))";
            final String positive = "(SELECT * FROM " + rows + " WHERE a > 0)";
            final String keys = "(SELECT rnd_int(0, 3, 0) b FROM long_sequence(5_000, 42, 7))";

            final Rnd rAll = new Rnd(42, 7);
            final long[] sumAAll = new long[4];
            long totalBAll = 0;
            long totalAAll = 0;
            for (int i = 0; i < 5_000; i++) {
                final int a = rAll.nextInt();
                final int b = rndIntCC(rAll, 0, 3, 0);
                totalBAll += b;
                if (a != Numbers.INT_NULL) {
                    sumAAll[b] += a;
                    totalAAll += a;
                }
            }
            final StringBuilder exp0 = new StringBuilder("b\ttotal\n");
            for (int b = 0; b < 4; b++) {
                exp0.append(b).append('\t').append(sumAAll[b]).append('\n');
            }
            assertBatch("SELECT b, sum(a) total FROM " + rows + " ORDER BY b", exp0.toString(), null);
            assertBatch("SELECT sum(b) sb, sum(a) sa FROM " + rows, "sb\tsa\n" + totalBAll + "\t" + totalAAll + "\n", null);

            final Rnd rPos = new Rnd(42, 7);
            final long[] sumAPos = new long[4];
            final long[] cntPos = new long[4];
            final long[] firstSPos = {-1, -1, -1, -1};
            final long[] lastSPos = {-1, -1, -1, -1};
            long posSeq = 0;
            for (int i = 0; i < 5_000; i++) {
                final int a = rPos.nextInt();
                if (a > 0) {
                    final int b = rndIntCC(rPos, 0, 3, 0);
                    final long s = posSeq++;
                    sumAPos[b] += a;
                    cntPos[b]++;
                    if (firstSPos[b] < 0) {
                        firstSPos[b] = s;
                    }
                    lastSPos[b] = s;
                }
            }
            final StringBuilder exp2 = new StringBuilder("b\ttotal\tf\tl\n");
            final StringBuilder exp3 = new StringBuilder("b\tc\n");
            for (int b = 0; b < 4; b++) {
                exp2.append(b).append('\t').append(sumAPos[b]).append('\t')
                        .append(formatTs(firstSPos[b])).append('\t').append(formatTs(lastSPos[b])).append('\n');
                exp3.append(b).append('\t').append(cntPos[b]).append('\n');
            }
            assertBatch("SELECT b, sum(a) total, first(s) f, last(s) l FROM " + positive + " ORDER BY b", exp2.toString(), null);
            assertBatch("SELECT b, count() c FROM " + positive + " ORDER BY b", exp3.toString(), null);

            final Rnd rPosOnlyA = new Rnd(42, 7);
            long cntOnlyA = 0;
            for (int i = 0; i < 5_000; i++) {
                if (rPosOnlyA.nextInt() > 0) {
                    cntOnlyA++;
                }
            }
            assertBatch("SELECT count() c FROM " + positive, "c\n" + cntOnlyA + "\n", null);
            assertBatch("SELECT count() c FROM " + rows, "c\n5000\n", null);

            final Rnd rLim = new Rnd(42, 7);
            final long[] diffByMod2 = new long[2];
            for (int i = 0; i < 3_900; i++) {
                final int a = rLim.nextInt();
                final int b = rndIntCC(rLim, 0, 3, 0);
                if (a != Numbers.INT_NULL) {
                    diffByMod2[b % 2] += (a - b);
                }
            }
            assertBatch("SELECT b % 2 k, sum(a - b) d FROM (SELECT a, b FROM " + rows + " LIMIT 100, 4_000) ORDER BY k",
                    "k\td\n0\t" + diffByMod2[0] + "\n1\t" + diffByMod2[1] + "\n", null);

            final Rnd rKeys = new Rnd(42, 7);
            final long[] keyCnt = new long[4];
            for (int i = 0; i < 5_000; i++) {
                keyCnt[rndIntCC(rKeys, 0, 3, 0)]++;
            }
            final StringBuilder expRollup = new StringBuilder("b\tc\nnull\t5000\n");
            final StringBuilder expSym = new StringBuilder("k\tc\n");
            for (int b = 0; b < 4; b++) {
                expRollup.append(b).append('\t').append(keyCnt[b]).append('\n');
                expSym.append(b).append('\t').append(keyCnt[b]).append('\n');
            }
            assertBatch("SELECT b, count() c FROM " + keys + " GROUP BY ROLLUP(b) ORDER BY b", expRollup.toString(), null);

            final long[] seqSum = new long[4];
            for (long x = 1; x <= 5_000; x++) {
                seqSum[(int) (x % 4)] += x;
            }
            final StringBuilder expSeq = new StringBuilder("b\ttotal\n");
            for (int b = 0; b < 4; b++) {
                expSeq.append(b).append('\t').append(seqSum[b]).append('\n');
            }
            assertBatch("SELECT b, sum(a) total FROM (SELECT x a, x % 4 b FROM long_sequence(5_000)) ORDER BY b", expSeq.toString(), null);
            assertBatch("SELECT b::symbol k, count() c FROM " + rows + " ORDER BY k", expSym.toString(), null);
            assertBatch("SELECT k, count() c FROM (SELECT b::symbol k FROM " + rows + ") ORDER BY k", expSym.toString(), null);
        });
    }

    @Test
    public void testOrderSensitiveProjectionBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = "(SELECT rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s FROM long_sequence(3_000, 42, 7))";
            assertBatchBindings(
                    "SELECT b, s FROM " + rows + " WHERE a > $1::long",
                    new long[][]{{0}, {1_500_000_000}, {-2_147_483_647}, {2_147_483_647}},
                    b -> {
                        final long bound = b[0];
                        final Rnd rnd = new Rnd(42, 7);
                        final StringBuilder sb = new StringBuilder("b\ts\n");
                        long seq = 0;
                        for (int i = 0; i < 3_000; i++) {
                            final int a = rnd.nextInt();
                            if (a != Numbers.INT_NULL && a > bound) {
                                final int bv = rnd.nextInt();
                                sb.append(bv == Numbers.INT_NULL ? "null" : bv).append('\t').append(formatTs(seq++)).append('\n');
                            }
                        }
                        return sb.toString();
                    },
                    true
            );
            final List<Integer> dummy3000 = new ArrayList<>(3_000);
            for (int i = 0; i < 3_000; i++) {
                dummy3000.add(i);
            }
            assertBatchBindings(
                    "SELECT b - a d, s FROM " + rows + " LIMIT $1, $2",
                    new long[][]{{2_100, 2_110}, {-5, -1}, {0, 3}},
                    b -> {
                        final int kept = applyLimit(dummy3000, b[0], b[1], true).size();
                        final Rnd rnd = new Rnd(42, 7);
                        final StringBuilder sb = new StringBuilder("d\ts\n");
                        for (int i = 0; i < kept; i++) {
                            final int bv = rnd.nextInt();
                            final int av = rnd.nextInt();
                            final int d = (bv == Numbers.INT_NULL || av == Numbers.INT_NULL) ? Numbers.INT_NULL : (bv - av);
                            sb.append(d == Numbers.INT_NULL ? "null" : d).append('\t').append(formatTs(i)).append('\n');
                        }
                        return sb.toString();
                    },
                    true
            );
        });
    }

    @Test
    public void testOrderSensitiveProjectionCancellationAndFaults() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final Rnd expRnd1 = new Rnd(42, 7);
            final StringBuilder exp1 = new StringBuilder("b\ta_int\n");
            long exp2Cnt = 0;
            long exp2Sum = 0;
            for (int r = 0; r < snap.rowCount; r++) {
                final int a = expRnd1.nextInt();
                if (a > 0) {
                    final int b = expRnd1.nextInt();
                    exp1.append(b == Numbers.INT_NULL ? "null" : b).append('\t').append(snap.cell("a_int", r)).append('\n');
                    exp2Cnt++;
                    if (b != Numbers.INT_NULL) {
                        exp2Sum += b;
                    }
                }
            }
            final String[][] cases = {
                    {"SELECT b, a_int FROM (SELECT a_int, rnd_int() a, rnd_int() b FROM all_types) WHERE a > 0 AND test_fault()", exp1.toString()},
                    {"SELECT count() c, sum(b) s FROM (SELECT rnd_int() a, rnd_int() b FROM all_types) WHERE a > 0 AND test_fault()", "c\ts\n" + exp2Cnt + "\t" + exp2Sum + "\n"}
            };
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                for (String[] c : cases) {
                    final String sql = c[0];
                    final String expected = c[1];
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    TestFaultFunctionFactory.armToFailAfterCompiles(0);
                    try {
                        select(sql).close();
                        Assert.fail("expected compile failure");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected compile failure");
                    }
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            cursor.hasNext();
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        if (factory.getMetadata().getColumnCount() == 2 && factory.getMetadata().getColumnName(0).equals("b")) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                breaker.cancel();
                                while (cursor.hasNext()) {
                                }
                                Assert.fail("expected cancellation after the first batch");
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isInterruption());
                            }
                            breaker.reset();
                        }
                        TestFaultFunctionFactory.armToFailAfterInits(0);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("expected init failure");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected init failure");
                        }
                        TestFaultFunctionFactory.disarm();
                        TestFaultFunctionFactory.armToFailAfter(3_000);
                        assertFactoryFails(factory, "test_fault: injected failure");
                        TestFaultFunctionFactory.disarm();
                        rnd.reset(42, 7);
                        assertFactory(expected, factory);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                TestFaultFunctionFactory.disarm();
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionExplain() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = "(SELECT rnd_int() a, rnd_int() b FROM long_sequence(10, 42, 7))";
            assertExplain("SELECT d FROM (SELECT b - a d, a FROM " + rows + ") WHERE a > 0", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Projection          |               |       1 |
                    |* 1 | └─Filter            |               |       1 |
                    |  2 |   └─Projection      |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------
                    
                      0 - columns: [b - a AS d]
                      1 - filter: a > 0
                      2 - columns: [rnd_int() AS a, rnd_int() AS b]
                      3 - count: 10
                          seed: 42, 7
                    
                    Note
                      - operation 2 computes each value when an operation above it first reads it
                    """);
            // one projection draws the values in the order in which the result reads them, b first
            assertExplain("SELECT b, a FROM " + rows, """
                    --------------------------------------------------
                    | Id | Operation       | Table         | Workers |
                    --------------------------------------------------
                    |  0 | Projection      |               |       1 |
                    |  1 | └─Function Scan | long_sequence |       1 |
                    --------------------------------------------------
                    
                      0 - columns: [rnd_int() AS b, rnd_int() AS a]
                      1 - count: 10
                          seed: 42, 7
                    """);
            // the LIMIT skips rows before the projection computes them
            assertExplain("SELECT * FROM " + rows + " LIMIT 3, 6", """
                    ----------------------------------------------------
                    | Id | Operation         | Table         | Workers |
                    ----------------------------------------------------
                    |  0 | Projection        |               |       1 |
                    |  1 | └─Limit           |               |       1 |
                    |  2 |   └─Function Scan | long_sequence |       1 |
                    ----------------------------------------------------
                    
                      0 - columns: [rnd_int() AS a, rnd_int() AS b]
                      1 - limit: 3, 6
                      2 - count: 10
                          seed: 42, 7
                    """);
            assertExplain("SELECT b, sum(a) s FROM (SELECT rnd_int() a, rnd_int(0, 3, 0) b FROM long_sequence(10, 42, 7)) WHERE a > 0", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Group By            |               |       1 |
                    |* 1 | └─Filter            |               |       1 |
                    |  2 |   └─Projection      |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------
                    
                      0 - keys: [b]
                          values: [sum(a) AS s]
                      1 - filter: a > 0
                      2 - columns: [rnd_int() AS a, rnd_int(0, 3, 0) AS b]
                      3 - count: 10
                          seed: 42, 7
                    
                    Note
                      - operation 2 computes each value when an operation above it first reads it
                    """);
            // a projection that is not order-sensitive, and one that nothing but the result reads, compute column by column
            assertExplain("SELECT b - a d FROM (SELECT x a, x * 2 b FROM long_sequence(10)) WHERE a > 3", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Projection          |               |       1 |
                    |  1 | └─Projection        |               |       1 |
                    |* 2 |   └─Filter          |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------
                    
                      0 - columns: [b - a AS d]
                      1 - columns: [x AS a, x * 2 AS b]
                      2 - filter: x > 3
                      3 - count: 10
                    """);
            assertExplain("SELECT rnd_int() a, x FROM long_sequence(10, 42, 7)", """
                    --------------------------------------------------
                    | Id | Operation       | Table         | Workers |
                    --------------------------------------------------
                    |  0 | Projection      |               |       1 |
                    |  1 | └─Function Scan | long_sequence |       1 |
                    --------------------------------------------------
                    
                      0 - columns: [rnd_int() AS a, x]
                      1 - count: 10
                          seed: 42, 7
                    """);
        });
    }

    @Test
    public void testOrderSensitiveProjectionOfEveryType() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = """
                    (SELECT rnd_int() k, rnd_boolean() c1, rnd_byte(-10, 10) c2, rnd_short(-10, 10) c3, rnd_char() c4,
                        rnd_int(-1_000, 1_000, 5) c5, rnd_ipv4('10.0.0.0/8', 5) c6, rnd_float(5) c7, rnd_long(-1_000, 1_000, 5) c8,
                        rnd_date(to_date('2020', 'yyyy'), to_date('2030', 'yyyy'), 5) c9, rnd_double(5) c10, rnd_geohash(5) c11,
                        rnd_geohash(15) c12, rnd_geohash(30) c13, rnd_geohash(60) c14, rnd_decimal(2, 1, 5) c15,
                        rnd_decimal(4, 2, 5) c16, rnd_decimal(9, 3, 5) c17, rnd_decimal(18, 4, 5) c18, rnd_decimal(38, 5, 5) c19,
                        rnd_decimal(76, 6, 5) c20, rnd_long256() c21, rnd_str(1, 8, 5) c22, rnd_varchar(1, 40, 5) c23,
                        rnd_bin(1, 16, 5) c24, rnd_double_array(1, 5) c25, list('p', 'q', 'r')::varchar c26,
                        timestamp_sequence(0, 1_000) c27
                    FROM long_sequence(3_000, 42, 7))""";
            final long subnetAndBroadcast = Numbers.getBroadcastAddress("10.0.0.0/8");
            final int ipLo = (int) (subnetAndBroadcast >> 32);
            final int ipRange = ((int) subnetAndBroadcast) - ipLo + 1;
            final long date2020 = parseTs("2020-01-01") / 1_000L;
            final long date2030 = parseTs("2030-01-01") / 1_000L;
            final String[] listPqr = {"p", "q", "r"};
            final StringSink tmpSink = new StringSink();
            final Utf8StringSink u8Sink = new Utf8StringSink();
            final Decimal128 d128 = new Decimal128();
            final Decimal256 d256 = new Decimal256();
            final Long256Impl l256 = new Long256Impl();
            final String filteredExpected;
            final long expectedSize;
            final String reversedExpected;
            try (DirectArray arr = new DirectArray(configuration)) {
                arr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                @SuppressWarnings("unchecked") final Function<Rnd, String>[] drawers = new Function[28];
                final int[] listPos = {0};
                final long[] tsSeq = {0};
                drawers[0] = rnd -> {
                    final int v = rnd.nextInt();
                    return v == Numbers.INT_NULL ? "null" : Integer.toString(v);
                };
                drawers[1] = rnd -> Boolean.toString(rnd.nextBoolean());
                drawers[2] = rnd -> Byte.toString(rndByteCC(rnd, (byte) -10, (byte) 10));
                drawers[3] = rnd -> Short.toString(rndShortCC(rnd, (short) -10, (short) 10));
                drawers[4] = rnd -> {
                    final char c = rnd.nextChar();
                    return c == 0 ? "" : String.valueOf(c);
                };
                drawers[5] = rnd -> {
                    final int v = rndIntCC(rnd, -1_000, 1_000, 5);
                    return v == Numbers.INT_NULL ? "null" : Integer.toString(v);
                };
                drawers[6] = rnd -> {
                    final int v = rndIPv4CC(rnd, ipLo, ipRange, 5);
                    if (v == Numbers.IPv4_NULL) {
                        return "";
                    }
                    tmpSink.clear();
                    Numbers.intToIPv4Sink(tmpSink, v);
                    return tmpSink.toString();
                };
                drawers[7] = rnd -> {
                    final float f = rndFloatC(rnd, 5);
                    if (!Numbers.isFinite(f)) {
                        return "null";
                    }
                    tmpSink.clear();
                    tmpSink.put(f);
                    return tmpSink.toString();
                };
                drawers[8] = rnd -> {
                    final long v = rndLongCC(rnd, -1_000, 1_000, 5);
                    return v == Numbers.LONG_NULL ? "null" : Long.toString(v);
                };
                drawers[9] = rnd -> formatDate(rndDateCCC(rnd, date2020, date2030, 5));
                drawers[10] = rnd -> {
                    final double d = rndDoubleC(rnd, 5);
                    if (!Numbers.isFinite(d)) {
                        return "null";
                    }
                    tmpSink.clear();
                    tmpSink.put(d);
                    return tmpSink.toString();
                };
                drawers[11] = rnd -> formatGeoHash(rnd.nextGeoHash(5), 5);
                drawers[12] = rnd -> formatGeoHash(rnd.nextGeoHash(15), 15);
                drawers[13] = rnd -> formatGeoHash(rnd.nextGeoHash(30), 30);
                drawers[14] = rnd -> formatGeoHash(rnd.nextGeoHash(60), 60);
                drawers[15] = rnd -> rndDecimalFormatted(rnd, 2, 1, 5, tmpSink, d128, d256);
                drawers[16] = rnd -> rndDecimalFormatted(rnd, 4, 2, 5, tmpSink, d128, d256);
                drawers[17] = rnd -> rndDecimalFormatted(rnd, 9, 3, 5, tmpSink, d128, d256);
                drawers[18] = rnd -> rndDecimalFormatted(rnd, 18, 4, 5, tmpSink, d128, d256);
                drawers[19] = rnd -> rndDecimalFormatted(rnd, 38, 5, 5, tmpSink, d128, d256);
                drawers[20] = rnd -> rndDecimalFormatted(rnd, 76, 6, 5, tmpSink, d128, d256);
                drawers[21] = rnd -> {
                    l256.fromRnd(rnd);
                    tmpSink.clear();
                    Numbers.appendLong256(l256, tmpSink);
                    return tmpSink.toString();
                };
                drawers[22] = rnd -> {
                    final String s = rndStr(rnd, 1, 8, 5);
                    return s == null ? "" : s;
                };
                drawers[23] = rnd -> {
                    final String s = rndVarchar(rnd, 1, 40, 5, u8Sink);
                    return s == null ? "" : s;
                };
                drawers[24] = rnd -> rndBinFormatted(rnd, 1, 16, 5, tmpSink);
                drawers[25] = rnd -> {
                    rnd.nextDoubleArray(1, arr, 5, 16, 0);
                    tmpSink.clear();
                    ArrayTypeDriver.arrayToJson(arr, tmpSink, NoopArrayWriteState.INSTANCE);
                    return tmpSink.toString();
                };
                drawers[26] = rnd -> listPqr[listPos[0]++ % 3];
                drawers[27] = rnd -> formatTs(tsSeq[0]++ * 1_000L);

                final Rnd rndFilt = new Rnd(42, 7);
                final StringBuilder filtSb = new StringBuilder("k");
                for (int c = 1; c <= 27; c++) {
                    filtSb.append("\tc").append(c);
                }
                filtSb.append('\n');
                long keptCount = 0;
                for (int r = 0; r < 3_000; r++) {
                    final int k = rndFilt.nextInt();
                    if (k > 0) {
                        keptCount++;
                        filtSb.append(k);
                        for (int c = 1; c <= 27; c++) {
                            filtSb.append('\t').append(drawers[c].apply(rndFilt));
                        }
                        filtSb.append('\n');
                    }
                }
                filteredExpected = filtSb.toString();
                // cursor.calculateSize() evaluates only the filter predicate k > 0 without reading lazy c1..c27
                final Rnd rndSize = new Rnd(42, 7);
                long filterOnlySize = 0;
                for (int r = 0; r < 3_000; r++) {
                    if (rndSize.nextInt() > 0) {
                        filterOnlySize++;
                    }
                }
                expectedSize = filterOnlySize;

                listPos[0] = 0;
                tsSeq[0] = 0;
                final Rnd rndRev = new Rnd(42, 7);
                final StringBuilder revSb = new StringBuilder();
                for (int c = 27; c >= 1; c--) {
                    if (c < 27) {
                        revSb.append('\t');
                    }
                    revSb.append('c').append(c);
                }
                revSb.append("\tk\n");
                for (int r = 0; r < 3_000; r++) {
                    for (int c = 27; c >= 0; c--) {
                        if (c < 27) {
                            revSb.append('\t');
                        }
                        revSb.append(drawers[c].apply(rndRev));
                    }
                    revSb.append('\n');
                }
                reversedExpected = revSb.toString();
            }

            final String filtered = "SELECT * FROM " + rows + " WHERE k > 0";
            assertBatchRandomResult(filtered, filteredExpected);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(filtered); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final RecordCursor.Counter size = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), size);
                Assert.assertEquals(expectedSize, size.get());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchRandomResult("""
                    SELECT c27, c26, c25, c24, c23, c22, c21, c20, c19, c18, c17, c16, c15, c14, c13, c12, c11, c10,
                        c9, c8, c7, c6, c5, c4, c3, c2, c1, k
                    FROM\s""" + rows, reversedExpected);
        });
    }

    @Test
    public void testOrderSensitiveProjectionOverTable() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String rows = "(SELECT a_int, ts, rnd_int() a, a_symbol, rnd_int() b FROM all_types)";

                final Rnd rnd1 = new Rnd(42, 7);
                final StringBuilder e1 = new StringBuilder("c\ta_symbol\tts\n");
                record SymBInt(@Nullable String sym, int b, String line) {
                }
                final List<SymBInt> rows2 = new ArrayList<>();
                for (int r = 0; r < snap.rowCount; r++) {
                    final int a = rnd1.nextInt();
                    if (a > 0) {
                        final int b = rnd1.nextInt();
                        final String sym = snap.strAt("a_symbol", r);
                        final String bStr = b == Numbers.INT_NULL ? "null" : Integer.toString(b);
                        final String symCell = sym == null ? "" : sym;
                        e1.append(symCell).append(bStr).append('\t').append(symCell).append('\t').append(snap.cell("ts", r)).append('\n');
                        rows2.add(new SymBInt(sym, b, symCell + "\t" + bStr + "\t" + snap.cell("a_int", r)));
                    }
                }
                assertBatchRandomResult("SELECT concat(a_symbol, b) c, a_symbol, ts FROM " + rows + " WHERE a > 0", e1.toString());

                rows2.sort((x, y) -> {
                    final int sc = compareRaw(x.sym, y.sym, ColumnType.SYMBOL, false, null);
                    if (sc != 0) {
                        return sc;
                    }
                    return Integer.compare(x.b, y.b);
                });
                assertBatchRandomResult("SELECT a_symbol, b, a_int FROM " + rows + " WHERE a > 0 ORDER BY a_symbol, b",
                        formatLines("a_symbol\tb\ta_int\n", rows2.stream().map(r -> r.line).toList()));

                final Rnd rnd3 = new Rnd(42, 7);
                final Map<String, long[]> aggBySym = new HashMap<>();
                for (int r = 0; r < snap.rowCount; r++) {
                    final int b = rnd3.nextInt();
                    if (b > 0) {
                        final int a = rnd3.nextInt();
                        final String sym = snap.strAt("a_symbol", r);
                        final long[] acc = aggBySym.computeIfAbsent(sym, ignored -> new long[3]);
                        acc[0]++;
                        if (a != Numbers.INT_NULL) {
                            acc[1] += a;
                            acc[2] = 1;
                        }
                    }
                }
                final List<String> symKeys = new ArrayList<>(aggBySym.keySet());
                symKeys.sort((x, y) -> compareRaw(x, y, ColumnType.SYMBOL, false, null));
                final StringBuilder e3 = new StringBuilder("a_symbol\ts\tc\n");
                for (String sym : symKeys) {
                    final long[] acc = aggBySym.get(sym);
                    e3.append(sym == null ? "" : sym).append('\t')
                            .append(acc[2] == 0 ? "null" : acc[1]).append('\t').append(acc[0]).append('\n');
                }
                assertBatchRandomResult("SELECT a_symbol, sum(a) s, count() c FROM " + rows + " WHERE b > 0 ORDER BY a_symbol", e3.toString());

                final Rnd rnd4 = new Rnd(42, 7);
                final StringBuilder e4 = new StringBuilder("b\ta\ta_symbol\n");
                for (int r = 2_000; r < 2_010; r++) {
                    final int b = rnd4.nextInt();
                    final int a = rnd4.nextInt();
                    e4.append(b == Numbers.INT_NULL ? "null" : b).append('\t')
                            .append(a == Numbers.INT_NULL ? "null" : a).append('\t')
                            .append(snap.cell("a_symbol", r)).append('\n');
                }
                assertBatchRandomResult("SELECT b, a, a_symbol FROM " + rows + " LIMIT 2_000, 2_010", e4.toString());

                final Rnd rnd5 = new Rnd(42, 7);
                final TreeMap<Long, long[]> hourly = new TreeMap<>();
                for (int r = 0; r < snap.rowCount; r++) {
                    final int a = rnd5.nextInt();
                    final long ts = snap.longAt("ts", r);
                    final long bucket = ts - (ts % 3_600_000_000L);
                    final long[] acc = hourly.computeIfAbsent(bucket, ignored -> new long[2]);
                    if (a != Numbers.INT_NULL) {
                        acc[0] += a;
                        acc[1] = 1;
                    }
                }
                final StringBuilder e5 = new StringBuilder("ts\ts\n");
                for (Map.Entry<Long, long[]> entry : hourly.entrySet()) {
                    final long[] acc = entry.getValue();
                    e5.append(formatTs(entry.getKey())).append('\t').append(acc[1] == 0 ? "null" : acc[0]).append('\n');
                }
                assertBatchRandomResult("SELECT ts, sum(a) s FROM " + rows + " SAMPLE BY 1h", e5.toString());

                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String sql : new String[]{
                        "SELECT a_symbol, b FROM " + rows + " WHERE a > 0",
                        "SELECT a_symbol, count() c FROM " + rows + " WHERE a > 0"
                }) {
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable symbols = cursor.newSymbolTable(0);
                        final Record record = cursor.getRecord();
                        long rowCount = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(Chars.toString(record.getSymA(0)), Chars.toString(symbols.valueOf(record.getInt(0))));
                            rowCount++;
                        }
                        Assert.assertTrue(rowCount > 0);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionReadByFilter() throws Exception {
        assertMemoryLeak(() -> {
            // a value is computed only for the rows the filter keeps, unless the filter reads it
            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s, list('p', 'q', 'r')::varchar l FROM long_sequence(5_000, 42, 7))";
            final String[] pqr = {"p", "q", "r"};

            final Rnd rSingle = new Rnd(42, 7);
            long singlePosRows = 0;
            for (int x = 1; x <= 5_000; x++) {
                if (rSingle.nextInt() > 0) {
                    singlePosRows++;
                }
            }
            final Rnd rOrFilter = new Rnd(42, 7);
            long orFilterRows = 0;
            for (int x = 1; x <= 5_000; x++) {
                if (rOrFilter.nextInt() > 0 || rOrFilter.nextInt() > 0) {
                    orFilterRows++;
                }
            }

            final Rnd r0 = new Rnd(42, 7);
            final StringBuilder e0 = new StringBuilder("x\ta\tb\ts\tl\n");
            final StringBuilder e7 = new StringBuilder("x\ta\tb\ts\tl\n");
            long seq0 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int a = r0.nextInt();
                if (a > 0) {
                    final int b = r0.nextInt();
                    final long s = seq0++;
                    final String line = x + "\t" + a + "\t" + (b == Numbers.INT_NULL ? "null" : b) + "\t" + formatTs(s) + "\t" + pqr[(int) (s % 3)] + "\n";
                    e0.append(line);
                    if (s < 3) {
                        e7.append(line);
                    }
                }
            }
            assertBatchVolatileFilterResult("SELECT * FROM " + rows + " WHERE a > 0", e0.toString(), singlePosRows);

            final Rnd r1 = new Rnd(42, 7);
            final StringBuilder e1 = new StringBuilder("x\ta\tb\ts\tl\n");
            long seq1 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int b = r1.nextInt();
                if (b > 0) {
                    final int a = r1.nextInt();
                    final long s = seq1++;
                    e1.append(x).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\t')
                            .append(b).append('\t').append(formatTs(s)).append('\t').append(pqr[(int) (s % 3)]).append('\n');
                }
            }
            assertBatchVolatileFilterResult("SELECT * FROM " + rows + " WHERE b > 0", e1.toString(), singlePosRows);

            final Rnd r2 = new Rnd(42, 7);
            final StringBuilder e2 = new StringBuilder("x\ts\n");
            final StringBuilder e4 = new StringBuilder("l\tb\n");
            long seq2 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int a = r2.nextInt();
                if (a > 0) {
                    final int b = r2.nextInt();
                    if (b > 0) {
                        final long s = seq2++;
                        e2.append(x).append('\t').append(formatTs(s)).append('\n');
                        e4.append(pqr[(int) (s % 3)]).append('\t').append(b).append('\n');
                    }
                }
            }
            assertBatchVolatileFilterResult("SELECT x, s FROM " + rows + " WHERE a > 0 AND b > 0", e2.toString(), seq2);

            final Rnd r3 = new Rnd(42, 7);
            final StringBuilder e3 = new StringBuilder("x\ta\tb\ts\tl\n");
            long seq3 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int a = r3.nextInt();
                final boolean aPos = a > 0;
                final int b = r3.nextInt();
                if (aPos || b > 0) {
                    final long s = seq3++;
                    e3.append(x).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\t')
                            .append(b == Numbers.INT_NULL ? "null" : b).append('\t').append(formatTs(s)).append('\t').append(pqr[(int) (s % 3)]).append('\n');
                }
            }
            assertBatchVolatileFilterResult("SELECT * FROM " + rows + " WHERE a > 0 OR b > 0", e3.toString(), orFilterRows);
            assertBatchVolatileFilterResult("SELECT l, b FROM (SELECT * FROM " + rows + " WHERE a > 0) WHERE b > 0", e4.toString(), seq2);

            final Rnd r5 = new Rnd(42, 7);
            final StringBuilder e5 = new StringBuilder("d\ts\n");
            final StringBuilder e6 = new StringBuilder("e\tx\n");
            long seq5 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int a = r5.nextInt();
                if (a > 0) {
                    final int b = r5.nextInt();
                    final int d = b == Numbers.INT_NULL ? Numbers.INT_NULL : (b - a);
                    final int e = b == Numbers.INT_NULL ? Numbers.INT_NULL : (b + 1);
                    e5.append(d == Numbers.INT_NULL ? "null" : d).append('\t').append(formatTs(seq5++)).append('\n');
                    e6.append(e == Numbers.INT_NULL ? "null" : e).append('\t').append(x).append('\n');
                }
            }
            assertBatchVolatileFilterResult("SELECT d, s FROM (SELECT b - a d, a, s FROM " + rows + ") WHERE a > 0", e5.toString(), singlePosRows);
            assertBatchVolatileFilterResult("SELECT b + 1 e, x FROM (SELECT * FROM " + rows + " WHERE a > 0)", e6.toString(), singlePosRows);
            assertBatchVolatileFilterResult("SELECT * FROM " + rows + " WHERE a > 0 LIMIT 3", e7.toString(), 3L);
            assertBatchVolatileFilterResult("SELECT * FROM " + rows + " WHERE a > 3_000_000_000", "x\ta\tb\ts\tl\n", 0L);
        });
    }

    @Test
    public void testOrderSensitiveProjectionReadByProjection() throws Exception {
        assertMemoryLeak(() -> {
            // GeoHashQueryTest's repro: make_geohash() reads lon first, before lat
            final Rnd rGeo = new Rnd(42, 7);
            final StringBuilder eGeo = new StringBuilder("h\n");
            for (int i = 0; i < 5_000; i++) {
                final double lon = rGeo.nextDouble() * 360.0 - 180.0;
                final double lat = rGeo.nextDouble() * 180.0 - 90.0;
                long h;
                try {
                    h = GeoHashes.fromCoordinatesDeg(lat, lon, 40);
                } catch (NumericException e) {
                    h = GeoHashes.NULL;
                }
                eGeo.append(formatGeoHash(h, 40)).append('\n');
            }
            assertBatch("SELECT make_geohash(lon, lat, 40) h FROM (SELECT rnd_double() * 180.0 - 90.0 lat, rnd_double() * 360.0 - 180.0 lon FROM long_sequence(5_000, 42, 7))",
                    eGeo.toString(), null);

            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, rnd_int() c FROM long_sequence(5_000, 42, 7))";
            final Rnd r0 = new Rnd(42, 7);
            final StringBuilder e0 = new StringBuilder("b\ta\n");
            final StringBuilder e1 = new StringBuilder("d\tx\n");
            final StringBuilder e2 = new StringBuilder("d\tb\n");
            for (int x = 1; x <= 5_000; x++) {
                final int first = r0.nextInt();
                final int second = r0.nextInt();
                e0.append(first == Numbers.INT_NULL ? "null" : first).append('\t').append(second == Numbers.INT_NULL ? "null" : second).append('\n');
                final int diff = (first == Numbers.INT_NULL || second == Numbers.INT_NULL) ? Numbers.INT_NULL : (first - second);
                e1.append(diff == Numbers.INT_NULL ? "null" : diff).append('\t').append(x).append('\n');
                final int dbl = first == Numbers.INT_NULL ? Numbers.INT_NULL : (first + first);
                e2.append(dbl == Numbers.INT_NULL ? "null" : dbl).append('\t').append(second == Numbers.INT_NULL ? "null" : second).append('\n');
            }
            assertBatch("SELECT b, a FROM " + rows, e0.toString(), null);
            assertBatch("SELECT b - a d, x FROM " + rows, e1.toString(), null);
            assertBatch("SELECT a + a d, b FROM " + rows, e2.toString(), null);

            final Rnd r3 = new Rnd(42, 7);
            final StringBuilder e3 = new StringBuilder("d\n");
            for (int x = 1; x <= 5_000; x++) {
                final int a = r3.nextInt();
                final int branch = r3.nextInt();
                e3.append(branch == Numbers.INT_NULL ? "null" : branch).append('\n');
            }
            assertBatch("SELECT CASE WHEN a > 0 THEN b ELSE c END d FROM " + rows, e3.toString(), null);

            final Rnd r4 = new Rnd(42, 7);
            final StringBuilder e4 = new StringBuilder("d\n");
            for (int x = 1; x <= 5_000; x++) {
                final int a = r4.nextInt();
                final int m = a == Numbers.INT_NULL ? Numbers.INT_NULL : (a % 3);
                final int d = (m == 0 || m == Numbers.INT_NULL) ? r4.nextInt() : m;
                e4.append(d == Numbers.INT_NULL ? "null" : d).append('\n');
            }
            assertBatch("SELECT coalesce(nullif(a % 3, 0), b) d FROM " + rows, e4.toString(), null);

            final Rnd r5 = new Rnd(42, 7);
            final StringBuilder e5 = new StringBuilder("d\tc\n");
            for (int x = 1; x <= 5_000; x++) {
                final int a = r5.nextInt();
                final boolean d = a > 0 && r5.nextInt() > 0;
                final int c = r5.nextInt();
                e5.append(d).append('\t').append(c == Numbers.INT_NULL ? "null" : c).append('\n');
            }
            assertBatch("SELECT a > 0 AND b > 0 d, c FROM " + rows, e5.toString(), null);

            final Rnd r6 = new Rnd(42, 7);
            final StringBuilder e6 = new StringBuilder("c\te\n");
            for (int x = 1; x <= 5_000; x++) {
                final int c = r6.nextInt();
                final int b = r6.nextInt();
                final int a = r6.nextInt();
                final int d = (b == Numbers.INT_NULL || a == Numbers.INT_NULL) ? Numbers.INT_NULL : (b - a);
                final int e = d == Numbers.INT_NULL ? Numbers.INT_NULL : (d + 1);
                e6.append(c == Numbers.INT_NULL ? "null" : c).append('\t').append(e == Numbers.INT_NULL ? "null" : e).append('\n');
            }
            assertBatch("SELECT c, d + 1 e FROM (SELECT b - a d, c FROM " + rows + ")", e6.toString(), null);

            final Rnd r7 = new Rnd(42, 7);
            final Utf8StringSink u8 = new Utf8StringSink();
            final StringBuilder e7 = new StringBuilder("d\n");
            for (int x = 1; x <= 5_000; x++) {
                final String t = rndVarchar(r7, 1, 4, 1, u8);
                final String s = rndStr(r7, 1, 4, 1);
                e7.append(t == null ? "" : t).append(s == null ? "" : s).append('\n');
            }
            assertBatch("SELECT concat(t, s) d FROM (SELECT rnd_str(1, 4, 1) s, rnd_varchar(1, 4, 1) t FROM long_sequence(5_000, 42, 7))",
                    e7.toString(), null);

            final Rnd r8 = new Rnd(42, 7);
            final StringBuilder e8 = new StringBuilder("s\n");
            for (int x = 1; x <= 5_000; x++) {
                final int b = r8.nextInt();
                e8.append(b == Numbers.INT_NULL ? "" : b).append('\n');
            }
            assertBatch("SELECT b::symbol s FROM " + rows, e8.toString(), null);
        });
    }

    @Test
    public void testOrderSensitiveProjectionUnderLimit() throws Exception {
        assertMemoryLeak(() -> {
            // a LIMIT skips dropped rows without computing them
            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s FROM long_sequence(5_000, 42, 7))";
            final List<Integer> allX = new ArrayList<>(5_000);
            for (int x = 1; x <= 5_000; x++) {
                allX.add(x);
            }
            for (String limit : new String[]{"3", "2_100, 2_110", "-3", "-2_100, -2_090", "4_990, 6_000", "0"}) {
                final List<Integer> kept = applyLimitSql(allX, limit);
                final Rnd r1 = new Rnd(42, 7);
                final StringBuilder e1 = new StringBuilder("x\ta\tb\ts\n");
                final StringBuilder e2 = new StringBuilder("d\ts\n");
                for (int i = 0, n = kept.size(); i < n; i++) {
                    final int first = r1.nextInt();
                    final int second = r1.nextInt();
                    final String ts = formatTs(i);
                    e1.append(kept.get(i)).append('\t')
                            .append(first == Numbers.INT_NULL ? "null" : first).append('\t')
                            .append(second == Numbers.INT_NULL ? "null" : second).append('\t').append(ts).append('\n');
                    final int diff = (first == Numbers.INT_NULL || second == Numbers.INT_NULL) ? Numbers.INT_NULL : (first - second);
                    e2.append(diff == Numbers.INT_NULL ? "null" : diff).append('\t').append(ts).append('\n');
                }
                final Rnd r3 = new Rnd(42, 7);
                final StringBuilder e3 = new StringBuilder("a\tx\n");
                for (int i = 0, n = kept.size(); i < n; i++) {
                    final int a = r3.nextInt();
                    e3.append(a == Numbers.INT_NULL ? "null" : a).append('\t').append(kept.get(i)).append('\n');
                }
                assertBatch("SELECT * FROM " + rows + " LIMIT " + limit, e1.toString(), null);
                assertBatch("SELECT b - a d, s FROM " + rows + " LIMIT " + limit, e2.toString(), null);
                assertBatch("SELECT rnd_int() a, x FROM long_sequence(5_000, 42, 7) LIMIT " + limit, e3.toString(), null);
            }
        });
    }

    @Test
    public void testOrderedNumericGroupsKeepValuesAfterLateWideKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 131_072);
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 16);
        runParallel(4, (engine, compiler, context) -> {
            // The input first fills even keys, then adds the interleaved odd keys before it leaves the range.
            engine.execute("""
                    CREATE TABLE compact_groups AS (
                        SELECT (CASE WHEN x <= 300000 THEN 2 * (x * 7919 % 70001)
                                     WHEN x = 500001 THEN 1700000000 WHEN x = 500002 THEN NULL
                                     ELSE x * 7919 % 140002 END)::INT k,
                               CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 1.0E16
                                          WHEN 2 THEN -1.0E16 ELSE x * 0.125 END d, (x % 10)::DECIMAL(4, 0) n,
                               (x*100)::TIMESTAMP ts
                        FROM long_sequence(650123)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, sum(d), count(*), sum(n) FROM compact_groups";
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            // [0]=count, [1]=sum(n), [2]=bigUnits(+1 for 1e16, -1 for -1e16), [3]=eighthsSum, [4]=absBigCount, [5]=hasD
            final Map<Integer, long[]> groups = new HashMap<>(200_000);
            for (long x = 1; x <= 650_123; x++) {
                final Integer k;
                if (x <= 300_000) {
                    k = (int) (2 * ((x * 7_919L) % 70_001L));
                } else if (x == 500_001) {
                    k = 1_700_000_000;
                } else if (x == 500_002) {
                    k = null;
                } else {
                    k = (int) ((x * 7_919L) % 140_002L);
                }
                final long[] acc = groups.computeIfAbsent(k, ignored -> new long[6]);
                acc[0]++;
                acc[1] += x % 10;
                final int rem = (int) (x % 5);
                if (rem == 1) {
                    acc[2]++;
                    acc[4]++;
                    acc[5] = 1;
                } else if (rem == 2) {
                    acc[2]--;
                    acc[4]++;
                    acc[5] = 1;
                } else if (rem != 0) {
                    acc[3] += x;
                    acc[5] = 1;
                }
            }
            final StringSink expectedSink = new StringSink();
            expectedSink.put("k\tsum\tcount\tsum1\tsum2\n");
            for (Map.Entry<Integer, long[]> entry : groups.entrySet()) {
                final Integer k = entry.getKey();
                final long[] acc = entry.getValue();
                if (k == null) {
                    expectedSink.put("null");
                } else {
                    expectedSink.put(k);
                }
                expectedSink.put('\t');
                if (acc[5] == 0) {
                    expectedSink.put("null");
                } else {
                    expectedSink.put(acc[2] * 1.0E16 + acc[3] * 0.125);
                }
                expectedSink.put('\t').put(acc[0]).put('\t').put(acc[1]).put('\t');
                if (acc[5] == 0) {
                    expectedSink.put("null");
                } else {
                    expectedSink.put(acc[4] * 1.0E16 + acc[3] * 0.125);
                }
                expectedSink.put('\n');
            }
            final String expected = expectedSink.toString();
            // the header and the groups
            Assert.assertEquals(1 + 140_004, expected.lines().count());
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory grouped = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int open = 0; open < 2; open++) {
                    assertNumericGroups(sql, expected, printFactoryRows(grouped, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSetLanePlanningFailuresFreeWhatTheyBuilt() throws Exception {
        // a generation that fails at any event it passes while it plans the lanes of a set operation under an
        // aggregate, in the drivers of its branches' scans or behind a fan-out over function or table scans, fails the compilation with that error
        // and leaves nothing open; the plan then compiles and returns the expected rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String left = "SELECT x % 37 % 5 g, x % 37 k FROM long_sequence(20_000)";
            final String right = "SELECT x % 13 % 5 g, x % 13 k FROM long_sequence(10_000)";
            final long[] uCnt = new long[5], uSum = new long[5];
            for (int v = 0; v < 37; v++) {
                uCnt[v % 5]++;
                uSum[v % 5] += v;
            }
            final StringBuilder q1 = new StringBuilder("g\tn\ts\n");
            for (int g = 0; g < 5; g++) {
                q1.append(g).append('\t').append(uCnt[g]).append('\t').append(uSum[g]).append('\n');
            }
            final long[] iCnt = new long[5], iSum = new long[5];
            for (int v = 0; v < 13; v++) {
                iCnt[v % 5]++;
                iSum[v % 5] += v;
            }
            final StringBuilder q2 = new StringBuilder("g\tn\ts\n");
            for (int g = 0; g < 5; g++) {
                q2.append(g).append('\t').append(iCnt[g]).append('\t').append(iSum[g]).append('\n');
            }
            final long[] tuCnt = new long[3], tuSum = new long[3];
            for (int k = 0; k < 7; k++) {
                tuCnt[k % 3]++;
                tuSum[k % 3] += k;
            }
            final StringBuilder q3 = new StringBuilder("g\tn\ts\n");
            for (int g = 0; g < 3; g++) {
                q3.append(g).append('\t').append(tuCnt[g]).append('\t').append(tuSum[g]).append('\n');
            }
            final long[] allCnt = new long[7], allSum = new long[7];
            for (int x = 6; x <= 5_000; x++) {
                allCnt[x % 7]++;
                allSum[x % 7] += x;
            }
            for (int x = 1; x <= 3_000; x++) {
                allCnt[x % 5]++;
                allSum[x % 5] += x;
            }
            final StringBuilder q4 = new StringBuilder("k\tn\ts\n");
            for (int k = 0; k < 7; k++) {
                q4.append(k).append('\t').append(allCnt[k]).append('\t').append(allSum[k]).append('\n');
            }
            final String q5 = "k\tn\n5\t1\n6\t1\n";
            assertBatchPlanningFailuresFreeWhatTheyBuilt(engine, compiler, context, new String[][]{
                    {"SELECT g, count() n, sum(k) s FROM (" + left + " UNION " + right + ") GROUP BY g ORDER BY g", q1.toString()},
                    {"SELECT g, count() n, sum(k) s FROM (" + left + " INTERSECT " + right + ") GROUP BY g ORDER BY g", q2.toString()},
                    // the fan-out over the filtered scans of computed branches
                    {"SELECT g, count() n, sum(k) s FROM (SELECT k % 3 g, k FROM t WHERE id > 5 UNION SELECT k % 3 g, k FROM u WHERE id > 2) GROUP BY g ORDER BY g", q3.toString()},
                    {"SELECT k, count() n, sum(id) s FROM (SELECT id, k FROM t WHERE id > 5 UNION ALL SELECT id, k FROM u) GROUP BY k ORDER BY k", q4.toString()},
                    {"SELECT k, count() n FROM (SELECT k FROM t EXCEPT SELECT k FROM u) GROUP BY k ORDER BY k", q5}
            });
        });
    }

    @Test
    public void testSetLaneUnionBranchScanReadsAheadOfItsTurn() throws Exception {
        // the lanes in the scan drivers of the branches of a UNION ALL under an aggregate aggregate the rows they read,
        // so the scan of the second branch starts with the first branch's and reads ahead of its turn: the driver that
        // evaluates t's first row holds until a driver evaluated a row of u, which only overlapping scans let happen
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x + 1_000_000 id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final long[] counts = new long[7];
            final long[] sums = new long[7];
            for (long x = 1; x <= 20_000; x++) {
                final int k = (int) (x % 7);
                counts[k] += 2;
                sums[k] += x + (x + 1_000_000L);
            }
            final StringBuilder expSb = new StringBuilder("k\tn\ts\n");
            for (int k = 0; k < 7; k++) {
                expSb.append(k).append('\t').append(counts[k]).append('\t').append(sums[k]).append('\n');
            }
            final String expected = expSb.toString();
            final CountDownLatch uRead = new CountDownLatch(1);
            final AtomicBoolean isHeld = new AtomicBoolean();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            registerRowObserver(engine, "hold_t", id -> {
                if (id == 1 && isHeld.compareAndSet(false, true)) {
                    awaitGuarded(uRead, isGuardFired);
                }
                return id;
            });
            registerRowObserver(engine, "see_u", id -> {
                uRead.countDown();
                return id;
            });
            final String sql = "SELECT k, count() n, sum(id) s FROM (SELECT id, k FROM t WHERE hold_t(id) > 0"
                    + " UNION ALL SELECT id, k FROM u WHERE see_u(id) > 0) GROUP BY k ORDER BY k";
            try {
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Partial Group By", 4));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Table Scan", 4));
                final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                Assert.assertTrue("no driver evaluated t's first row", isHeld.get());
                Assert.assertFalse("the scan of u did not read ahead of its turn", isGuardFired.get());
                TestUtils.assertEquals(expected, actual);
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("hold_t");
                engine.getFunctionFactoryCache().getFactories().remove("see_u");
            }
        });
    }

    @Test
    public void testSetOperationBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x % 9)::int k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT (x % 6)::long k, timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(80)) TIMESTAMP(ts) PARTITION BY DAY");
            final long baseTs = parseTs("2024-01-01");
            final long[] lK = new long[100];
            final long[] lTs = new long[100];
            for (int x = 1; x <= 100; x++) {
                lK[x - 1] = x % 9;
                lTs[x - 1] = baseTs + (x - 1L) * 600_000_000L;
            }
            final long[] rK = new long[80];
            final long[] rTs = new long[80];
            for (int x = 1; x <= 80; x++) {
                rK[x - 1] = x % 6;
                rTs[x - 1] = baseTs + (x - 1L) * 900_000_000L;
            }
            final long nul = Numbers.LONG_NULL;
            final long[][] values = {{nul, nul}, {0, 3}, {2, 5}, {7, 0}, {-1, 10}, {3, 3}, {9, 9}, {Integer.MIN_VALUE + 1, Long.MAX_VALUE}, {Integer.MAX_VALUE, Long.MIN_VALUE + 1}};
            for (String operation : new String[]{"UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"}) {
                final boolean ordered = operation.endsWith("ALL");
                assertBatchBindings(
                        "SELECT k FROM l WHERE k > $1 " + operation + " SELECT k FROM r WHERE k < $2",
                        values,
                        b -> {
                            final List<SetRow> left = new ArrayList<>();
                            if (b[0] != Numbers.LONG_NULL) {
                                for (long k : lK) {
                                    if (k > b[0]) {
                                        left.add(new SetRow(k, Long.toString(k)));
                                    }
                                }
                            }
                            final List<SetRow> right = new ArrayList<>();
                            if (b[1] != Numbers.LONG_NULL) {
                                for (long k : rK) {
                                    if (k < b[1]) {
                                        right.add(new SetRow(k, Long.toString(k)));
                                    }
                                }
                            }
                            return formatSetRows("k\n", evalSetOp(left, right, operation));
                        },
                        ordered
                );
            }
            assertBatchBindings(
                    "SELECT k, ts FROM l WHERE k > $1 UNION ALL SELECT k, ts FROM r WHERE k < $2 ORDER BY ts",
                    values,
                    b -> {
                        final List<TsRow> left = new ArrayList<>();
                        if (b[0] != Numbers.LONG_NULL) {
                            for (int i = 0; i < lK.length; i++) {
                                if (lK[i] > b[0]) {
                                    left.add(new TsRow(lTs[i], lK[i] + "\t" + formatTs(lTs[i])));
                                }
                            }
                        }
                        final List<TsRow> right = new ArrayList<>();
                        if (b[1] != Numbers.LONG_NULL) {
                            for (int i = 0; i < rK.length; i++) {
                                if (rK[i] < b[1]) {
                                    right.add(new TsRow(rTs[i], rK[i] + "\t" + formatTs(rTs[i])));
                                }
                            }
                        }
                        return formatLines("k\tts\n", mergeByTs(List.of(left, right), false).stream().map(r -> r.line).toList());
                    },
                    true
            );
            final List<String> unionK = List.of("0", "1", "2", "3", "4", "5", "6", "7", "8");
            assertBatchBindings(
                    "SELECT * FROM (SELECT k FROM l UNION SELECT k FROM r) ORDER BY k LIMIT $1, $2",
                    new long[][]{{0, 3}, {2, 5}, {-3, -1}, {1, nul}},
                    b -> formatLines("k\n", applyLimit(unionK, b[0], b[1], true)),
                    true
            );
        });
    }

    @Test
    public void testSetOperationCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> all = snap.allRowIndices();
            final List<Integer> boolRows = snap.filterIndices(r -> snap.boolAt("a_boolean", r));
            final int[] longVarcharCols = snap.cols("a_long", "a_varchar");
            final String exp0 = formatSetRows("a_long\ta_varchar\n",
                    evalSetOp(snap.toSetRows(all, longVarcharCols), snap.toSetRows(boolRows, longVarcharCols), "EXCEPT"));
            final List<SetRow> vcInt = new ArrayList<>(snap.rowCount);
            final List<SetRow> vcLong = new ArrayList<>(snap.rowCount);
            for (int r = 0; r < snap.rowCount; r++) {
                final byte[] vc = snap.utf8At("a_varchar", r);
                final String vcCell = snap.cell("a_varchar", r);
                final Integer iv = snap.intAt("a_int", r);
                final Long il = iv == null ? null : iv.longValue();
                vcInt.add(new SetRow(TupleKey.of(vc, il), vcCell + "\t" + snap.cell("a_int", r)));
                vcLong.add(new SetRow(TupleKey.of(vc, snap.longAt("a_long", r)), vcCell + "\t" + snap.cell("a_long", r)));
            }
            final String exp1 = formatSetRows("a_varchar\ta_int\n", evalSetOp(vcInt, vcLong, "UNION"));
            final int[] symIntTsCols = snap.cols("a_symbol", "a_int", "ts");
            final StringBuilder exp2 = new StringBuilder("a_symbol\ta_int\tts\n");
            for (int r = 0; r < snap.rowCount; r++) {
                final String line = snap.rowLine(r, symIntTsCols);
                exp2.append(line).append('\n').append(line).append('\n');
            }
            final Object[][] cases = {
                    {"SELECT a_long, a_varchar FROM all_types EXCEPT SELECT a_long, a_varchar FROM all_types WHERE a_boolean", exp0, false},
                    {"SELECT a_varchar, a_int FROM all_types UNION SELECT a_varchar, a_long FROM all_types", exp1, false},
                    {"SELECT a_symbol, a_int, ts FROM all_types UNION ALL SELECT a_symbol, a_int, ts FROM all_types ORDER BY ts", exp2.toString(), true}
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final String expected = (String) c[1];
                    final boolean ordered = (boolean) c[2];
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            cursor.hasNext();
                            Assert.fail("expected cancellation before the first row");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected cancellation while emitting");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        if (ordered) {
                            assertFactory(expected, factory);
                        } else {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                            }
                            TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testSetOperationChainsAndContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x % 9)::int k, rnd_symbol('a', 'b', 'c', NULL) s, 'v' || (x % 5) v, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT (x % 6)::int k, rnd_symbol('b', 'c', 'd', NULL) s, 'v' || (x % 7) v, timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT (x % 4 + 2)::int k, rnd_symbol('c', 'e') s, 'v' || (x % 3) v, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableSnapshot l = TableSnapshot.read(engine, sqlExecutionContext, "l");
            final TableSnapshot r = TableSnapshot.read(engine, sqlExecutionContext, "r");
            final TableSnapshot m = TableSnapshot.read(engine, sqlExecutionContext, "m");
            final List<Integer> lAll = l.allRowIndices();
            final List<Integer> rAll = r.allRowIndices();
            final List<Integer> mAll = m.allRowIndices();

            final List<SetRow> lk = l.toSetRows(lAll, l.col("k"));
            final List<SetRow> rk = r.toSetRows(rAll, r.col("k"));
            final List<SetRow> mk = m.toSetRows(mAll, m.col("k"));
            final List<SetRow> lks = l.toSetRows(lAll, l.cols("k", "s"));
            final List<SetRow> rks = r.toSetRows(rAll, r.cols("k", "s"));
            final List<SetRow> mks = m.toSetRows(mAll, m.cols("k", "s"));
            final List<SetRow> lkv = l.toSetRows(lAll, l.cols("k", "v"));
            final List<SetRow> rkv = r.toSetRows(rAll, r.cols("k", "v"));
            final List<SetRow> mkv = m.toSetRows(mAll, m.cols("k", "v"));

            assertBatchUnordered("SELECT k FROM l UNION SELECT k FROM r EXCEPT SELECT k FROM m",
                    formatSetRows("k\n", evalSetOp(evalSetOp(lk, rk, "UNION"), mk, "EXCEPT")));
            assertBatchUnordered("SELECT k FROM l UNION (SELECT k FROM r EXCEPT SELECT k FROM m)",
                    formatSetRows("k\n", evalSetOp(lk, evalSetOp(rk, mk, "EXCEPT"), "UNION")));
            assertBatchUnordered("SELECT k, s FROM l INTERSECT SELECT k, s FROM r UNION ALL SELECT k, s FROM m",
                    formatSetRows("k\ts\n", evalSetOp(evalSetOp(lks, rks, "INTERSECT"), mks, "UNION ALL")));
            assertBatch("(SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM m) INTERSECT ALL (SELECT k, v FROM r UNION ALL SELECT k, v FROM m)",
                    formatSetRows("k\tv\n", evalSetOp(evalSetOp(lkv, mkv, "EXCEPT ALL"), evalSetOp(rkv, mkv, "UNION ALL"), "INTERSECT ALL")), null);
            assertBatchUnordered("SELECT k FROM l EXCEPT (SELECT k FROM r INTERSECT SELECT k FROM m)",
                    formatSetRows("k\n", evalSetOp(lk, evalSetOp(rk, mk, "INTERSECT"), "EXCEPT")));

            final List<SetRow> lExceptRks = evalSetOp(lks, rks, "EXCEPT");
            final List<SetRow> q5 = new ArrayList<>();
            for (SetRow row : lExceptRks) {
                final String[] parts = row.line.split("\t", -1);
                if (Integer.parseInt(parts[0]) > 2 || parts[1].isEmpty()) {
                    q5.add(row);
                }
            }
            assertBatchUnordered("SELECT * FROM (SELECT k, s FROM l EXCEPT SELECT k, s FROM r) WHERE k > 2 OR s IS NULL",
                    formatSetRows("k\ts\n", q5));

            final List<SetRow> lInterRks = evalSetOp(lks, rks, "INTERSECT");
            final List<String> q6 = new ArrayList<>();
            for (SetRow row : lInterRks) {
                final String[] parts = row.line.split("\t", -1);
                q6.add((Integer.parseInt(parts[0]) * 2) + "\t" + parts[1]);
            }
            assertBatchUnordered("SELECT k * 2 k2, s FROM (SELECT k, s FROM l INTERSECT SELECT k, s FROM r)",
                    formatLines("k2\ts\n", q6));

            final List<SetRow> lUnionRkv = evalSetOp(lkv, rkv, "UNION");
            final List<String> q7 = new ArrayList<>(lUnionRkv.stream().map(row -> row.line).toList());
            q7.sort((a, b) -> {
                final String[] pa = a.split("\t", -1);
                final String[] pb = b.split("\t", -1);
                final int vc = pb[1].compareTo(pa[1]);
                return vc != 0 ? vc : Integer.compare(Integer.parseInt(pa[0]), Integer.parseInt(pb[0]));
            });
            assertBatch("SELECT * FROM (SELECT k, v FROM l UNION SELECT k, v FROM r) ORDER BY v DESC, k",
                    formatLines("k\tv\n", q7), null);

            final List<String> q8 = new ArrayList<>(evalSetOp(lkv, rkv, "UNION ALL").stream().map(row -> row.line).toList());
            q8.sort((a, b) -> {
                final String[] pa = a.split("\t", -1);
                final String[] pb = b.split("\t", -1);
                final int vc = pa[1].compareTo(pb[1]);
                return vc != 0 ? vc : Integer.compare(Integer.parseInt(pa[0]), Integer.parseInt(pb[0]));
            });
            assertBatch("SELECT * FROM (SELECT k, v FROM l UNION ALL SELECT k, v FROM r) ORDER BY v, k LIMIT 5",
                    formatLines("k\tv\n", applyLimit(q8, 5, 0, false)), null);

            final List<SetRow> lExceptAllRkv = evalSetOp(lkv, rkv, "EXCEPT ALL");
            assertBatch("SELECT * FROM (SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM r) LIMIT 3",
                    formatSetRows("k\tv\n", applyLimit(lExceptAllRkv, 3, 0, false)), null);
            assertBatch("SELECT * FROM (SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM r) LIMIT -3",
                    formatSetRows("k\tv\n", applyLimit(lExceptAllRkv, -3, 0, false)), null);

            final List<String> q11 = new ArrayList<>(lUnionRkv.stream().map(row -> row.line).toList());
            q11.sort((a, b) -> {
                final String[] pa = a.split("\t", -1);
                final String[] pb = b.split("\t", -1);
                final int kc = Integer.compare(Integer.parseInt(pa[0]), Integer.parseInt(pb[0]));
                return kc != 0 ? kc : pa[1].compareTo(pb[1]);
            });
            assertBatch("SELECT * FROM (SELECT k, v FROM l UNION SELECT k, v FROM r) ORDER BY k, v LIMIT 2, 5",
                    formatLines("k\tv\n", applyLimit(q11, 2, 5, true)), null);

            final List<SetRow> lInterAllRkv = evalSetOp(lkv, rkv, "INTERSECT ALL");
            assertBatch("SELECT * FROM (SELECT k, v FROM l INTERSECT ALL SELECT k, v FROM r) LIMIT -4, -1",
                    formatSetRows("k\tv\n", applyLimit(lInterAllRkv, -4, -1, true)), null);

            final List<SetRow> lExceptAllRk = evalSetOp(lk, rk, "EXCEPT ALL");
            long q13Sum = 0;
            for (SetRow row : lExceptAllRk) {
                q13Sum += Long.parseLong(row.line);
            }
            assertBatch("SELECT count() c, sum(k) s FROM (SELECT k FROM l EXCEPT ALL SELECT k FROM r)",
                    "c\ts\n" + lExceptAllRk.size() + "\t" + q13Sum + "\n", null);

            final List<SetRow> seq12 = new ArrayList<>(12);
            for (long x = 1; x <= 12; x++) {
                seq12.add(new SetRow(TupleKey.of(x), Long.toString(x)));
            }
            final List<SetRow> lkLong = new ArrayList<>(l.rowCount);
            for (int i = 0; i < l.rowCount; i++) {
                final long k = l.intAt("k", i);
                lkLong.add(new SetRow(TupleKey.of(k), Long.toString(k)));
            }
            final List<SetRow> rkLong = new ArrayList<>(r.rowCount);
            for (int i = 0; i < r.rowCount; i++) {
                final long k = r.intAt("k", i);
                rkLong.add(new SetRow(TupleKey.of(k), Long.toString(k)));
            }
            assertBatchUnordered("SELECT x FROM long_sequence(12) EXCEPT SELECT k FROM r",
                    formatSetRows("x\n", evalSetOp(seq12, rkLong, "EXCEPT")));
            assertBatch("SELECT x FROM long_sequence(12) INTERSECT ALL SELECT k FROM l",
                    formatSetRows("x\n", evalSetOp(seq12, lkLong, "INTERSECT ALL")), null);
            assertBatchUnordered("SELECT k FROM l UNION SELECT x FROM long_sequence(12)",
                    formatSetRows("k\n", evalSetOp(lkLong, seq12, "UNION")));

            final List<Integer> lGt1 = l.filterIndices(row -> l.intAt("k", row) > 1);
            assertBatchUnordered("WITH q AS (SELECT k, s FROM l WHERE k > 1) SELECT * FROM q EXCEPT SELECT k, s FROM r",
                    formatSetRows("k\ts\n", evalSetOp(l.toSetRows(lGt1, l.cols("k", "s")), rks, "EXCEPT")));
            assertBatchUnordered("WITH q AS (SELECT k, v FROM l UNION SELECT k, v FROM m) SELECT k, v FROM r INTERSECT SELECT * FROM q",
                    formatSetRows("k\tv\n", evalSetOp(rkv, evalSetOp(lkv, mkv, "UNION"), "INTERSECT")));

            final List<Integer> lInAB = l.filterIndices(row -> {
                final String s = l.strAt("s", row);
                return "a".equals(s) || "b".equals(s);
            });
            final List<Integer> rNeD = r.filterIndices(row -> !"d".equals(r.strAt("s", row)));
            assertBatchUnordered("SELECT k, s FROM l WHERE s IN ('a', 'b') INTERSECT SELECT k, s FROM r WHERE s <> 'd'",
                    formatSetRows("k\ts\n", evalSetOp(l.toSetRows(lInAB, l.cols("k", "s")), r.toSetRows(rNeD, r.cols("k", "s")), "INTERSECT")));

            final long day2Lo = parseTs("2024-01-02");
            final long day2Hi = parseTs("2024-01-03");
            final List<Integer> lDay2 = l.filterIndices(row -> {
                final long ts = l.longAt("ts", row);
                return ts >= day2Lo && ts < day2Hi;
            });
            final List<Integer> rDay2 = r.filterIndices(row -> {
                final long ts = r.longAt("ts", row);
                return ts >= day2Lo && ts < day2Hi;
            });
            assertBatch("SELECT k, ts FROM l WHERE ts IN '2024-01-02' EXCEPT SELECT k, ts FROM r WHERE ts IN '2024-01-02'",
                    formatSetRows("k\tts\n", evalSetOp(l.toSetRows(lDay2, l.cols("k", "ts")), r.toSetRows(rDay2, r.cols("k", "ts")), "EXCEPT")), "ts");

            final List<String> q21 = new ArrayList<>();
            for (int i = 0; i < l.rowCount; i++) {
                if (l.intAt("k", i) == 3) {
                    q21.add(l.cell("s", i) + "\t3");
                }
            }
            for (int i = 0; i < m.rowCount; i++) {
                if (m.intAt("k", i) == 3) {
                    q21.add(m.cell("s", i) + "\t3");
                }
            }
            assertBatch("SELECT s, k FROM (SELECT k, s FROM l UNION ALL SELECT k, s FROM m) WHERE k = 3",
                    formatLines("s\tk\n", q21), null);

            final Map<Integer, Long> lCnt = new HashMap<>();
            for (int i = 0; i < l.rowCount; i++) {
                lCnt.merge(l.intAt("k", i), 1L, Long::sum);
            }
            final Map<Integer, Long> rCnt = new HashMap<>();
            for (int i = 0; i < r.rowCount; i++) {
                rCnt.merge(r.intAt("k", i), 1L, Long::sum);
            }
            final Map<Integer, Long> mCnt = new HashMap<>();
            for (int i = 0; i < m.rowCount; i++) {
                mCnt.merge(m.intAt("k", i), 1L, Long::sum);
            }
            final List<SetRow> lCntRows = lCnt.entrySet().stream()
                    .map(e -> new SetRow(TupleKey.of(e.getKey(), e.getValue()), e.getKey() + "\t" + e.getValue())).toList();
            final List<SetRow> rCntRows = rCnt.entrySet().stream()
                    .map(e -> new SetRow(TupleKey.of(e.getKey(), e.getValue()), e.getKey() + "\t" + e.getValue())).toList();
            final List<SetRow> mCntRows = mCnt.entrySet().stream()
                    .map(e -> new SetRow(TupleKey.of(e.getKey(), e.getValue()), e.getKey() + "\t" + e.getValue())).toList();
            assertBatchUnordered("SELECT k, count() c FROM l UNION SELECT k, count() FROM r",
                    formatSetRows("k\tc\n", evalSetOp(lCntRows, rCntRows, "UNION")));
            assertBatchUnordered("SELECT k, count() c FROM l EXCEPT SELECT k, count() FROM m",
                    formatSetRows("k\tc\n", evalSetOp(lCntRows, mCntRows, "EXCEPT")));

            final Map<Integer, Long> lrCnt = new HashMap<>(lCnt);
            rCnt.forEach((k, v) -> lrCnt.merge(k, v, Long::sum));
            final StringBuilder a2 = new StringBuilder("k\tc\n");
            lrCnt.forEach((k, v) -> a2.append(k).append('\t').append(v).append('\n'));
            assertBatchUnordered("SELECT k, count() c FROM (SELECT k FROM l UNION ALL SELECT k FROM r)", a2.toString());

            final List<SetRow> lsv = l.toSetRows(lAll, l.cols("s", "v"));
            final List<SetRow> rsv = r.toSetRows(rAll, r.cols("s", "v"));
            final List<SetRow> interSv = evalSetOp(lsv, rsv, "INTERSECT ALL");
            final Map<String, Long> svCnt = new HashMap<>();
            final Map<String, String> svMax = new HashMap<>();
            for (SetRow row : interSv) {
                final String[] parts = row.line.split("\t", -1);
                final String sym = parts[0];
                final String val = parts[1];
                svCnt.merge(sym, 1L, Long::sum);
                svMax.merge(sym, val, (oldV, newV) -> newV.compareTo(oldV) > 0 ? newV : oldV);
            }
            final StringBuilder a3 = new StringBuilder("s\tc\tmv\n");
            for (Map.Entry<String, Long> entry : svCnt.entrySet()) {
                a3.append(entry.getKey()).append('\t').append(entry.getValue()).append('\t').append(svMax.get(entry.getKey())).append('\n');
            }
            assertBatchUnordered("SELECT s, count() c, max(v) mv FROM (SELECT s, v FROM l INTERSECT ALL SELECT s, v FROM r)", a3.toString());
        });
    }

    @Test
    public void testSetOperationColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 6)::int a, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x % 4)::int a, timestamp_sequence('2024-01-01', 2_400_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE u ADD COLUMN v VARCHAR");
            execute("ALTER TABLE u ADD COLUMN s SYMBOL");
            execute("INSERT INTO t SELECT (x % 6)::int, timestamp_sequence('2024-01-05', 1_800_000_000), 'v' || (x % 3), rnd_symbol('a', 'b', NULL) FROM long_sequence(100)");
            execute("INSERT INTO u SELECT (x % 4)::int, timestamp_sequence('2024-01-05', 2_400_000_000), 'v' || (x % 2), rnd_symbol('b', 'c') FROM long_sequence(80)");
            final TableSnapshot t = TableSnapshot.read(engine, sqlExecutionContext, "t");
            final TableSnapshot u = TableSnapshot.read(engine, sqlExecutionContext, "u");
            final List<Integer> tAll = t.allRowIndices();
            final List<Integer> uAll = u.allRowIndices();
            final List<SetRow> tAvs = t.toSetRows(tAll, t.cols("a", "v", "s"));
            final List<SetRow> uAvs = u.toSetRows(uAll, u.cols("a", "v", "s"));
            final List<SetRow> tVs = t.toSetRows(tAll, t.cols("v", "s"));
            final List<SetRow> uVs = u.toSetRows(uAll, u.cols("v", "s"));
            final List<SetRow> tAv = t.toSetRows(tAll, t.cols("a", "v"));
            final List<SetRow> uAv = u.toSetRows(uAll, u.cols("a", "v"));
            final List<SetRow> tAs = t.toSetRows(tAll, t.cols("a", "s"));
            final List<SetRow> uAs = u.toSetRows(uAll, u.cols("a", "s"));
            final List<TsRow> tTs = new ArrayList<>(t.rowCount);
            for (int r = 0; r < t.rowCount; r++) {
                tTs.add(new TsRow(t.longAt("ts", r), t.rowLine(r, t.cols("v", "s", "ts"))));
            }
            final List<TsRow> uTs = new ArrayList<>(u.rowCount);
            for (int r = 0; r < u.rowCount; r++) {
                uTs.add(new TsRow(u.longAt("ts", r), u.rowLine(r, u.cols("v", "s", "ts"))));
            }
            final Object[][] cases = {
                    {"SELECT a, v, s FROM t UNION SELECT a, v, s FROM u", formatSetRows("a\tv\ts\n", evalSetOp(tAvs, uAvs, "UNION")), false, null},
                    {"SELECT a, v, s FROM t UNION ALL SELECT a, v, s FROM u", formatSetRows("a\tv\ts\n", evalSetOp(tAvs, uAvs, "UNION ALL")), true, null},
                    {"SELECT v, s FROM t EXCEPT SELECT v, s FROM u", formatSetRows("v\ts\n", evalSetOp(tVs, uVs, "EXCEPT")), false, null},
                    {"SELECT v, s FROM t EXCEPT ALL SELECT v, s FROM u", formatSetRows("v\ts\n", evalSetOp(tVs, uVs, "EXCEPT ALL")), true, null},
                    {"SELECT a, v FROM t INTERSECT SELECT a, v FROM u", formatSetRows("a\tv\n", evalSetOp(tAv, uAv, "INTERSECT")), false, null},
                    {"SELECT a, s FROM t INTERSECT ALL SELECT a, s FROM u", formatSetRows("a\ts\n", evalSetOp(tAs, uAs, "INTERSECT ALL")), true, null},
                    {"SELECT v, s, ts FROM t UNION ALL SELECT v, s, ts FROM u ORDER BY ts",
                            formatLines("v\ts\tts\n", mergeByTs(List.of(tTs, uTs), false).stream().map(r -> r.line).toList()), true, "ts"}
            };
            for (Object[] c : cases) {
                if ((boolean) c[2]) {
                    assertBatch((String) c[0], (String) c[1], (String) c[3]);
                } else {
                    assertBatchUnordered((String) c[0], (String) c[1]);
                }
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-06'");
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("t", 5);
            assertParquetPartitions("u", 2);
            for (Object[] c : cases) {
                if ((boolean) c[2]) {
                    assertBatch((String) c[0], (String) c[1], (String) c[3]);
                } else {
                    assertBatchUnordered((String) c[0], (String) c[1]);
                }
            }
        });
    }

    @Test
    public void testSetOperationColumnTypesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(1_000, "HOUR");
            execute("CREATE TABLE other AS (SELECT * FROM all_types WHERE a_boolean)");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> allIdx = snap.allRowIndices();
            final List<Integer> otherIdx = snap.filterIndices(r -> snap.boolAt("a_boolean", r));
            final int[] allCols = snap.allCols();
            final String[] operations = {"UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"};
            final String[][] pairs = {
                    {"a_byte", "a_short"}, {"a_short", "a_int"}, {"a_int", "a_long"}, {"a_float", "a_double"},
                    {"a_int", "a_double"}, {"a_byte", "a_char"}, {"a_char", "a_string"}, {"a_symbol", "a_string"},
                    {"a_symbol", "a_varchar"}, {"a_string", "a_varchar"}, {"a_geobyte", "a_geoint"},
                    {"a_geolong", "a_varchar"}, {"a_decimal8", "a_decimal64"}, {"a_decimal32", "a_decimal256"},
                    {"a_decimal16", "a_int"}, {"a_decimal128", "a_decimal16::string"}, {"a_date", "ts"}, {"a_date", "a_varchar"},
                    {"a_uuid", "a_string"}, {"a_ipv4", "a_varchar"}, {"a_long256", "a_string"},
                    {"a_boolean", "a_int"}, {"a_array", "a_double"}, {"a_array", "a_varchar"}
            };
            for (String operation : operations) {
                final boolean ordered = operation.endsWith("ALL");
                for (String column : SORT_KEY_COLUMNS) {
                    final int col = snap.col(column);
                    final String expected = formatSetRows(column + "\n",
                            evalSetOp(snap.toSetRows(allIdx, col), snap.toSetRows(otherIdx, col), operation));
                    final String sql = "SELECT " + column + " FROM all_types " + operation + " SELECT " + column + " FROM other";
                    if (ordered) {
                        assertBatch(sql, expected, null);
                    } else {
                        assertBatchUnordered(sql, expected);
                    }
                }
                for (String column : new String[]{"a_binary", "a_array"}) {
                    final int col = snap.col(column);
                    final String expected = formatSetRows(column + "\n",
                            evalSetOp(snap.toSetRows(allIdx, col), snap.toSetRows(otherIdx, col), operation));
                    final String sql = "SELECT " + column + " FROM all_types " + operation + " SELECT " + column + " FROM other";
                    if (ordered) {
                        assertBatch(sql, expected, null);
                    } else {
                        assertBatchUnordered(sql, expected);
                    }
                }
                for (String columns : new String[]{"ts", "*"}) {
                    final int[] cols = columns.equals("*") ? allCols : new int[]{snap.col("ts")};
                    final String expected = formatSetRows(snap.header(cols),
                            evalSetOp(snap.toSetRows(allIdx, cols), snap.toSetRows(otherIdx, cols), operation));
                    final String sql = "SELECT " + columns + " FROM all_types " + operation + " SELECT " + columns + " FROM other";
                    if (operation.startsWith("UNION")) {
                        if (ordered) {
                            assertBatch(sql, expected, null);
                        } else {
                            assertBatchUnordered(sql, expected);
                        }
                    } else {
                        // INTERSECT and EXCEPT keep the timestamp of the left input
                        assertBatch(sql, expected, "ts");
                    }
                }
                for (String[] pair : pairs) {
                    for (int dir = 0; dir < 2; dir++) {
                        final String leftExpr = dir == 0 ? pair[0] : pair[1];
                        final String rightExpr = dir == 0 ? pair[1] : pair[0];
                        final List<Integer> leftIdx = dir == 0 ? allIdx : otherIdx;
                        final List<Integer> rightIdx = dir == 0 ? otherIdx : allIdx;
                        final String sql = dir == 0
                                ? "SELECT " + leftExpr + " FROM all_types " + operation + " SELECT " + rightExpr + " FROM other"
                                : "SELECT " + leftExpr + " FROM other " + operation + " SELECT " + rightExpr + " FROM all_types";
                        final int leftType = leftExpr.endsWith("::string") ? ColumnType.STRING : snap.colType(leftExpr);
                        final int rightType = rightExpr.endsWith("::string") ? ColumnType.STRING : snap.colType(rightExpr);
                        final int targetType = SetOperationCasts.getUnionCastType(leftType, rightType);
                        final List<SetRow> leftRows = projectCastedExpr(snap, leftIdx, leftExpr, leftType, targetType);
                        final List<SetRow> rightRows = projectCastedExpr(snap, rightIdx, rightExpr, rightType, targetType);
                        final String header = (leftExpr.endsWith("::string") ? "cast" : leftExpr) + "\n";
                        final String expected = formatSetRows(header, evalSetOp(leftRows, rightRows, operation));
                        if (ordered) {
                            assertBatch(sql, expected, null);
                        } else {
                            assertBatchUnordered(sql, expected);
                        }
                    }
                }
                assertBatchFails("SELECT a_decimal128 FROM all_types " + operation + " SELECT a_string FROM other", "inconvertible value");
            }
        });
    }

    @Test
    public void testSetOperationLargeInputsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big1 AS (SELECT x % 40_000 k, (x % 997)::int m, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE big2 AS (SELECT (x * 3) % 50_000 k, (x % 991)::int m, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01T00:00:05', 7_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final TableSnapshot b1 = TableSnapshot.read(engine, sqlExecutionContext, "big1");
            final TableSnapshot b2 = TableSnapshot.read(engine, sqlExecutionContext, "big2");
            final List<Integer> b1All = b1.allRowIndices();
            final List<Integer> b2All = b2.allRowIndices();
            final List<SetRow> b1K = b1.toSetRows(b1All, b1.col("k"));
            final List<SetRow> b2K = b2.toSetRows(b2All, b2.col("k"));
            final List<SetRow> b1MV = b1.toSetRows(b1All, b1.cols("m", "v"));
            final List<SetRow> b2MV = b2.toSetRows(b2All, b2.cols("m", "v"));
            final List<SetRow> b1KM = b1.toSetRows(b1All, b1.cols("k", "m"));
            final List<SetRow> b2KM = b2.toSetRows(b2All, b2.cols("k", "m"));
            final List<TsRow> b1KVTs = new ArrayList<>(b1.rowCount);
            final List<TsRow> b1KMod3Ts = new ArrayList<>();
            for (int r = 0; r < b1.rowCount; r++) {
                final long ts = b1.longAt("ts", r);
                final long k = b1.longAt("k", r);
                b1KVTs.add(new TsRow(ts, k + "\t" + b1.cell("v", r) + "\t" + b1.cell("ts", r)));
                if (k % 3 == 0) {
                    b1KMod3Ts.add(new TsRow(ts, k + "\t" + b1.cell("ts", r)));
                }
            }
            final List<TsRow> b2KVTs = new ArrayList<>(b2.rowCount);
            final List<TsRow> b2KTs = new ArrayList<>(b2.rowCount);
            for (int r = 0; r < b2.rowCount; r++) {
                final long ts = b2.longAt("ts", r);
                final long k = b2.longAt("k", r);
                b2KVTs.add(new TsRow(ts, k + "\t" + b2.cell("v", r) + "\t" + b2.cell("ts", r)));
                b2KTs.add(new TsRow(ts, k + "\t" + b2.cell("ts", r)));
            }
            final Object[][] cases = {
                    {"SELECT k FROM big1 UNION SELECT k FROM big2", formatSetRows("k\n", evalSetOp(b1K, b2K, "UNION")), false, null},
                    {"SELECT k FROM big1 EXCEPT SELECT k FROM big2", formatSetRows("k\n", evalSetOp(b1K, b2K, "EXCEPT")), false, null},
                    {"SELECT k FROM big1 EXCEPT ALL SELECT k FROM big2", formatSetRows("k\n", evalSetOp(b1K, b2K, "EXCEPT ALL")), true, null},
                    {"SELECT k FROM big1 INTERSECT SELECT k FROM big2", formatSetRows("k\n", evalSetOp(b1K, b2K, "INTERSECT")), false, null},
                    {"SELECT k FROM big2 INTERSECT ALL SELECT k FROM big1", formatSetRows("k\n", evalSetOp(b2K, b1K, "INTERSECT ALL")), true, null},
                    {"SELECT m, v FROM big1 UNION SELECT m, v FROM big2", formatSetRows("m\tv\n", evalSetOp(b1MV, b2MV, "UNION")), false, null},
                    {"SELECT m, v FROM big1 INTERSECT SELECT m, v FROM big2", formatSetRows("m\tv\n", evalSetOp(b1MV, b2MV, "INTERSECT")), false, null},
                    {"SELECT k, m FROM big1 UNION ALL SELECT k, m FROM big2", formatSetRows("k\tm\n", evalSetOp(b1KM, b2KM, "UNION ALL")), true, null},
                    {"SELECT k, v, ts FROM big1 UNION ALL SELECT k, v, ts FROM big2 ORDER BY ts",
                            formatLines("k\tv\tts\n", mergeByTs(List.of(b1KVTs, b2KVTs), false).stream().map(r -> r.line).toList()), true, "ts"},
                    {"SELECT k, ts FROM big2 UNION ALL SELECT k, ts FROM big1 WHERE k % 3 = 0 ORDER BY ts",
                            formatLines("k\tts\n", mergeByTs(List.of(b2KTs, b1KMod3Ts), false).stream().map(r -> r.line).toList()), true, "ts"},
                    {"SELECT count() c, count_distinct(k) d FROM (SELECT k FROM big1 UNION SELECT k FROM big2)", "c\td\n50000\t50000\n", true, null}
            };
            for (Object[] c : cases) {
                if ((boolean) c[2]) {
                    assertBatch((String) c[0], (String) c[1], (String) c[3]);
                } else {
                    assertBatchUnordered((String) c[0], (String) c[1]);
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (Object[] c : cases) {
                    if ((boolean) c[2]) {
                        assertBatch((String) c[0], (String) c[1], (String) c[3]);
                    } else {
                        assertBatchUnordered((String) c[0], (String) c[1]);
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testSetOperationNullsDuplicatesAndEmptyBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'x', 'p', '2024-01-01T00:00:00.000000Z'),
                    (1, 'x', 'p', '2024-01-01T01:00:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T02:00:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T03:00:00.000000Z'),
                    (2, 'y', '', '2024-01-02T00:00:00.000000Z'),
                    (3, 'z', 'q', '2024-01-02T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (4, 'w', 'r', '2024-01-01T00:30:00.000000Z'),
                    (2, 'y', '', '2024-01-01T01:30:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T02:30:00.000000Z'),
                    (2, 'y', '', '2024-01-02T00:30:00.000000Z')
                    """);
            final String header = "k\ts\tv\tn\n";
            final String a1 = "1\tx\tp\tfalse\n";
            final String aNull = "null\t\t\ttrue\n";
            final String a2 = "2\ty\t\tfalse\n";
            final String a3 = "3\tz\tq\tfalse\n";
            final String b4 = "4\tw\tr\tfalse\n";
            final String[][] cases = {
                    {"a", "UNION", "b", a1 + aNull + a2 + a3 + b4},
                    {"a", "UNION ALL", "b", a1 + a1 + aNull + aNull + a2 + a3 + b4 + a2 + aNull + a2},
                    {"a", "EXCEPT", "b", a1 + a3},
                    {"a", "EXCEPT ALL", "b", a1 + a1 + a3},
                    {"a", "INTERSECT", "b", aNull + a2},
                    {"a", "INTERSECT ALL", "b", aNull + aNull + a2},
                    {"b", "UNION", "a", b4 + a2 + aNull + a1 + a3},
                    {"b", "EXCEPT", "a", b4},
                    {"b", "EXCEPT ALL", "a", b4},
                    {"b", "INTERSECT", "a", a2 + aNull},
                    {"b", "INTERSECT ALL", "a", a2 + aNull + a2},
                    {"a", "UNION", "a", a1 + aNull + a2 + a3},
                    {"a", "EXCEPT", "a", ""},
                    {"a", "INTERSECT ALL", "a", a1 + a1 + aNull + aNull + a2 + a3},
                    {"a WHERE k > 10", "UNION", "b", b4 + a2 + aNull},
                    {"a WHERE k > 10", "UNION ALL", "b WHERE k > 10", ""},
                    {"a WHERE k > 10", "EXCEPT", "b", ""},
                    {"a", "EXCEPT", "b WHERE k > 10", a1 + aNull + a2 + a3},
                    {"a", "EXCEPT ALL", "b WHERE k > 10", a1 + a1 + aNull + aNull + a2 + a3},
                    {"a", "INTERSECT", "b WHERE k > 10", ""},
                    {"a", "INTERSECT ALL", "b WHERE k > 10", ""},
                    {"a WHERE k = 3", "INTERSECT ALL", "a", a3},
                    {"a WHERE k = 3", "EXCEPT", "b", a3},
                    {"a WHERE k = 3", "UNION", "a WHERE k = 3", a3}
            };
            for (String[] c : cases) {
                final String sql = "SELECT k, s, v, v IS NULL n FROM (SELECT k, s, v FROM " + c[0] + " " + c[1] + " SELECT k, s, v FROM " + c[2] + ")";
                assertBatch(sql, header + c[3], null);
            }

            // a NULL literal has the type NULL, which the set operation casts to the type of the other branch
            final String literals = "SELECT a, b, b IS NULL n FROM (SELECT 1 a, NULL b FROM long_sequence(2) %s SELECT 2, 'x' FROM long_sequence(1))";
            assertBatch(String.format(literals, "UNION ALL"), "a\tb\tn\n1\t\ttrue\n1\t\ttrue\n2\tx\tfalse\n", null);
            assertBatch(String.format(literals, "UNION"), "a\tb\tn\n1\t\ttrue\n2\tx\tfalse\n", null);
            assertBatch(String.format(literals, "EXCEPT ALL"), "a\tb\tn\n1\t\ttrue\n1\t\ttrue\n", null);
            assertBatch(String.format(literals, "INTERSECT"), "a\tb\tn\n", null);
            assertBatch("SELECT b, b IS NULL n FROM (SELECT 'x' b FROM long_sequence(2) INTERSECT ALL SELECT NULL FROM long_sequence(1) UNION ALL SELECT 'x' FROM long_sequence(1))", "b\tn\nx\tfalse\n", null);
            final String[][] nullCases = {
                    {"SELECT NULL n, x FROM long_sequence(3)", "n\tx\nnull\t1\nnull\t2\nnull\t3\n"},
                    {"SELECT * FROM (SELECT NULL n, x FROM long_sequence(3)) LIMIT -2", "n\tx\nnull\t2\nnull\t3\n"},
                    {"SELECT NULL b FROM long_sequence(2) UNION SELECT NULL FROM long_sequence(2)", "b\nnull\n"},
                    {"SELECT x, NULL b FROM long_sequence(3) INTERSECT ALL SELECT x, NULL FROM long_sequence(2)", "x\tb\n1\tnull\n2\tnull\n"},
                    {"SELECT n, count() c FROM (SELECT NULL n, x FROM long_sequence(3))", "n\tc\nnull\t3\n"}
            };
            for (String[] nc : nullCases) {
                assertBatch(nc[0], nc[1], null);
            }
            for (String sql : new String[]{
                    "SELECT NULL n, x FROM long_sequence(3) ORDER BY n",
                    "SELECT DISTINCT null AS e0, avg(x) AS a0 FROM long_sequence(20) HAVING e0 IS NOT NULL AND count() > 10 ORDER BY e0 LIMIT 23",
                    "SELECT null AS e0, avg(x) AS a0 FROM long_sequence(20) ORDER BY e0",
                    "SELECT count() FROM (SELECT NULL n, x FROM long_sequence(3) ORDER BY n)",
                    "SELECT a.k FROM a LEFT JOIN (SELECT DISTINCT k, NULL n FROM b ORDER BY n) s ON a.k = s.k"
            }) {
                assertBatchFails(sql, "column type is not supported for order by: NULL");
                assertQuery(sql).withQueryEngine(QueryEngine.LEGACY).noLeakCheck()
                        .fails(0, "column type is not supported for order by: NULL");
            }
            assertBatchFails(
                    "SELECT a.k FROM a WHERE EXISTS (SELECT NULL n FROM b WHERE b.k = a.k ORDER BY n LIMIT 1)",
                    "column type is not supported for order by: NULL"
            );
        });
    }

    @Test
    public void testSetOperationOverEmptyLeft() throws Exception {
        // the rows of an INTERSECT or EXCEPT come from its left input, so the batch engine reads none of the right input
        // where the left one is empty, whose errors then fail no query
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_left (x LONG)");
            execute("CREATE TABLE right_rows AS (SELECT x FROM long_sequence(10))");
            for (String operation : new String[]{"INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"}) {
                final String sql = "SELECT x FROM empty_left " + operation + " SELECT x FROM right_rows WHERE test_fault()";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestFaultFunctionFactory.armToFailAfter(3);
                    assertFactory("x\n", factory);
                    Assert.assertEquals(0, TestFaultFunctionFactory.faultsTriggered());
                } finally {
                    TestFaultFunctionFactory.disarm();
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE empty_probe (x LONG)", context);
            engine.execute("CREATE TABLE built_rows AS (SELECT x FROM long_sequence(10_000))", context);
            for (String operation : new String[]{"INTERSECT", "EXCEPT"}) {
                final String sql = "SELECT count() FROM (SELECT x FROM empty_probe " + operation + " SELECT x FROM built_rows WHERE test_fault())";
                final QueryEngine previousEngine2 = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    TestFaultFunctionFactory.armToFailAfter(3);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(0, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(0, TestFaultFunctionFactory.faultsTriggered());
                } finally {
                    TestFaultFunctionFactory.disarm();
                    context.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testSetOperationPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, s SYMBOL, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, s SYMBOL, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT k FROM l UNION SELECT k FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Group By       |       |       1 |
                    |  1 | └─Union All    |       |       1 |
                    |  2 |   ├─Table Scan | l     |       1 |
                    |  3 |   └─Table Scan | r     |       1 |
                    -----------------------------------------
                    
                      0 - keys: [k]
                          values: []
                    """);
            assertExplain("SELECT k FROM l UNION ALL SELECT k FROM r", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Union All    |       |       1 |
                    |  1 | ├─Table Scan | l     |       1 |
                    |  2 | └─Table Scan | r     |       1 |
                    ---------------------------------------
                    """);
            assertExplain("SELECT k FROM l EXCEPT SELECT k FROM r", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Group By         |       |       1 |
                    |* 1 | └─Hash Anti Join |       |       1 |
                    |  2 |   ├─Table Scan   | l     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | r     |       1 |
                    -------------------------------------------
                    
                      0 - keys: [k]
                          values: []
                      1 - condition: k = right.k
                    
                    Note
                      - operation 3 keeps the keys of its rows
                    """);
            assertExplain("SELECT k FROM l EXCEPT ALL SELECT g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Anti Join |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Hash Build   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------
                    
                      0 - condition: k = right.g
                      1 - columns: [k::LONG AS k]
                    
                    Note
                      - operation 3 keeps the keys of its rows
                    """);
            assertExplain("SELECT k, ts FROM l INTERSECT SELECT k, ts FROM r", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Distinct         |       |       1 |
                    |* 1 | └─Hash Semi Join |       |       1 |
                    |  2 |   ├─Table Scan   | l     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | r     |       1 |
                    -------------------------------------------
                    
                      1 - condition: k = right.k AND ts = right.ts
                    
                    Note
                      - operation 3 keeps the keys of its rows
                      - output ordered by ts
                    """);
            assertExplain("SELECT k FROM l INTERSECT ALL SELECT k FROM r WHERE k > 1", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Semi Join |       |       1 |
                    |  1 | ├─Table Scan   | l     |       1 |
                    |  2 | └─Hash Build   |       |       1 |
                    |* 3 |   └─Table Scan | r     |       1 |
                    -----------------------------------------
                    
                      0 - condition: k = right.k
                      3 - filter: k > 1
                    
                    Note
                      - operation 2 keeps the keys of its rows
                    """);
            assertExplain("SELECT s, k FROM l UNION ALL SELECT s, g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Union All      |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Projection   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------
                    
                      1 - columns: [s::SYMBOL, k::LONG]
                      3 - columns: [s::SYMBOL, g]
                    """);
            assertExplain("SELECT k, ts FROM l UNION ALL SELECT k, ts FROM r ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | l     |       1 |
                    |  2 | └─Table Scan    | r     |       1 |
                    ------------------------------------------
                    
                      0 - order: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT k, ts FROM l UNION ALL (SELECT * FROM ((SELECT x::int k, (x * 600_000_000)::timestamp ts FROM long_sequence(30)) TIMESTAMP(ts)) ORDER BY ts DESC LIMIT 5) ORDER BY ts", """
                    ----------------------------------------------------------
                    | Id | Operation               | Table         | Workers |
                    ----------------------------------------------------------
                    |  0 | Merge Union All         |               |       1 |
                    |  1 | ├─Table Scan            | l             |       1 |
                    |  2 | └─Sort                  |               |       1 |
                    |  3 |   └─Top K               |               |       1 |
                    |  4 |     └─Projection        |               |       1 |
                    |  5 |       └─Projection      |               |       1 |
                    |  6 |         └─Function Scan | long_sequence |       1 |
                    ----------------------------------------------------------
                    
                      0 - order: ts
                      2 - keys: [ts]
                      3 - keys: [ts desc]
                          limit: 5
                      4 - columns: [k, ts]
                      5 - columns: [x::INT AS k, (x * 600000000)::TIMESTAMP AS ts]
                      6 - count: 30
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT ALL) SELECT k FROM l EXCEPT ALL SELECT g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Anti Join |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Hash Build   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------
                    
                      0 - condition: k = right.g
                          output: [k LONG]
                      1 - columns: [k::LONG AS k]
                          output: [k LONG]
                      2 - output: [k INT]
                      3 - output: [g LONG]
                      4 - output: [g LONG]
                    
                    Note
                      - operation 3 keeps the keys of its rows
                    """);
        });
    }

    @Test
    public void testSortBucketsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> allIdx = snap.allRowIndices();
            final int[] allCols = snap.allCols();
            setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 100);
            // a boolean key leaves buckets that split down to the slot word; wider keys span several words
            final Object[][] bucketCases = {
                    {"a_int", new SortSpec[]{SortSpec.asc(snap.col("a_int"))}},
                    {"a_boolean DESC", new SortSpec[]{SortSpec.desc(snap.col("a_boolean"))}},
                    {"a_long, a_uuid DESC", new SortSpec[]{SortSpec.asc(snap.col("a_long")), SortSpec.desc(snap.col("a_uuid"))}},
                    {"a_long256", new SortSpec[]{SortSpec.asc(snap.col("a_long256"))}},
                    {"a_decimal256, a_short", new SortSpec[]{SortSpec.asc(snap.col("a_decimal256")), SortSpec.asc(snap.col("a_short"))}},
                    {"a_symbol, a_string", new SortSpec[]{SortSpec.asc(snap.col("a_symbol")), SortSpec.asc(snap.col("a_string"))}},
                    {"a_varchar DESC", new SortSpec[]{SortSpec.desc(snap.col("a_varchar"))}},
                    {"a_char, a_varchar", new SortSpec[]{SortSpec.asc(snap.col("a_char")), SortSpec.asc(snap.col("a_varchar"))}}
            };
            for (Object[] c : bucketCases) {
                final String keys = (String) c[0];
                final SortSpec[] specs = (SortSpec[]) c[1];
                assertBatch("SELECT * FROM all_types ORDER BY " + keys, snap.formatRows(snap.sortIndices(allIdx, specs), allCols), null);
            }
            // keys equal in their prefix words, which only the native routine compares further
            final int intCol = snap.col("a_int");
            final int longCol = snap.col("a_long");
            final String[] sharedKeys = new String[snap.rowCount];
            for (int r = 0; r < snap.rowCount; r++) {
                sharedKeys[r] = "a long shared key prefix " + snap.cell(intCol, r);
            }
            final List<Integer> sharedSorted = new ArrayList<>(allIdx);
            sharedSorted.sort((a, b) -> {
                final int kc = sharedKeys[a].compareTo(sharedKeys[b]);
                return kc != 0 ? kc : compareRaw(snap.raw(longCol, a), snap.raw(longCol, b), ColumnType.LONG, false, null);
            });
            final StringBuilder sharedExp = new StringBuilder("k\ta_long\n");
            for (int i = 0, n = sharedSorted.size(); i < n; i++) {
                final int r = sharedSorted.get(i);
                sharedExp.append(sharedKeys[r]).append('\t').append(snap.cell(longCol, r)).append('\n');
            }
            assertBatch("SELECT 'a long shared key prefix ' || a_int k, a_long FROM all_types ORDER BY k, a_long", sharedExp.toString(), null);
            assertBatch("SELECT * FROM all_types ORDER BY a_varchar LIMIT 3_000",
                    snap.formatRows(applyLimit(snap.sortIndices(allIdx, SortSpec.asc(snap.col("a_varchar"))), 3_000, 0, false), allCols), null);
            assertBatch("SELECT * FROM all_types ORDER BY a_long LIMIT -3_000",
                    snap.formatRows(applyLimit(snap.sortIndices(allIdx, SortSpec.asc(longCol)), -3_000, 0, false), allCols), null);
        });
    }

    @Test
    public void testSortByEveryKeyTypeMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> allIdx = snap.allRowIndices();
            final int[] allCols = snap.allCols();
            for (String column : SORT_KEY_COLUMNS) {
                final int col = snap.col(column);
                assertBatch("SELECT * FROM all_types ORDER BY " + column,
                        snap.formatRows(snap.sortIndices(allIdx, SortSpec.asc(col)), allCols), null);
                assertBatch("SELECT * FROM all_types ORDER BY " + column + " DESC",
                        snap.formatRows(snap.sortIndices(allIdx, SortSpec.desc(col)), allCols), null);
            }
            assertBatch("SELECT * FROM all_types ORDER BY a_boolean, a_symbol DESC, a_varchar, a_int DESC",
                    snap.formatRows(snap.sortIndices(allIdx,
                            SortSpec.asc(snap.col("a_boolean")),
                            SortSpec.desc(snap.col("a_symbol")),
                            SortSpec.asc(snap.col("a_varchar")),
                            SortSpec.desc(snap.col("a_int"))), allCols), null);
            assertBatch("SELECT * FROM all_types ORDER BY a_geobyte, a_char DESC, a_decimal128, a_ipv4",
                    snap.formatRows(snap.sortIndices(allIdx,
                            SortSpec.asc(snap.col("a_geobyte")),
                            SortSpec.desc(snap.col("a_char")),
                            SortSpec.asc(snap.col("a_decimal128")),
                            SortSpec.asc(snap.col("a_ipv4"))), allCols), null);
            assertBatch("SELECT * FROM all_types ORDER BY a_byte DESC, ts",
                    snap.formatRows(snap.sortIndices(allIdx,
                            SortSpec.desc(snap.col("a_byte")),
                            SortSpec.asc(snap.col("ts"))), allCols), null);
        });
    }

    @Test
    public void testSortCancellation() throws Exception {
        // the test trips each check in turn by its count, to which the owner adds a check each time it waits for a driver
        // that waits for an asynchronous read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 1_000);
            final String sql = "SELECT * FROM all_types ORDER BY a_varchar, a_int";
            final String expected = snap.formatRows(
                    snap.sortIndices(snap.allRowIndices(), SortSpec.asc(snap.col("a_varchar")), SortSpec.asc(snap.col("a_int"))),
                    snap.allCols()
            );
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                long cancelledEmissions = 0;
                boolean isEndCancelled = false;
                // trips at each check in turn: in the scan, in the sort, while it emits and before the end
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
                        // only the last check, before the end is reported, follows the last row
                        Assert.assertFalse(isEndCancelled);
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
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testSortColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("CREATE TABLE tops AS (SELECT ts, a_int FROM all_types WHERE ts < '2024-01-01T03') TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE tops ADD COLUMN a_varchar VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN a_string STRING");
            execute("ALTER TABLE tops ADD COLUMN a_symbol SYMBOL");
            execute("ALTER TABLE tops ADD COLUMN a_double DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN a_uuid UUID");
            execute("INSERT INTO tops SELECT ts, a_int, a_varchar, a_string, a_symbol, a_double, a_uuid FROM all_types WHERE ts >= '2024-01-01T03'");
            final TableSnapshot tops = TableSnapshot.read(engine, sqlExecutionContext, "tops");
            final TableSnapshot allTypes = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> topsAll = tops.allRowIndices();
            final int[] topsCols = tops.allCols();
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertParquetPartitions("tops", 4);
            assertBatch("SELECT * FROM tops ORDER BY a_varchar",
                    tops.formatRows(tops.sortIndices(topsAll, SortSpec.asc(tops.col("a_varchar"))), topsCols), null);
            assertBatch("SELECT * FROM tops ORDER BY a_string DESC",
                    tops.formatRows(tops.sortIndices(topsAll, SortSpec.desc(tops.col("a_string"))), topsCols), null);
            assertBatch("SELECT * FROM tops ORDER BY a_symbol, a_int",
                    tops.formatRows(tops.sortIndices(topsAll, SortSpec.asc(tops.col("a_symbol")), SortSpec.asc(tops.col("a_int"))), topsCols), null);
            assertBatch("SELECT * FROM tops ORDER BY a_double DESC",
                    tops.formatRows(tops.sortIndices(topsAll, SortSpec.desc(tops.col("a_double"))), topsCols), null);
            assertBatch("SELECT * FROM tops ORDER BY a_uuid",
                    tops.formatRows(tops.sortIndices(topsAll, SortSpec.asc(tops.col("a_uuid"))), topsCols), null);
            assertBatch("SELECT * FROM tops ORDER BY a_varchar, a_double LIMIT 50",
                    tops.formatRows(applyLimit(tops.sortIndices(topsAll, SortSpec.asc(tops.col("a_varchar")), SortSpec.asc(tops.col("a_double"))), 50, 0, false), topsCols), null);

            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            final List<Integer> atAll = allTypes.allRowIndices();
            final int[] projCols = allTypes.cols("a_int", "a_varchar", "a_string", "a_symbol", "a_long256", "a_decimal64", "a_binary", "a_array");
            final String projPrefix = "SELECT a_int, a_varchar, a_string, a_symbol, a_long256, a_decimal64, a_binary, a_array FROM all_types ORDER BY ";
            assertBatch(projPrefix + "a_varchar",
                    allTypes.formatRows(allTypes.sortIndices(atAll, SortSpec.asc(allTypes.col("a_varchar"))), projCols), null);
            assertBatch(projPrefix + "a_string DESC",
                    allTypes.formatRows(allTypes.sortIndices(atAll, SortSpec.desc(allTypes.col("a_string"))), projCols), null);
            assertBatch(projPrefix + "a_symbol, a_long256",
                    allTypes.formatRows(allTypes.sortIndices(atAll, SortSpec.asc(allTypes.col("a_symbol")), SortSpec.asc(allTypes.col("a_long256"))), projCols), null);
            assertBatch(projPrefix + "a_decimal64",
                    allTypes.formatRows(allTypes.sortIndices(atAll, SortSpec.asc(allTypes.col("a_decimal64"))), projCols), null);
            assertBatch(projPrefix + "a_varchar DESC LIMIT 20",
                    allTypes.formatRows(applyLimit(allTypes.sortIndices(atAll, SortSpec.desc(allTypes.col("a_varchar"))), 20, 0, false), projCols), null);
        });
    }

    @Test
    public void testSortElidedByScanOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 3),
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-03T00:00:00.000000Z', NULL)
                    """);
            assertBatch(
                    "SELECT * FROM t ORDER BY ts",
                    """
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t3
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-03T00:00:00.000000Z\tnull
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM t ORDER BY ts, a",
                    """
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T00:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-03T00:00:00.000000Z\tnull
                            """,
                    "ts"
            );
            assertExplain("SELECT * FROM t ORDER BY ts", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Table Scan | t     |       1 |
                    -------------------------------------
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testSortEmptyTableSingleRowAndNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            for (String suffix : new String[]{"", " LIMIT 3", " LIMIT -3", " LIMIT 1, 3"}) {
                assertBatch("SELECT a, v FROM t ORDER BY v DESC, a" + suffix, "a\tv\n", null);
            }
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 7, 'x')");
            for (String suffix : new String[]{"", " LIMIT 3", " LIMIT -3"}) {
                assertBatch("SELECT a, v FROM t ORDER BY v DESC, a" + suffix, "a\tv\n7\tx\n", null);
            }
            assertBatch("SELECT a, v FROM t ORDER BY a LIMIT 1, 3", "a\tv\n", null);
            assertBatch("SELECT a, v FROM t ORDER BY a LIMIT 0", "a\tv\n", null);
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T01:00:00.000000Z', NULL, NULL),
                    ('2024-01-01T02:00:00.000000Z', NULL, NULL),
                    ('2024-01-02T00:00:00.000000Z', NULL, NULL)
                    """);
            // NULL keys only: the order of the input
            assertBatch(
                    "SELECT ts, a, v FROM t WHERE a IS NULL ORDER BY a DESC, v",
                    """
                            ts\ta\tv
                            2024-01-01T01:00:00.000000Z\tnull\t
                            2024-01-01T02:00:00.000000Z\tnull\t
                            2024-01-02T00:00:00.000000Z\tnull\t
                            """,
                    null
            );
            assertBatch(
                    "SELECT ts, a, v FROM t WHERE a IS NULL ORDER BY v LIMIT -2",
                    """
                            ts\ta\tv
                            2024-01-01T02:00:00.000000Z\tnull\t
                            2024-01-02T00:00:00.000000Z\tnull\t
                            """,
                    null
            );
        });
    }

    @Test
    public void testSortKeepsRecordColumns() throws Exception {
        // the rows of a cursor call in a SELECT list are one RECORD column, which a sort keeps as any other
        final String[] inputs = {
                "SELECT x, k, pg_catalog.pg_class() r FROM a",
                // the readers of these rows compute them
                "SELECT x + 1 x, k, pg_catalog.pg_class() r FROM a LIMIT 3_000"
        };
        record RecRow(long x, long k, String line) {
        }
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT x, x * 7_919 % 1_000 k FROM long_sequence(5_000))", context);
                final List<int[]> pgRows = new ArrayList<>();
                pgRows.add(new int[]{PGOids.PG_CLASS_OID, PGOids.PG_CATALOG_OID});
                final ObjHashSet<TableToken> tableBucket = new ObjHashSet<>();
                engine.getTableTokens(tableBucket, false);
                for (int ti = 0, tn = tableBucket.size(); ti < tn; ti++) {
                    final TableToken token = tableBucket.get(ti);
                    if (context.getSecurityContext().isTableVisible(token)) {
                        pgRows.add(new int[]{token.getTableId(), PGOids.PG_PUBLIC_OID});
                    }
                }
                final List<RecRow> fullRows = new ArrayList<>(5_000 * pgRows.size());
                final List<RecRow> limRows = new ArrayList<>(3_000);
                for (long x = 1; x <= 5_000; x++) {
                    final long k = (x * 7_919L) % 1_000L;
                    for (int[] pg : pgRows) {
                        fullRows.add(new RecRow(x, k, x + "\t" + k + "\t" + pg[0] + "\t" + pg[1]));
                        if (limRows.size() < 3_000) {
                            limRows.add(new RecRow(x + 1, k, (x + 1) + "\t" + k + "\t" + pg[0] + "\t" + pg[1]));
                        }
                    }
                }
                final List<List<RecRow>> inputData = List.of(fullRows, limRows);
                final Comparator<RecRow> byK = Comparator.comparingLong(r -> r.k);
                final Comparator<RecRow> byKDescX = Comparator.comparingLong((RecRow r) -> r.k).reversed().thenComparingLong(r -> r.x);
                final Comparator<RecRow> byKDesc = Comparator.comparingLong((RecRow r) -> r.k).reversed();
                final Comparator<RecRow> byKX = Comparator.comparingLong((RecRow r) -> r.k).thenComparingLong(r -> r.x);
                final Object[][] orders = {
                        {"k", byK, null},
                        {"k DESC, x", byKDescX, null},
                        {"k LIMIT 7", byK, "7"},
                        {"k DESC LIMIT -7", byKDesc, "-7"},
                        {"k, x LIMIT 1_000, 2_900", byKX, "1_000, 2_900"}
                };
                for (int inIdx = 0; inIdx < inputs.length; inIdx++) {
                    final String input = inputs[inIdx];
                    final List<RecRow> base = inputData.get(inIdx);
                    for (Object[] ord : orders) {
                        final String order = (String) ord[0];
                        @SuppressWarnings("unchecked") final Comparator<RecRow> cmp = (Comparator<RecRow>) ord[1];
                        final String lim = (String) ord[2];
                        final String sql = "SELECT x, k, (r).oid n, (r).relnamespace m FROM (SELECT * FROM (" + input + ") ORDER BY " + order + ")";
                        if (workers > 1) {
                            TestUtils.assertContains(sql, explainBatch(compiler, context, sql), order.contains("LIMIT") ? "Top K" : "Partial Sort");
                        }
                        final List<RecRow> sorted = new ArrayList<>(base);
                        sorted.sort(cmp);
                        final List<RecRow> out = lim == null ? sorted : applyLimitSql(sorted, lim);
                        final StringBuilder exp = new StringBuilder("x\tk\tn\tm\n");
                        for (int i = 0, n = out.size(); i < n; i++) {
                            exp.append(out.get(i).line).append('\n');
                        }
                        TestUtils.assertEquals(sql, exp.toString(), printRows(compiler, context, sql, QueryEngine.BATCH));
                    }
                }
                engine.execute("DROP TABLE a", context);
            });
        }
    }

    @Test
    public void testSortKeepsTextArrayColumns() throws Exception {
        // a sort keeps the text[] of a function as any other column, on one driver and on 4
        final String rows = "SELECT i % 3_000 k, support_text_array(i) a, ts FROM pt";
        record TextArrRow(@Nullable Integer k, long ts, String line) {
        }
        final List<TextArrRow> fullRows = new ArrayList<>(9_000);
        final List<TextArrRow> limRows = new ArrayList<>(5_000);
        final List<TextArrRow> latestRows = new ArrayList<>(2_250);
        for (long x = 1; x <= 9_000; x++) {
            final long ts = (x - 1) * 1_000_000L;
            final Integer i = (x % 4 == 0) ? null : (int) x;
            final Integer k = i == null ? null : (i % 3_000);
            final String a = i == null ? "" : "{" + i + ",b}";
            final int n = i == null ? TableUtils.NULL_LEN : a.length();
            final TextArrRow row = new TextArrRow(k, ts, (k == null ? "null" : k) + "\t" + n + "\t" + a + "\t" + formatTs(ts));
            fullRows.add(row);
            if (x <= 5_000) {
                limRows.add(row);
            }
            if (i != null && i < 3_000) {
                latestRows.add(row);
            }
        }
        final String[] inputs = {rows, rows + " LIMIT 5_000", rows + " WHERE i < 3_000 LATEST ON ts PARTITION BY i"};
        final List<List<TextArrRow>> inputData = List.of(fullRows, limRows, latestRows);
        final Comparator<TextArrRow> byKAsc = (a, b) -> compareRaw(a.k, b.k, ColumnType.INT, false, null);
        final Comparator<TextArrRow> byKDesc = (a, b) -> compareRaw(a.k, b.k, ColumnType.INT, true, null);
        final Comparator<TextArrRow> byKTs = byKAsc.thenComparingLong(r -> r.ts);
        final Object[][] orders = {
                {"k", byKAsc, null},
                {"k DESC", byKDesc, null},
                {"k LIMIT 7", byKAsc, "7"},
                {"k LIMIT -7", byKAsc, "-7"},
                {"k, ts LIMIT 1_000, 2_100", byKTs, "1_000, 2_100"}
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE pt AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE x::INT END i, timestamp_sequence(0, 1_000_000) ts"
                        + " FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    for (int inIdx = 0; inIdx < inputs.length; inIdx++) {
                        final String input = inputs[inIdx];
                        final List<TextArrRow> base = inputData.get(inIdx);
                        for (Object[] ord : orders) {
                            final String order = (String) ord[0];
                            @SuppressWarnings("unchecked") final Comparator<TextArrRow> cmp = (Comparator<TextArrRow>) ord[1];
                            final String lim = (String) ord[2];
                            final String sql = "SELECT k, support_text_length(a) n, a, ts FROM (SELECT * FROM (" + input + ") ORDER BY " + order + ")";
                            final List<TextArrRow> sorted = new ArrayList<>(base);
                            sorted.sort(cmp);
                            final List<TextArrRow> out = lim == null ? sorted : applyLimitSql(sorted, lim);
                            final StringBuilder exp = new StringBuilder("k\tn\ta\tts\n");
                            for (int idx = 0, sz = out.size(); idx < sz; idx++) {
                                exp.append(out.get(idx).line).append('\n');
                            }
                            TestUtils.assertEquals(sql, exp.toString(), printRows(compiler, context, sql, QueryEngine.BATCH));
                        }
                    }
                } finally {
                    unregisterSupportSourceFunctions(engine);
                }
                engine.execute("DROP TABLE pt", context);
            });
        }
    }

    @Test
    public void testSortKeysEqualInPrefixMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (v VARCHAR, s STRING, sym SYMBOL, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                    ('shared prefix of many bytes, then b', 'shared prefix of many bytes, then b', 'shared prefix of many bytes, then b', 1, '2024-01-01T00:00:00.000000Z'),
                    ('shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 2, '2024-01-01T01:00:00.000000Z'),
                    ('shared prefix of many bytes', 'shared prefix of many bytes', 'shared prefix of many bytes', 3, '2024-01-01T02:00:00.000000Z'),
                    ('shared prefix of many bytes, then é', 'shared prefix of many bytes, then é', 'shared prefix of many bytes, then é', 4, '2024-01-01T03:00:00.000000Z'),
                    (NULL, NULL, NULL, 5, '2024-01-01T04:00:00.000000Z'),
                    ('shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 6, '2024-01-02T00:00:00.000000Z'),
                    ('', '', '', 7, '2024-01-02T01:00:00.000000Z'),
                    ('shared prefix of many bytes, then 😀', 'shared prefix of many bytes, then 😀', 'shared prefix of many bytes, then 😀', 8, '2024-01-02T02:00:00.000000Z'),
                    ('shared', 'shared', 'shared', 9, '2024-01-02T03:00:00.000000Z'),
                    (NULL, NULL, NULL, 10, '2024-01-02T04:00:00.000000Z')
                    """);
            final TableSnapshot p = TableSnapshot.read(engine, sqlExecutionContext, "p");
            final List<Integer> all = p.allRowIndices();
            final int[] allCols = p.allCols();
            // NULL first, then the empty value, and UTF-8 bytes or UTF-16 code units in order; equal keys in input order
            for (String key : new String[]{"v", "s", "sym"}) {
                assertBatch(
                        "SELECT i FROM p ORDER BY " + key,
                        "i\n5\n10\n7\n9\n3\n2\n6\n1\n4\n8\n",
                        null
                );
                assertBatch(
                        "SELECT i FROM p ORDER BY " + key + " DESC",
                        "i\n8\n4\n1\n2\n6\n3\n9\n7\n5\n10\n",
                        null
                );
                assertBatch("SELECT i FROM p ORDER BY " + key + " LIMIT 7", "i\n5\n10\n7\n9\n3\n2\n6\n", null);
                assertBatch("SELECT i FROM p ORDER BY " + key + " LIMIT -4", "i\n6\n1\n4\n8\n", null);
            }
            assertBatch("SELECT * FROM p ORDER BY v, i DESC",
                    p.formatRows(p.sortIndices(all, SortSpec.asc(p.col("v")), SortSpec.desc(p.col("i"))), allCols), null);
            final List<Integer> modV = new ArrayList<>(all);
            modV.sort((a, b) -> {
                final int mc = Integer.compare(p.intAt("i", a) % 2, p.intAt("i", b) % 2);
                return mc != 0 ? mc : compareRaw(p.raw("v", a), p.raw("v", b), ColumnType.VARCHAR, true, null);
            });
            assertBatch("SELECT * FROM p ORDER BY i % 2, v DESC", p.formatRows(modV, allCols), null);
            assertBatch("SELECT * FROM p ORDER BY s DESC, sym",
                    p.formatRows(p.sortIndices(all, SortSpec.desc(p.col("s")), SortSpec.asc(p.col("sym"))), allCols), null);
            assertBatch("SELECT * FROM p ORDER BY sym, v LIMIT 5",
                    p.formatRows(applyLimit(p.sortIndices(all, SortSpec.asc(p.col("sym")), SortSpec.asc(p.col("v"))), 5, 0, false), allCols), null);
            assertBatch("SELECT * FROM p ORDER BY v, s LIMIT -5",
                    p.formatRows(applyLimit(p.sortIndices(all, SortSpec.asc(p.col("v")), SortSpec.asc(p.col("s"))), -5, 0, false), allCols), null);
        });
    }

    @Test
    public void testSortNullOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (i INT, l LONG, d DOUBLE, f FLOAT, v VARCHAR, s SYMBOL, u UUID, ip IPv4, g GEOHASH(4c), id INT)");
            execute("""
                    INSERT INTO n VALUES
                    (1, 1, 1.5, 1.5, 'b', 'b', '00000000-0000-0000-0000-000000000002', '10.0.0.2', #s00c, 1),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2),
                    (-1, -1, -1.5, -1.5, '', 'a', '00000000-0000-0000-0000-000000000001', '10.0.0.1', #s00b, 3),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 4)
                    """);
            final TableSnapshot n = TableSnapshot.read(engine, sqlExecutionContext, "n");
            final int[] allCols = n.allCols();
            final String expAsc = n.formatRows(List.of(1, 3, 2, 0), allCols);
            final String expDesc = n.formatRows(List.of(0, 2, 1, 3), allCols);
            final String expNullsLast = n.formatRows(List.of(2, 0, 1, 3), allCols);
            final String expDescNullsFirst = n.formatRows(List.of(1, 3, 0, 2), allCols);
            // NULL is the smallest value for every type, including floating-point NaN
            for (String key : new String[]{"i", "l", "d", "f", "v", "s", "u", "ip", "g"}) {
                assertBatch("SELECT id FROM n ORDER BY " + key, "id\n2\n4\n3\n1\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " DESC", "id\n1\n3\n2\n4\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " NULLS LAST", "id\n3\n1\n2\n4\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " DESC NULLS FIRST", "id\n2\n4\n1\n3\n", null);
                assertBatch("SELECT * FROM n ORDER BY " + key, expAsc, null);
                assertBatch("SELECT * FROM n ORDER BY " + key + " DESC", expDesc, null);
                assertBatch("SELECT * FROM n ORDER BY " + key + " NULLS LAST", expNullsLast, null);
                assertBatch("SELECT * FROM n ORDER BY " + key + " DESC NULLS FIRST", expDescNullsFirst, null);
            }
        });
    }

    @Test
    public void testSortOverFilterAndProjectionMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> allIdx = snap.allRowIndices();
            final int[] allCols = snap.allCols();
            final int intCol = snap.col("a_int");
            final int vcCol = snap.col("a_varchar");

            final List<Integer> q1Rows = snap.filterIndices(r -> snap.boolAt("a_boolean", r));
            final Integer[] plusOne = new Integer[snap.rowCount];
            for (int r = 0; r < snap.rowCount; r++) {
                final Integer v = snap.intAt("a_int", r);
                if (v != null) {
                    final int s = v + 1;
                    plusOne[r] = s == Numbers.INT_NULL ? null : s;
                }
            }
            q1Rows.sort((a, b) -> {
                final int bc = compareRaw(plusOne[a], plusOne[b], ColumnType.INT, true, null);
                return bc != 0 ? bc : compareRaw(snap.raw(vcCol, a), snap.raw(vcCol, b), ColumnType.VARCHAR, false, null);
            });
            final StringBuilder q1Exp = new StringBuilder("b\ta_varchar\n");
            for (int i = 0, n = q1Rows.size(); i < n; i++) {
                final int r = q1Rows.get(i);
                q1Exp.append(plusOne[r] == null ? "null" : plusOne[r]).append('\t').append(snap.cell(vcCol, r)).append('\n');
            }
            assertBatch("SELECT a_int + 1 AS b, a_varchar FROM all_types WHERE a_boolean ORDER BY b DESC, a_varchar", q1Exp.toString(), null);

            assertBatch("SELECT a_symbol, a_long, a_varchar FROM all_types ORDER BY 2, 1 DESC",
                    snap.formatRows(snap.sortIndices(allIdx, SortSpec.asc(snap.col("a_long")), SortSpec.desc(snap.col("a_symbol"))),
                            snap.cols("a_symbol", "a_long", "a_varchar")), null);

            assertBatch("SELECT a_varchar, ts FROM all_types ORDER BY a_int, a_short DESC",
                    snap.formatRows(snap.sortIndices(allIdx, SortSpec.asc(intCol), SortSpec.desc(snap.col("a_short"))),
                            snap.cols("a_varchar", "ts")), null);

            final List<Integer> q4Rows = snap.filterIndices(r -> {
                final Integer v = snap.intAt("a_int", r);
                return v != null && v > 0;
            });
            final int longCol = snap.col("a_long");
            q4Rows.sort((a, b) -> {
                int c = Integer.compare(snap.intAt("a_int", a) % 7, snap.intAt("a_int", b) % 7);
                if (c != 0) {
                    return c;
                }
                c = Integer.compare(utf8CharLength(snap.utf8At("a_varchar", b)), utf8CharLength(snap.utf8At("a_varchar", a)));
                if (c != 0) {
                    return c;
                }
                return compareRaw(snap.raw(longCol, a), snap.raw(longCol, b), ColumnType.LONG, false, null);
            });
            assertBatch("SELECT a_varchar, a_long FROM all_types WHERE a_int > 0 ORDER BY a_int % 7, length(a_varchar) DESC, a_long",
                    snap.formatRows(q4Rows, snap.cols("a_varchar", "a_long")), null);

            final List<Integer> q5Sorted = snap.sortIndices(allIdx, SortSpec.asc(snap.col("a_symbol")), SortSpec.asc(vcCol));
            final List<Integer> q5Rows = new ArrayList<>();
            for (int i = 0, n = q5Sorted.size(); i < n; i++) {
                final int r = q5Sorted.get(i);
                final Integer v = snap.intAt("a_int", r);
                if (v != null && v > 100) {
                    q5Rows.add(r);
                }
            }
            assertBatch("SELECT * FROM (SELECT a_int, a_symbol, a_varchar FROM all_types ORDER BY a_symbol, a_varchar) WHERE a_int > 100",
                    snap.formatRows(q5Rows, snap.cols("a_int", "a_symbol", "a_varchar")), null);

            final List<Integer> q6Top = applyLimit(
                    snap.sortIndices(allIdx, SortSpec.desc(intCol), SortSpec.asc(snap.col("a_symbol"))), 1_000, 0, false);
            final StringBuilder q6Exp = new StringBuilder("a_symbol\tc\n");
            final int symCol = snap.col("a_symbol");
            for (int i = 0, n = q6Top.size(); i < n; i++) {
                final int r = q6Top.get(i);
                if (snap.boolAt("a_boolean", r)) {
                    final Integer v = snap.intAt("a_int", r);
                    final String cStr;
                    if (v == null) {
                        cStr = "null";
                    } else {
                        final int p = v * 2;
                        cStr = p == Numbers.INT_NULL ? "null" : Integer.toString(p);
                    }
                    q6Exp.append(snap.cell(symCol, r)).append('\t').append(cStr).append('\n');
                }
            }
            assertBatch("SELECT a_symbol, a_int * 2 AS c FROM (SELECT * FROM all_types ORDER BY a_int DESC, a_symbol LIMIT 1_000) WHERE a_boolean",
                    q6Exp.toString(), null);

            final List<Integer> q7Filtered = snap.filterIndices(r -> {
                final Long v = snap.longAt("a_long", r);
                return v != null && v > 0;
            });
            final List<Integer> q7Rows = applyLimit(snap.sortIndices(q7Filtered, SortSpec.desc(snap.col("a_string"))), 5, 50, true);
            final StringBuilder q7Exp = new StringBuilder("c\ta_varchar\n");
            for (int i = 0, n = q7Rows.size(); i < n; i++) {
                final int r = q7Rows.get(i);
                final Integer v = snap.intAt("a_int", r);
                final String cStr;
                if (v == null) {
                    cStr = "null";
                } else {
                    final int d = v - 1;
                    cStr = d == Numbers.INT_NULL ? "null" : Integer.toString(d);
                }
                q7Exp.append(cStr).append('\t').append(snap.cell(vcCol, r)).append('\n');
            }
            assertBatch("SELECT a_int - 1 AS c, a_varchar FROM all_types WHERE a_long > 0 ORDER BY a_string DESC LIMIT 5, 50",
                    q7Exp.toString(), null);

            final List<Integer> q8Top = applyLimit(snap.sortIndices(allIdx, SortSpec.asc(vcCol)), 200, 0, false);
            final List<Integer> q8Rows = new ArrayList<>();
            for (int i = 0, n = q8Top.size(); i < n; i++) {
                final int r = q8Top.get(i);
                final Integer v = snap.intAt("a_int", r);
                if (v != null && v < 0) {
                    q8Rows.add(r);
                }
            }
            assertBatch("WITH s AS (SELECT a_int, a_varchar FROM all_types ORDER BY a_varchar LIMIT 200) SELECT a_varchar FROM s WHERE a_int < 0",
                    snap.formatRows(q8Rows, vcCol), null);

            final List<Integer> q9Top = applyLimit(snap.sortIndices(allIdx, SortSpec.asc(intCol)), 300, 0, false);
            final List<Integer> q9Rows = snap.sortIndices(q9Top, SortSpec.desc(symCol), SortSpec.asc(snap.col("a_string")));
            assertBatch("SELECT * FROM (SELECT * FROM all_types ORDER BY a_int LIMIT 300) ORDER BY a_symbol DESC, a_string",
                    snap.formatRows(q9Rows, allCols), null);
        });
    }

    @Test
    public void testSortPayloadFollowsProjectedInputRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sort_rows (txt STRING, id INT, g INT)");
            execute("INSERT INTO sort_rows VALUES ('bad', 2, 1), ('7', 1, 1), ('9', 3, 0)");
            final String order = " FROM sort_rows ORDER BY g DESC, id";
            final String repeatable = "SELECT g, id, txt::INT AS v" + order;
            final String sequence = "SELECT g, id, timestamp_sequence(0, 1)::LONG AS v" + order;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String deferred = "computes the rows the sort below it emits";
                TestUtils.assertContains(explainBatch(compiler, sqlExecutionContext, repeatable), deferred);
                Assert.assertFalse(explainBatch(compiler, sqlExecutionContext, sequence).contains(deferred));
            }
            assertBatch(repeatable + " LIMIT 1", "g\tid\tv\n1\t1\t7\n", null);
            assertBatch(sequence, "g\tid\tv\n1\t1\t1\n1\t2\t0\n0\t3\t2\n", null);
        });
    }

    @Test
    public void testSortPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a, v FROM t WHERE a > 0 ORDER BY v DESC, a", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Sort         |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [v desc, a]
                      1 - filter: a > 0
                          read after filter: v
                    """);
            assertExplain("SELECT a + 1 AS b, v FROM t ORDER BY b LIMIT 3", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Top K          |       |       1 |
                    |  1 | └─Projection   |       |       1 |
                    |  2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - keys: [b]
                          limit: 3
                      1 - columns: [a + 1 AS b, v]
                    """);
            assertExplain("SELECT a, v FROM t ORDER BY a DESC LIMIT 2, 5", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Top K        |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [a desc]
                          limit: 2, 5
                    """);
        });
    }

    @Test
    public void testSortReusesFactoryAfterNewDataAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 2, 'b'), ('2024-01-02T00:00:00.000000Z', 1, 'c')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            try (
                    RecordCursorFactory sort = select("SELECT a, v FROM t ORDER BY v DESC");
                    RecordCursorFactory topK = select("SELECT a, v FROM t ORDER BY a LIMIT $1")
            ) {
                assertFactory("a\tv\n1\tc\n2\tb\n", sort);
                assertFactory("a\tv\n1\tc\n2\tb\n", topK);
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 0, 'a'), ('2024-01-04T00:00:00.000000Z', 3, 'd')");
                assertFactory("a\tv\n3\td\n1\tc\n2\tb\n0\ta\n", sort);
                assertFactory("a\tv\n0\ta\n1\tc\n", topK);
                bindVariableService.setLong(0, -3);
                assertFactory("a\tv\n1\tc\n2\tb\n3\td\n", topK);
                bindVariableService.setLong(0, 0);
                assertFactory("a\tv\n", topK);
            }
        });
    }

    @Test
    public void testSortTextShapesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // texts of any length, in order, in the opposite one, in stretches, few of them, most of them equal, and texts
            // that begin alike: each differs from the rest further on, or all of them only after a long stretch
            execute("""
                    CREATE TABLE t AS (
                        SELECT x,
                            rnd_str(1, 70, 5) random,
                            lpad(x::STRING, 30, '0') sorted,
                            lpad((20_000 - x)::STRING, 30, '0') reversed,
                            lpad((x % 3_000)::STRING, 30, '0') stretches,
                            'https://a.host/path?id=' || x * 7_919 % 50 few,
                            CASE WHEN x % 10 = 0 THEN rnd_str(1, 40, 0) ELSE 'the same' END skewed,
                            rpad('a', (x * 7_919 % 500)::INT * 16 + 1, 'a') || 'b' steps
                        FROM long_sequence(20_000)
                    )
                    """);
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "t");
            final List<Integer> allIdx = snap.allRowIndices();
            final int xCol = snap.col("x");
            for (String column : new String[]{"random", "sorted", "reversed", "stretches", "few", "skewed", "steps"}) {
                final int col = snap.col(column);
                final byte[][] utf8 = new byte[snap.rowCount][];
                for (int r = 0; r < snap.rowCount; r++) {
                    final String s = snap.strAt(column, r);
                    utf8[r] = s == null ? null : s.getBytes(StandardCharsets.UTF_8);
                }
                for (boolean asVarchar : new boolean[]{false, true}) {
                    final String key = asVarchar ? column + "::VARCHAR" : column;
                    final List<Integer> asc = new ArrayList<>(allIdx);
                    asc.sort(asVarchar
                            ? (a, b) -> compareRaw(utf8[a], utf8[b], ColumnType.VARCHAR, false, null)
                            : (a, b) -> compareRaw(snap.raw(col, a), snap.raw(col, b), ColumnType.STRING, false, null));
                    final List<Integer> desc = new ArrayList<>(allIdx);
                    desc.sort(asVarchar
                            ? (a, b) -> compareRaw(utf8[a], utf8[b], ColumnType.VARCHAR, true, null)
                            : (a, b) -> compareRaw(snap.raw(col, a), snap.raw(col, b), ColumnType.STRING, true, null));
                    assertBatch("SELECT x FROM t ORDER BY " + key, snap.formatRows(asc, xCol), null);
                    assertBatch("SELECT x FROM t ORDER BY " + key + " DESC", snap.formatRows(desc, xCol), null);
                    assertBatch("SELECT x FROM t ORDER BY " + key + " LIMIT 100", snap.formatRows(applyLimit(asc, 100, 0, false), xCol), null);
                }
            }
            final List<Integer> longPrefix = new ArrayList<>(20);
            for (int x = 1; x <= 20; x++) {
                longPrefix.add(x);
            }
            longPrefix.sort(Comparator.comparingInt((Integer x) -> x % 3).thenComparingInt(x -> x % 5).thenComparingInt(x -> x));
            final StringBuilder longPrefixExp = new StringBuilder("x\n");
            for (int x : longPrefix) {
                longPrefixExp.append(x).append('\n');
            }
            assertBatch("SELECT x FROM (SELECT x, rpad('a', 1_000_000 + (x % 3)::INT, 'a') || x % 5 k FROM long_sequence(20)) ORDER BY k",
                    longPrefixExp.toString(), null);
        });
    }

    @Test
    public void testSortTiesAfterBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x id, (x % 2)::int k, x::timestamp ts from long_sequence(8)) timestamp(ts)");
            final String backward = " from (select * from t order by ts desc limit 6) order by k";
            assertBatch("select id" + backward, "id\n4\n6\n8\n3\n5\n7\n", null);
            assertBatch("select id" + backward + " limit 2", "id\n4\n6\n", null);
            assertBatch("select id from (select * from t order by ts desc limit 6) order by k + rnd_int(0,7,0) * 0",
                    "id\n8\n6\n4\n7\n5\n3\n", null);
            execute("create table days as (select x id, (x % 2)::int k, (x * 86400000000L)::timestamp ts from long_sequence(8)) timestamp(ts) partition by day");
            assertBatch("select id from (select * from days order by ts desc limit 6) order by k limit 2", "id\n8\n6\n", null);
            execute("create table large as (select x id, (x % 3)::int k, x::timestamp ts from long_sequence(12003)) timestamp(ts)");
            final List<String> largeKeyLines = new ArrayList<>(9_603);
            final List<String> largeIdLines = new ArrayList<>(9_603);
            for (int k = 0; k < 3; k++) {
                for (int id = 1; id <= 12_003; id++) {
                    if (id % 5 != 0 && id % 3 == k) {
                        largeKeyLines.add(id + "\t" + (k + 10));
                        largeIdLines.add(Integer.toString(id));
                    }
                }
            }
            final String filtered = " from (select id, k, ts from large where id % 5 <> 0 order by ts desc limit 10000)";
            for (String limit : new String[]{"", " limit 2", " limit -3", " limit 4,17"}) {
                final List<String> keySlice = limit.isEmpty() ? largeKeyLines : applyLimitSql(largeKeyLines, limit.substring(" limit ".length()));
                final List<String> idSlice = limit.isEmpty() ? largeIdLines : applyLimitSql(largeIdLines, limit.substring(" limit ".length()));
                assertBatch("select id, k + 10 key" + filtered + " order by key" + limit, formatLines("id\tkey\n", keySlice), null);
                assertBatch("select id" + filtered + " order by cast(k as varchar)" + limit, formatLines("id\n", idSlice), null);
            }
            assertBatch("select id from (select -x id, (x%2)::int k from long_sequence(9)) order by k limit 4",
                    "id\n-2\n-4\n-6\n-8\n", null);
        });
    }

    @Test
    public void testSortWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 5, 'e'),
                    ('2024-01-02T00:00:00.000000Z', 3, 'c'),
                    ('2024-01-03T00:00:00.000000Z', 1, 'a'),
                    ('2024-01-04T00:00:00.000000Z', 4, 'd'),
                    ('2024-01-05T00:00:00.000000Z', 2, 'b')
                    """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, 3);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            // a reversed pair applies as LIMIT hi, lo; negative bounds select the last rows
            bindVariableService.setLong(1, 3);
            bindVariableService.setLong(2, 1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            bindVariableService.setLong(1, -3);
            bindVariableService.setLong(2, -1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            // a NULL lower bound reads 0, a NULL upper bound keeps no rows
            bindVariableService.setLong(1, Numbers.LONG_NULL);
            bindVariableService.setLong(2, 2);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n5\n4\n", null);
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, Numbers.LONG_NULL);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n", null);
            // a non-negative lower bound with a negative upper bound skips rows at both ends
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, -1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            bindVariableService.setLong(1, -2);
            bindVariableService.setLong(2, 2);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", 51, "LIMIT <negative>, <positive> is not allowed");
            bindVariableService.setLong(1, 2);
            bindVariableService.setLong(2, 3);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n3\n", null);
        });
    }

    @Test
    public void testTopKCompactsAndRejectsCandidates() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('k' || (100_000_000 + x))::varchar k, ('a long shared key prefix ' || (100_000_000 + x))::varchar p, x % 3 m
                        FROM long_sequence(20_000)
                    )
                    """);
            // the input ascends: rows keep entering the top-K of a descending order, and never that of an ascending one
            assertBatch("SELECT x FROM t ORDER BY x DESC LIMIT 4", "x\n20000\n19999\n19998\n19997\n", null);
            assertBatch("SELECT x FROM t ORDER BY x LIMIT 4", "x\n1\n2\n3\n4\n", null);
            assertBatch("SELECT x FROM t ORDER BY x LIMIT -4", "x\n19997\n19998\n19999\n20000\n", null);
            assertBatch("SELECT x FROM t ORDER BY x DESC LIMIT -3", "x\n3\n2\n1\n", null);
            assertBatch("SELECT x FROM t ORDER BY k DESC LIMIT 3", "x\n20000\n19999\n19998\n", null);
            assertBatch("SELECT x FROM t ORDER BY k LIMIT 3", "x\n1\n2\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY p DESC LIMIT 3", "x\n20000\n19999\n19998\n", null);
            assertBatch("SELECT x FROM t ORDER BY p LIMIT 3", "x\n1\n2\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY p LIMIT -3", "x\n19998\n19999\n20000\n", null);
            // ties at the boundary keep the earliest rows, or the latest for the last rows
            assertBatch("SELECT x FROM t ORDER BY m LIMIT 3", "x\n3\n6\n9\n", null);
            assertBatch("SELECT x FROM t ORDER BY m DESC LIMIT 3", "x\n2\n5\n8\n", null);
            assertBatch("SELECT x FROM t ORDER BY m LIMIT -3", "x\n19994\n19997\n20000\n", null);
            assertBatch("SELECT x FROM t ORDER BY m, p LIMIT 2", "x\n3\n6\n", null);
            assertBatch("SELECT x FROM t ORDER BY m DESC, k DESC LIMIT -2", "x\n6\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY m, x DESC LIMIT 6_665, 6_668", "x\n3\n19999\n19996\n", null);
        });
    }

    @Test
    public void testTopKMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableSnapshot snap = TableSnapshot.read(engine, sqlExecutionContext, "all_types");
            final List<Integer> allIdx = snap.allRowIndices();
            final int[] allCols = snap.allCols();
            final Object[][] keyCases = {
                    {"a_int", new SortSpec[]{SortSpec.asc(snap.col("a_int"))}},
                    {"a_varchar DESC", new SortSpec[]{SortSpec.desc(snap.col("a_varchar"))}},
                    {"a_symbol, a_long DESC", new SortSpec[]{SortSpec.asc(snap.col("a_symbol")), SortSpec.desc(snap.col("a_long"))}},
                    {"a_boolean", new SortSpec[]{SortSpec.asc(snap.col("a_boolean"))}},
                    {"a_uuid DESC, a_string", new SortSpec[]{SortSpec.desc(snap.col("a_uuid")), SortSpec.asc(snap.col("a_string"))}}
            };
            final String[] limits = {"10", "-10", "3, 17", "-17, -3", "0", "20_000", "-20_000", "9_990, 10_010", "5, 5", "6_000"};
            for (Object[] kc : keyCases) {
                final String keys = (String) kc[0];
                final SortSpec[] specs = (SortSpec[]) kc[1];
                final List<Integer> sorted = snap.sortIndices(allIdx, specs);
                for (String limit : limits) {
                    assertBatch("SELECT * FROM all_types ORDER BY " + keys + " LIMIT " + limit,
                            snap.formatRows(applyLimitSql(sorted, limit), allCols), null);
                }
            }
            final List<Integer> intPos = snap.filterIndices(r -> {
                final Integer v = snap.intAt("a_int", r);
                return v != null && v > 0;
            });
            assertBatch("SELECT * FROM all_types WHERE a_int > 0 ORDER BY a_long LIMIT 25",
                    snap.formatRows(applyLimit(snap.sortIndices(intPos, SortSpec.asc(snap.col("a_long"))), 25, 0, false), allCols), null);
            final int tsCol = snap.col("ts");
            final List<Integer> byTsInt = snap.sortIndices(allIdx, SortSpec.asc(tsCol), SortSpec.asc(snap.col("a_int")));
            assertBatch("SELECT * FROM all_types ORDER BY ts, a_int LIMIT 25",
                    snap.formatRows(applyLimit(byTsInt, 25, 0, false), allCols), "ts");
            assertBatch("SELECT * FROM all_types ORDER BY ts, a_varchar LIMIT 3_000",
                    snap.formatRows(applyLimit(snap.sortIndices(allIdx, SortSpec.asc(tsCol), SortSpec.asc(snap.col("a_varchar"))), 3_000, 0, false), allCols), "ts");
            assertBatch("SELECT * FROM all_types ORDER BY ts, a_varchar DESC LIMIT 3, 40",
                    snap.formatRows(applyLimit(snap.sortIndices(allIdx, SortSpec.asc(tsCol), SortSpec.desc(snap.col("a_varchar"))), 3, 40, true), allCols), "ts");
            bindVariableService.clear();
            bindVariableService.setLong(0, -25);
            assertBatch("SELECT * FROM all_types ORDER BY ts, a_int LIMIT $1",
                    snap.formatRows(applyLimit(byTsInt, -25, 0, false), allCols), "ts");
        });
    }

    @Test
    public void testTopKOfOuterLimitMatchesLegacy() throws Exception {
        // the sort of a sub-query keeps no more rows than the LIMIT of the outer query reads;
        // of rows with equal keys it keeps the first ones, or the last ones for the last rows, as the whole order has them
        record OuterRow(long id, int k, @Nullable Long v, String s) {
        }
        final List<OuterRow> allRows = new ArrayList<>(20_000);
        final List<OuterRow> filtRows = new ArrayList<>(16_000);
        for (long x = 1; x <= 20_000; x++) {
            final OuterRow row = new OuterRow(x, (int) ((x * 7_919L) % 10L), (x % 13 == 0) ? null : (x % 1_000L), "s" + (x % 3));
            allRows.add(row);
            if (x % 5 != 0) {
                filtRows.add(row);
            }
        }
        final Map<String, Comparator<OuterRow>> orders = new LinkedHashMap<>();
        orders.put("k", Comparator.comparingInt(r -> r.k));
        orders.put("k DESC", Comparator.comparingInt((OuterRow r) -> r.k).reversed());
        orders.put("v, s DESC", (a, b) -> {
            final int vc = compareRaw(a.v, b.v, ColumnType.LONG, false, null);
            return vc != 0 ? vc : b.s.compareTo(a.s);
        });
        orders.put("s", Comparator.comparing(r -> r.s));
        orders.put("v DESC, id", (a, b) -> {
            final int vc = compareRaw(a.v, b.v, ColumnType.LONG, true, null);
            return vc != 0 ? vc : Long.compare(a.id, b.id);
        });
        final String[] rowSqls = {"SELECT id FROM t", "SELECT id, k, v, s FROM t", "SELECT s || id c, v + 1 d FROM t WHERE id % 5 <> 0"};
        final String[] limits = {"5", "-5", "7, 2_010", "-2_010, -7", "-3_000", "$1", "$1, $2"};
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x * 7_919 % 10)::INT k, CASE WHEN x % 13 <> 0 THEN x % 1_000 END v, ('s' || x % 3)::VARCHAR s "
                    + "FROM long_sequence(20_000))", context);
            List<OuterRow> sortedByK = null;
            for (Map.Entry<String, Comparator<OuterRow>> entry : orders.entrySet()) {
                final String order = entry.getKey();
                final Comparator<OuterRow> cmp = entry.getValue();
                final List<OuterRow> sortedAll = new ArrayList<>(allRows);
                sortedAll.sort(cmp);
                if ("k".equals(order)) {
                    sortedByK = sortedAll;
                }
                final List<OuterRow> sortedFilt = new ArrayList<>(filtRows);
                sortedFilt.sort(cmp);
                for (String limit : limits) {
                    context.getBindVariableService().clear();
                    final boolean hasTwo = limit.contains("$2");
                    context.getBindVariableService().setLong(0, hasTwo ? 3 : -2_005);
                    context.getBindVariableService().setLong(1, 11);
                    final String effLimit = limit.equals("$1") ? "-2_005" : limit.equals("$1, $2") ? "3, 11" : limit;
                    for (int p = 0; p < rowSqls.length; p++) {
                        final String sql = "SELECT * FROM (" + rowSqls[p] + " ORDER BY " + order + ") LIMIT " + limit;
                        TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Top K");
                        final List<OuterRow> sliced = applyLimitSql(p == 2 ? sortedFilt : sortedAll, effLimit);
                        final StringBuilder sb = new StringBuilder();
                        if (p == 0) {
                            sb.append("id\n");
                            for (int i = 0, n = sliced.size(); i < n; i++) {
                                sb.append(sliced.get(i).id).append('\n');
                            }
                        } else if (p == 1) {
                            sb.append("id\tk\tv\ts\n");
                            for (int i = 0, n = sliced.size(); i < n; i++) {
                                final OuterRow r = sliced.get(i);
                                sb.append(r.id).append('\t').append(r.k).append('\t')
                                        .append(r.v == null ? "null" : r.v).append('\t').append(r.s).append('\n');
                            }
                        } else {
                            sb.append("c\td\n");
                            for (int i = 0, n = sliced.size(); i < n; i++) {
                                final OuterRow r = sliced.get(i);
                                sb.append(r.s).append(r.id).append('\t')
                                        .append(r.v == null ? "null" : (r.v + 1)).append('\n');
                            }
                        }
                        assertBatchExecutions(compiler, context, sql, sb.toString(), true, 2);
                    }
                }
                final OuterRow first = sortedAll.get(0);
                final OuterRow last = sortedAll.get(sortedAll.size() - 1);
                final String firstSql = "SELECT first(id) x, first(s) y FROM (SELECT * FROM t ORDER BY " + order + ")";
                TestUtils.assertContains(firstSql, explainBatch(compiler, context, firstSql), "Top K");
                assertBatchExecutions(compiler, context, firstSql, "x\ty\n" + first.id + "\t" + first.s + "\n", true, 2);
                final String lastSql = "SELECT last(id) x, last(s) y FROM (SELECT * FROM t ORDER BY " + order + ")";
                TestUtils.assertContains(lastSql, explainBatch(compiler, context, lastSql), "Top K");
                assertBatchExecutions(compiler, context, lastSql, "x\ty\n" + last.id + "\t" + last.s + "\n", true, 2);
            }
            // the rows that go to the LIMIT are not those of the sort
            Assert.assertNotNull(sortedByK);
            final StringBuilder outer1 = new StringBuilder("id\tk\tv\ts\n");
            for (int i = 0; i < 5; i++) {
                final OuterRow r = sortedByK.get(i);
                outer1.append(r.id).append('\t').append(r.k).append('\t')
                        .append(r.v == null ? "null" : r.v).append('\t').append(r.s).append('\n');
            }
            assertBatchExecutions(compiler, context, "SELECT * FROM (SELECT * FROM t ORDER BY k LIMIT 100) LIMIT 5", outer1.toString(), true, 2);
            assertBatchExecutions(compiler, context, "SELECT * FROM (SELECT DISTINCT k FROM (SELECT * FROM t ORDER BY v)) ORDER BY k LIMIT 5",
                    "k\n0\n1\n2\n3\n4\n", true, 2);
            final StringBuilder outer3 = new StringBuilder("id\tn\n");
            for (int i = sortedByK.size() - 5; i < sortedByK.size(); i++) {
                outer3.append(sortedByK.get(i).id).append('\t').append(i + 1).append('\n');
            }
            assertBatchExecutions(compiler, context, "SELECT * FROM (SELECT id, row_number() OVER () n FROM (SELECT * FROM t ORDER BY k)) LIMIT -5",
                    outer3.toString(), true, 2);
        });
    }

    @Test
    public void testTopKPresortedRunsInDrivers() throws Exception {
        assertBatchTopKPresortedRunsInDrivers();
    }

    @Test
    public void testTopKPresortedRunsInDriversThatWaitForReads() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertBatchTopKPresortedRunsInDrivers();
    }

    @Test
    public void testTopKStopsReadingInputInFirstKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            // the query must not read the partition at the other end
            final String[] refused = {"2024-01-03"};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    return Utf8s.containsAscii(name, refused[0]);
                }
            };
            // two rows an hour
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 4)::int a, ('v' || x)::varchar v, dateadd('h', (x / 2)::int, '2024-01-01'::timestamp) ts FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            assertBatch(
                    "SELECT * FROM t ORDER BY ts, a DESC LIMIT 4",
                    """
                            a\tv\tts
                            1\tv1\t2024-01-01T00:00:00.000000Z
                            3\tv3\t2024-01-01T01:00:00.000000Z
                            2\tv2\t2024-01-01T01:00:00.000000Z
                            1\tv5\t2024-01-01T02:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM t WHERE a > 0 ORDER BY ts, v DESC LIMIT 1, 3",
                    """
                            a\tv\tts
                            3\tv3\t2024-01-01T01:00:00.000000Z
                            2\tv2\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT a + 1 b, ts FROM t ORDER BY ts, b DESC LIMIT 3",
                    """
                            b\tts
                            2\t2024-01-01T00:00:00.000000Z
                            4\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            // a clause that names the timestamp of the table again leaves the order of the table
            assertBatch(
                    "SELECT * FROM ((SELECT a, ts FROM t WHERE a > 0) TIMESTAMP(ts)) ORDER BY ts, a LIMIT 3",
                    """
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM (SELECT a, ts FROM t UNION ALL SELECT a + 10 a, ts FROM t) ORDER BY ts LIMIT 5",
                    """
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            11\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            12\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT * FROM t ORDER BY a, ts LIMIT 3", 0, "could not open");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            refused[0] = "2024-01-01";
            assertBatch(
                    "SELECT a, ts FROM t ORDER BY ts DESC, a LIMIT 3",
                    """
                            a\tts
                            0\t2024-01-03T02:00:00.000000Z
                            2\t2024-01-03T01:00:00.000000Z
                            3\t2024-01-03T01:00:00.000000Z
                            """,
                    "ts",
                    true
            );
        });
    }

    @Test
    public void testUnionAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, x * 10 b, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x + 100)::int a, x b, timestamp_sequence('2023-06-01', 60_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE e (a INT, b LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final StringBuilder tAB = new StringBuilder();
            final StringBuilder tMod7 = new StringBuilder();
            final StringBuilder tFilter = new StringBuilder();
            final long[] aggCnt = new long[10];
            final long[] aggSum = new long[10];
            for (long x = 1; x <= 5_000; x++) {
                final String line = x + "\t" + (x * 10L) + "\n";
                tAB.append(line);
                if (x % 7 == 0) {
                    tMod7.append(line);
                }
                if (x > 4_990 || x < 103) {
                    tFilter.append(line);
                }
                aggCnt[(int) (x % 10)]++;
                aggSum[(int) (x % 10)] += x * 10L;
            }
            final StringBuilder uAB = new StringBuilder();
            final StringBuilder uLt100 = new StringBuilder();
            final StringBuilder uFilter = new StringBuilder();
            for (long x = 1; x <= 3_000; x++) {
                final long a = x + 100;
                uAB.append(a).append('\t').append(x).append('\n');
                if (x < 100) {
                    uLt100.append(a).append('\t').append(x * 2L).append('\n');
                }
                if (a > 4_990 || a < 103) {
                    uFilter.append(a).append('\t').append(x).append('\n');
                }
                aggCnt[(int) (a % 10)]++;
                aggSum[(int) (a % 10)] += x;
            }
            assertBatch("SELECT a, b FROM t UNION ALL SELECT a, b FROM u", "a\tb\n" + tAB + uAB, null);
            assertBatch("SELECT a, b FROM t WHERE a % 7 = 0 UNION ALL SELECT a, b * 2 FROM u WHERE b < 100", "a\tb\n" + tMod7 + uLt100, null);
            assertBatch("SELECT a, b FROM e UNION ALL SELECT a, b FROM u UNION ALL SELECT a, b FROM e", "a\tb\n" + uAB, null);
            assertBatch("SELECT a, b FROM e UNION ALL SELECT a, b FROM e", "a\tb\n", null);
            assertBatch("SELECT a, b FROM t UNION ALL SELECT a, b FROM t", "a\tb\n" + tAB + tAB, null);
            assertBatch("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) WHERE a > 4_990 OR a < 103", "a\tb\n" + tFilter + uFilter, null);
            assertBatch("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) LIMIT 4_998, 5_003",
                    "a\tb\n4999\t49990\n5000\t50000\n101\t1\n102\t2\n103\t3\n", null);
            assertBatch("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) LIMIT -3",
                    "a\tb\n3098\t2998\n3099\t2999\n3100\t3000\n", null);
            final StringBuilder aggExp = new StringBuilder("a\tc\ts\n");
            for (int k = 0; k < 10; k++) {
                aggExp.append(k).append('\t').append(aggCnt[k]).append('\t').append(aggSum[k]).append('\n');
            }
            assertBatch("SELECT a, count() c, sum(b) s FROM (SELECT a % 10 a, b FROM t UNION ALL SELECT a % 10 a, b FROM u) ORDER BY a", aggExp.toString(), null);
            assertBatch("SELECT x FROM long_sequence(3) UNION ALL SELECT x FROM long_sequence(2)", "x\n1\n2\n3\n1\n2\n", null);
            assertBatch("SELECT count() FROM (SELECT a FROM t UNION ALL SELECT a FROM u)", "count\n8000\n", null);
            assertBatch("SELECT * FROM (SELECT a FROM t UNION ALL SELECT a FROM u) LIMIT 4_999, 5_002", "a\n5000\n101\n102\n", null);
            assertBatch("SELECT * FROM (SELECT a FROM e UNION ALL SELECT a FROM e)", "a\n", null);
            assertExplain("SELECT a FROM t WHERE a > 3 UNION ALL SELECT a FROM u", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Union All    |       |       1 |
                    |* 1 | ├─Table Scan | t     |       1 |
                    |  2 | └─Table Scan | u     |       1 |
                    ---------------------------------------
                    
                      1 - filter: a > 3
                    """);
            assertExplain("SELECT * FROM (SELECT a::long a, (-b)::int c, (a + 1)::double d FROM t UNION ALL SELECT x, x::int, x::double FROM long_sequence(3)) LIMIT 5", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Limit               |               |       1 |
                    |  1 | └─Union All         |               |       1 |
                    |  2 |   ├─Projection      |               |       1 |
                    |  3 |   │ └─Table Scan    | t             |       1 |
                    |  4 |   └─Projection      |               |       1 |
                    |  5 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------
                    
                      0 - limit: 5
                      2 - columns: [a::LONG AS a, (-b)::INT AS c, (a + 1)::DOUBLE AS d]
                      4 - columns: [x, x::INT, x::DOUBLE AS cast1]
                      5 - count: 3
                    """);

            final StringBuilder tAOnly = new StringBuilder("a\n");
            for (int x = 1; x <= 5_000; x++) {
                tAOnly.append(x).append('\n');
            }
            assertBatchUnordered("SELECT a FROM t UNION SELECT a FROM u", tAOnly.toString());
            final StringBuilder tAWithUB = new StringBuilder(tAOnly);
            for (int x = 1; x <= 3_000; x++) {
                tAWithUB.append(x).append('\n');
            }
            assertBatch("SELECT a FROM t UNION ALL SELECT b FROM u", tAWithUB.toString(), null);
            final long tsU0 = parseTs("2023-06-01");
            final long tsT0 = parseTs("2024-01-01");
            final StringBuilder mergedTs = new StringBuilder("a\tts\n");
            for (int x = 1; x <= 3_000; x++) {
                mergedTs.append(x + 100).append('\t').append(formatTs(tsU0 + (x - 1) * 60_000_000L)).append('\n');
            }
            for (int x = 1; x <= 5_000; x++) {
                mergedTs.append(x).append('\t').append(formatTs(tsT0 + (x - 1) * 3_600_000_000L)).append('\n');
            }
            assertBatch("SELECT a, ts FROM t UNION ALL SELECT a, ts FROM u ORDER BY ts", mergedTs.toString(), "ts");

            final Rnd r0 = new Rnd(42, 7);
            final StringBuilder er0 = new StringBuilder(tAOnly);
            for (int i = 0; i < 8_000; i++) {
                final int v = r0.nextInt();
                er0.append(v == Numbers.INT_NULL ? "null" : v).append('\n');
            }
            assertBatchRandomResult("SELECT a FROM t UNION ALL SELECT rnd_int() FROM u UNION ALL SELECT rnd_int() FROM t", er0.toString());

            final Rnd r1 = new Rnd(42, 7);
            final StringBuilder er1 = new StringBuilder("a\tb\n");
            for (int i = 0; i < 8_000; i++) {
                final int a = r1.nextInt();
                final long b = r1.nextLong();
                er1.append(a == Numbers.INT_NULL ? "null" : a).append('\t').append(b == Numbers.LONG_NULL ? "null" : b).append('\n');
            }
            assertBatchRandomResult("SELECT a, rnd_long() b FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u)", er1.toString());

            final Rnd r2 = new Rnd(42, 7);
            final StringBuilder er2 = new StringBuilder("b\ta\n");
            final StringBuilder er4 = new StringBuilder("b\ta\n");
            final StringBuilder er7 = new StringBuilder("b\ta\n");
            final StringBuilder er9 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 13_000; i++) {
                final long b = r2.nextLong();
                final int a = r2.nextInt();
                final String line = (b == Numbers.LONG_NULL ? "null" : b) + "\t" + (a == Numbers.INT_NULL ? "null" : a) + "\n";
                er4.append(line);
                if (i < 8_000) {
                    er2.append(line);
                }
                if (i < 5) {
                    er7.append(line);
                }
                if (i < 3) {
                    er9.append(line);
                }
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u)", er2.toString());

            final Rnd r3 = new Rnd(42, 7);
            final StringBuilder er3 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 5_000; i++) {
                final long b = r3.nextLong();
                final int a = r3.nextInt();
                er3.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            for (int i = 0; i < 3_000; i++) {
                final long b = r3.nextLong();
                final long a = r3.nextLong();
                er3.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.LONG_NULL ? "null" : a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_long() FROM u)", er3.toString());
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u UNION ALL SELECT rnd_int() FROM t)", er4.toString());

            final Rnd r5 = new Rnd(42, 7);
            final StringBuilder er5 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 5_000; i++) {
                final long b = r5.nextLong();
                er5.append(b == Numbers.LONG_NULL ? "null" : b).append("\t1\n");
            }
            for (int i = 0; i < 3_000; i++) {
                final long b = r5.nextLong();
                final int a = r5.nextInt();
                er5.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT 1 a FROM t UNION ALL SELECT rnd_int() FROM u)", er5.toString());

            final Rnd r6 = new Rnd(42, 7);
            final StringBuilder er6 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 5_000; i++) {
                final long b = r6.nextLong();
                final int a = r6.nextInt();
                er6.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            for (int i = 0; i < 3_000; i++) {
                final long b = r6.nextLong();
                er6.append(b == Numbers.LONG_NULL ? "null" : b).append("\t1\n");
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT 1 FROM u)", er6.toString());
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT 2, 7", er7.toString());

            final Rnd r8 = new Rnd(42, 7);
            final StringBuilder er8 = new StringBuilder("b\ta\n");
            for (long x = 3; x <= 7; x++) {
                final long b = r8.nextLong();
                final int ri = r8.nextInt();
                final long a = ri == Numbers.INT_NULL ? Numbers.LONG_NULL : (x + ri);
                er8.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.LONG_NULL ? "null" : a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT x + rnd_int() a FROM long_sequence(20) UNION ALL SELECT x + rnd_int() FROM long_sequence(20)) LIMIT 2, 7", er8.toString());
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT -3", er9.toString());

            final Rnd r10 = new Rnd(42, 7);
            final StringBuilder er10 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 2; i++) {
                final long b = r10.nextLong();
                final int a = r10.nextInt();
                er10.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            for (int i = 0; i < 2; i++) {
                final long b = r10.nextLong();
                final long a = r10.nextLong();
                er10.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.LONG_NULL ? "null" : a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_long() FROM u) LIMIT -3002, -2998", er10.toString());

            final Rnd r11 = new Rnd(42, 7);
            final StringBuilder er11 = new StringBuilder("b\ta\n");
            for (int i = 0; i < 15; i++) {
                final long b = r11.nextLong();
                final int a = r11.nextInt();
                er11.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            for (int a = 106; a <= 3_100; a++) {
                final long b = r11.nextLong();
                er11.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t WHERE a > 15 UNION ALL SELECT a FROM u WHERE a > 105) LIMIT -3010", er11.toString());

            final Rnd r12 = new Rnd(42, 7);
            final StringBuilder er12 = new StringBuilder("b\ta\n");
            for (int a = 4_999; a <= 5_000; a++) {
                final long b = r12.nextLong();
                er12.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a).append('\n');
            }
            for (int i = 0; i < 2; i++) {
                final long b = r12.nextLong();
                final int a = r12.nextInt();
                er12.append(b == Numbers.LONG_NULL ? "null" : b).append('\t').append(a == Numbers.INT_NULL ? "null" : a).append('\n');
            }
            assertBatchRandomResult("SELECT rnd_long() b, a FROM (SELECT a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT -3002, -2998", er12.toString());

            final Rnd r13 = new Rnd(42, 7);
            final StringBuilder er13 = new StringBuilder("a\tb\n");
            for (int i = 0; i < 8_000; i++) {
                if (r13.nextBoolean()) {
                    final int a = r13.nextInt();
                    final long b = r13.nextLong();
                    er13.append(a == Numbers.INT_NULL ? "null" : a).append('\t').append(b == Numbers.LONG_NULL ? "null" : b).append('\n');
                }
            }
            assertBatchRandomResult("SELECT * FROM (SELECT rnd_int() a, rnd_long() b FROM t UNION ALL SELECT rnd_int(), rnd_long() FROM u) WHERE rnd_boolean()", er13.toString());

            final Rnd r14 = new Rnd(42, 7);
            final StringBuilder er14 = new StringBuilder("b\n");
            for (int i = 0; i < 8_000; i++) {
                final int a = r14.nextInt();
                if (a > 0) {
                    final long b = r14.nextLong();
                    er14.append(b == Numbers.LONG_NULL ? "null" : b).append('\n');
                }
            }
            assertBatchRandomResult("SELECT b FROM (SELECT rnd_int() a, rnd_long() b FROM t UNION ALL SELECT rnd_int(), rnd_long() FROM u) WHERE a > 0", er14.toString());

            final StringBuilder uTop50 = new StringBuilder("a\tb\n").append(tAB);
            for (long x = 2_951; x <= 3_000; x++) {
                uTop50.append(x + 100).append('\t').append(x).append('\n');
            }
            assertBatch("SELECT a, b FROM t UNION ALL SELECT a, b FROM u WHERE a > (SELECT max(a) - 50 FROM u)", uTop50.toString(), null);

            final StringBuilder symAll = new StringBuilder("s\n");
            for (int x = 1; x <= 5_000; x++) {
                symAll.append(x).append('\n');
            }
            for (int x = 101; x <= 3_100; x++) {
                symAll.append(x).append('\n');
            }
            assertBatch("SELECT a::symbol s FROM (SELECT a FROM t UNION ALL SELECT a FROM u)", symAll.toString(), null);
        });
    }

    @Test
    public void testUnionAllSourceStackDepth() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "SELECT * FROM (SELECT x FROM long_sequence(1)"
                    + " UNION ALL SELECT x FROM long_sequence(1)".repeat(31) + ") LIMIT 1";
            final int[] depth = {0};
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        int count = 0;
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if (frame.getClassName().equals(BatchUnionAllSource.class.getName())) {
                                count++;
                            }
                        }
                        depth[0] = Math.max(depth[0], count);
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(1, depth[0]);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesLaterBranchesBesideTheOneItReads() throws Exception {
        // A worker that reads a late row of t, the first branch, holds until the preparation of the second one has read a
        // row of d: the first query reads t itself, the others group it, so its drivers without a morsel wait for the one
        // that holds. An execution that may end before the second branch, or whose memory is limited, prepares it only
        // once it read all of t.
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            // so late that the drivers may read every morsel after the one that holds
            final int lateRow = 150_000;
            final int rowCount = 160_000;
            final AtomicReference<WorkerHold> hold = new AtomicReference<>();
            final AtomicReference<CountDownLatch> isRead = new AtomicReference<>();
            final AtomicLong rowsBefore = new AtomicLong();
            final AtomicLong rowsRead = new AtomicLong();
            registerRowObserver(engine, "hold_t", v -> {
                final WorkerHold tHold = hold.get();
                if (tHold != null && v >= lateRow) {
                    tHold.hold();
                }
                rowsRead.incrementAndGet();
                return v;
            });
            registerRowObserver(engine, "see_d", id -> {
                rowsBefore.compareAndSet(-1, rowsRead.get());
                isRead.get().countDown();
                return id;
            });
            final String groupsOfD = " UNION ALL SELECT k, sum(id) s FROM d WHERE see_d(id) > 0 GROUP BY k";
            final String rowsOfT = "SELECT k, v s FROM t WHERE hold_t(v) > 0";
            final String groupsOfT = "SELECT k, sum(v) s FROM t WHERE hold_t(v) > 0 GROUP BY k";
            final String[] ahead = {
                    rowsOfT + groupsOfD,
                    groupsOfT + groupsOfD,
                    groupsOfT + " UNION ALL SELECT a.k, d.id s FROM (SELECT * FROM a WHERE see_d(v) > 0) a JOIN d ON a.k = d.k",
                    "SELECT s, count() n FROM (" + groupsOfT + groupsOfD + ") GROUP BY s",
                    "SELECT DISTINCT s FROM (" + groupsOfT + groupsOfD + ") LIMIT 1_000_000",
            };
            final String[] inTurn = {
                    "SELECT * FROM (" + rowsOfT + groupsOfD + ") LIMIT 1_000_000",
                    "SELECT * FROM (" + groupsOfT + groupsOfD + ") LIMIT 1_000_000",
                    "SELECT DISTINCT s FROM (" + groupsOfT + groupsOfD + ") LIMIT 1_000",
                    "SELECT /*+ parallel(1) */ * FROM (" + groupsOfT + groupsOfD + ")",
            };
            final long[] sumT = new long[10];
            final StringBuilder tRowsSb = new StringBuilder();
            for (long x = 1; x <= 160_000; x++) {
                final int k = (int) (x % 10);
                sumT[k] += x;
                tRowsSb.append(k).append('\t').append(x).append('\n');
            }
            final long[] sumD = new long[400];
            for (long x = 1; x <= 16_000; x++) {
                sumD[(int) (x % 400)] += x;
            }
            final int[] aCount = new int[12];
            for (int x = 1; x <= 40; x++) {
                aCount[x % 12]++;
            }
            final StringBuilder groupsOfTSb = new StringBuilder();
            for (int k = 0; k < 10; k++) {
                groupsOfTSb.append(k).append('\t').append(sumT[k]).append('\n');
            }
            final StringBuilder groupsOfDSb = new StringBuilder();
            for (int k = 0; k < 400; k++) {
                groupsOfDSb.append(k).append('\t').append(sumD[k]).append('\n');
            }
            final String expRowsTAndD = sortedRows("k\ts\n" + tRowsSb + groupsOfDSb);
            final String expGroupsTAndD = sortedRows("k\ts\n" + groupsOfTSb + groupsOfDSb);
            final StringBuilder joinAD = new StringBuilder("k\ts\n").append(groupsOfTSb);
            for (int id = 1; id <= 16_000; id++) {
                final int k = id % 400;
                if (k < 12) {
                    for (int rep = 0; rep < aCount[k]; rep++) {
                        joinAD.append(k).append('\t').append(id).append('\n');
                    }
                }
            }
            final String expAhead2 = sortedRows(joinAD);
            final Map<Long, Long> sCounts = new HashMap<>();
            for (long s : sumT) {
                sCounts.merge(s, 1L, Long::sum);
            }
            for (long s : sumD) {
                sCounts.merge(s, 1L, Long::sum);
            }
            final StringBuilder sCntSb = new StringBuilder("s\tn\n");
            final StringBuilder sDistinctSb = new StringBuilder("s\n");
            for (Map.Entry<Long, Long> e : sCounts.entrySet()) {
                sCntSb.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
                sDistinctSb.append(e.getKey()).append('\n');
            }
            final String expAhead3 = sortedRows(sCntSb);
            final String expDistinctS = sortedRows(sDistinctSb);
            final String[] aheadExpected = {expRowsTAndD, expGroupsTAndD, expAhead2, expAhead3, expDistinctS};
            final String[] inTurnExpected = {expRowsTAndD, expGroupsTAndD, expDistinctS, expGroupsTAndD};
            context.changePageFrameSizes(1024, 1024);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int i = 0, n = 2 * ahead.length + inTurn.length; i < n; i++) {
                    final boolean isAhead = i < ahead.length;
                    final String sql = isAhead ? ahead[i] : i < 2 * ahead.length ? ahead[i - ahead.length] : inTurn[i - 2 * ahead.length];
                    final String expected = isAhead ? aheadExpected[i] : i < 2 * ahead.length ? aheadExpected[i - ahead.length] : inTurnExpected[i - 2 * ahead.length];
                    context.setQueryEngine(QueryEngine.BATCH);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, i >= ahead.length && i < 2 * ahead.length ? 256L << 20 : 0);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int run = 0; run < 2; run++) {
                            rowsBefore.set(-1);
                            rowsRead.set(0);
                            isRead.set(new CountDownLatch(1));
                            hold.set(isAhead ? new WorkerHold(isRead.get()) : null);
                            final StringSink actual = new StringSink();
                            final long overlapped;
                            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                overlapped = metrics.get(PlanAnalysis.Metric.OVERLAPPED_PREPARATIONS);
                            }
                            Assert.assertEquals(expected, sortedRows(actual));
                            Assert.assertEquals(sql, isAhead ? 1 : 0, overlapped);
                            if (isAhead) {
                                Assert.assertTrue("no worker held a late row of t: " + sql, hold.get().isHeld());
                                Assert.assertFalse("the second branch waited for the first: " + sql, hold.get().isGuardFired());
                            } else {
                                Assert.assertEquals(sql, rowCount, rowsBefore.get());
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                hold.set(null);
                engine.getFunctionFactoryCache().getFactories().remove("hold_t");
                engine.getFunctionFactoryCache().getFactories().remove("see_d");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesLaterBranchesUntilItCloses() throws Exception {
        // A failure of a branch that the consumer prepares ahead fails the query, and a cursor that closes while it
        // prepares one leaves nothing behind: the query runs again.
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            final AtomicBoolean isFailing = new AtomicBoolean();
            registerRowObserver(engine, "fail_d", id -> {
                if (id == 9_000 && isFailing.get()) {
                    throw CairoException.nonCritical().put("no row 9000 today");
                }
                return id;
            });
            final String groupsOfD = " UNION ALL SELECT k, sum(id) s FROM d WHERE fail_d(id) > 0 GROUP BY k";
            final String[] queries = {
                    "SELECT k, v s FROM t WHERE v > 0" + groupsOfD + groupsOfD,
                    "SELECT k, sum(v) s FROM t GROUP BY k" + groupsOfD + groupsOfD,
                    "SELECT k, v s FROM a" + groupsOfD + groupsOfD,
            };
            final long[] sumT = new long[10];
            final StringBuilder tRowsSb = new StringBuilder();
            for (long x = 1; x <= 160_000; x++) {
                final int k = (int) (x % 10);
                sumT[k] += x;
                tRowsSb.append(k).append('\t').append(x).append('\n');
            }
            final long[] sumD = new long[400];
            for (long x = 1; x <= 16_000; x++) {
                sumD[(int) (x % 400)] += x;
            }
            final StringBuilder groupsOfTSb = new StringBuilder();
            for (int k = 0; k < 10; k++) {
                groupsOfTSb.append(k).append('\t').append(sumT[k]).append('\n');
            }
            final StringBuilder groupsOfDSb = new StringBuilder();
            for (int k = 0; k < 400; k++) {
                groupsOfDSb.append(k).append('\t').append(sumD[k]).append('\n');
            }
            final StringBuilder aRowsSb = new StringBuilder();
            for (int x = 1; x <= 40; x++) {
                aRowsSb.append(x % 12).append('\t').append(x).append('\n');
            }
            final String[] expecteds = {
                    sortedRows("k\ts\n" + tRowsSb + groupsOfDSb + groupsOfDSb),
                    sortedRows("k\ts\n" + groupsOfTSb + groupsOfDSb + groupsOfDSb),
                    sortedRows("k\ts\n" + aRowsSb + groupsOfDSb + groupsOfDSb)
            };
            context.changePageFrameSizes(1024, 1024);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    final String expected = expecteds[qi];
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int run = 0; run < 20; run++) {
                            isFailing.set(run % 3 == 1);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                if (run % 3 == 0) {
                                    Assert.assertTrue(cursor.hasNext());
                                } else {
                                    final StringSink actual = new StringSink();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    Assert.assertFalse(sql, isFailing.get());
                                    Assert.assertEquals(expected, sortedRows(actual));
                                }
                            } catch (CairoException e) {
                                Assert.assertTrue(sql, isFailing.get());
                                TestUtils.assertContains(e.getFlyweightMessage(), "no row 9000 today");
                            }
                        }
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("fail_d");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesManyBranchesAtOnce() throws Exception {
        // branches of every kind, those that share a sub-query with each other or with a build among them, over tables with
        // rows for one driver and for all: the rows match independently computed expectations whatever the consumer prepares ahead
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            engine.execute("CREATE TABLE e (k INT, v LONG)", context);
            final String groupsOfT = "SELECT k, sum(v) s FROM t GROUP BY k";
            final String groupsOfD = "SELECT k, sum(id) s FROM d GROUP BY k";
            final StringSink many = new StringSink();
            final List<long[]> manyRows = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                many.put(i == 0 ? "" : " UNION ALL ").put("SELECT k, sum(v) + ").put(i).put(" s FROM ")
                        .put(i % 5 == 1 ? "e" : i % 5 == 3 ? "a" : "t").put(" WHERE v % 20 >= ").put(i).put(" GROUP BY k");
                if (i % 5 == 3) {
                    final Map<Integer, Long> m = new HashMap<>();
                    for (long x = 1; x <= 40; x++) {
                        if (x % 20 >= i) {
                            m.merge((int) (x % 12), x, Long::sum);
                        }
                    }
                    for (Map.Entry<Integer, Long> entry : m.entrySet()) {
                        manyRows.add(new long[]{entry.getKey(), entry.getValue() + i});
                    }
                } else if (i % 5 != 1) {
                    final Map<Integer, Long> m = new HashMap<>();
                    for (long x = 1; x <= 160_000; x++) {
                        if (x % 20 >= i) {
                            m.merge((int) (x % 10), x, Long::sum);
                        }
                    }
                    for (Map.Entry<Integer, Long> entry : m.entrySet()) {
                        manyRows.add(new long[]{entry.getKey(), entry.getValue() + i});
                    }
                }
            }
            final long[] sumT = new long[10];
            for (long x = 1; x <= 160_000; x++) {
                sumT[(int) (x % 10)] += x;
            }
            final long[] sumD = new long[400];
            for (long x = 1; x <= 16_000; x++) {
                sumD[(int) (x % 400)] += x;
            }
            final StringBuilder q0 = new StringBuilder("k\ts\n");
            final Map<Long, Long> manySCnt = new HashMap<>();
            final Map<Integer, List<Long>> manyByK = new HashMap<>();
            for (long[] row : manyRows) {
                q0.append(row[0]).append('\t').append(row[1]).append('\n');
                manySCnt.merge(row[1], 1L, Long::sum);
                manyByK.computeIfAbsent((int) row[0], ignored -> new ArrayList<>()).add(row[1]);
            }
            final StringBuilder q1 = new StringBuilder("s\tn\n");
            manySCnt.forEach((s, n) -> q1.append(s).append('\t').append(n).append('\n'));
            final StringBuilder q2 = new StringBuilder("k\ts\tv\n");
            final StringBuilder q3 = new StringBuilder("k\ts\n");
            for (int v = 1; v <= 40; v++) {
                final int k = v % 12;
                final List<Long> matches = manyByK.get(k);
                if (matches == null || matches.isEmpty()) {
                    q3.append(k).append("\tnull\n");
                } else {
                    for (long s : matches) {
                        q2.append(k).append('\t').append(s).append('\t').append(v).append('\n');
                        q3.append(k).append('\t').append(s).append('\n');
                    }
                }
            }
            final StringBuilder q4 = new StringBuilder("k\ts\n");
            final StringBuilder q5 = new StringBuilder("k\ts\n");
            final StringBuilder q6 = new StringBuilder("k\ts\tcs\n");
            final StringBuilder q7 = new StringBuilder("k\ts\n");
            final StringBuilder q8 = new StringBuilder("k\ts\n");
            for (int k = 0; k < 10; k++) {
                q4.append(k).append('\t').append(sumT[k]).append('\n');
                if (k > 3) {
                    q4.append(k).append('\t').append(sumT[k] + 1).append('\n');
                }
                q5.append(k).append('\t').append(sumT[k]).append('\n');
                q5.append(k).append('\t').append(sumT[k] + 1).append('\n');
                q6.append(k).append('\t').append(sumD[k]).append('\t').append(sumT[k]).append('\n');
                q6.append(k).append('\t').append(sumT[k]).append('\t').append(sumT[k]).append('\n');
                q6.append(k).append('\t').append(sumT[k]).append('\t').append(sumT[k]).append('\n');
                q8.append(k).append('\t').append(sumT[k]).append('\n');
            }
            for (int k = 0; k < 400; k++) {
                q4.append(k).append('\t').append(sumD[k]).append('\n');
                q5.append(k).append('\t').append(sumD[k]).append('\n');
                q5.append(k).append('\t').append(sumD[k]).append('\n');
                q7.append(k).append('\t').append(sumD[k]).append('\n');
                q8.append(k).append('\t').append(sumD[k]).append('\n');
            }
            for (long v = 160_000; v >= 159_996; v--) {
                q7.append(v % 10).append('\t').append(v).append('\n');
            }
            for (int id = 1; id <= 3; id++) {
                q7.append(id).append('\t').append(id).append('\n');
            }
            final String[][] queries = {
                    {many.toString(), sortedRows(q0)},
                    {"SELECT s, count() n FROM (" + many + ") GROUP BY s", sortedRows(q1)},
                    {"SELECT u.k, u.s, a.v FROM (" + many + ") u JOIN a ON u.k = a.k", sortedRows(q2)},
                    {"SELECT a.k, u.s FROM a LEFT JOIN (" + many + ") u ON u.k = a.k", sortedRows(q3)},
                    {"WITH c AS (" + groupsOfT + ") SELECT k, s FROM c UNION ALL SELECT k, s + 1 FROM c WHERE k > 3 UNION ALL " + groupsOfD, sortedRows(q4)},
                    {"WITH c AS (" + groupsOfT + ") " + groupsOfD + " UNION ALL SELECT k, s FROM c UNION ALL " + groupsOfD + " UNION ALL SELECT k, s + 1 FROM c", sortedRows(q5)},
                    {"WITH c AS (" + groupsOfT + ") SELECT u.k, u.s, c.s cs FROM (" + groupsOfD + " UNION ALL SELECT k, s FROM c UNION ALL " + groupsOfT + ") u JOIN c ON u.k = c.k", sortedRows(q6)},
                    {"(SELECT k, v s FROM t ORDER BY v DESC LIMIT 5) UNION ALL " + groupsOfD + " UNION ALL (SELECT k, id s FROM d ORDER BY id LIMIT 3)", sortedRows(q7)},
                    {"SELECT k, v s FROM e UNION ALL " + groupsOfD + " UNION ALL SELECT k, v s FROM e WHERE v > 0 UNION ALL " + groupsOfT, sortedRows(q8)},
            };
            for (String[] pair : queries) {
                final String sql = pair[0];
                final String expected = pair[1];
                for (int run = 0; run < 5; run++) {
                    Assert.assertEquals(sql, expected, sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                }
            }
        });
    }

    @Test
    public void testUnionReleasesBothInputsAfterFailure() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            for (boolean sorted : new boolean[]{false, true}) {
                final RuntimeException firstRelease = new RuntimeException("release first");
                final RuntimeException secondRelease = new RuntimeException("release second");
                final RuntimeException firstClose = new RuntimeException("close first");
                final RuntimeException secondClose = new RuntimeException("close second");
                final BatchSource first = failingSource(firstRelease, firstClose);
                final BatchSource second = failingSource(secondRelease, secondClose);
                final BatchSource union = sorted ? new BatchMerge(metadata, new ObjList<>(first, second), 0, true) : new BatchUnionAllSource(new ObjList<>(first, second));
                BatchOpen.openInPlace(union, sqlExecutionContext);
                if (sorted) {
                    Assert.assertSame(firstRelease, Assert.assertThrows(RuntimeException.class, union::close));
                    Assert.assertArrayEquals(new Throwable[]{secondRelease, firstClose, secondClose}, firstRelease.getSuppressed());
                } else {
                    Assert.assertSame(firstRelease, union.release(null));
                    Assert.assertArrayEquals(new Throwable[]{secondRelease}, firstRelease.getSuppressed());
                    Assert.assertSame(firstClose, Assert.assertThrows(RuntimeException.class, union::close));
                    Assert.assertArrayEquals(new Throwable[]{secondClose}, firstClose.getSuppressed());
                }
            }
        });
    }

    @Test
    public void testUnionSymbolRestoration() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT rnd_symbol('a', 'b', 'c', NULL) s, (x % 5)::int a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT rnd_symbol('c', 'd', NULL) s, (x % 3)::int a, timestamp_sequence('2024-01-01', 700_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v AS (SELECT rnd_symbol('e', 'a') s, (x % 4)::int a, timestamp_sequence('2024-01-01', 800_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableSnapshot t = TableSnapshot.read(engine, sqlExecutionContext, "t");
            final TableSnapshot u = TableSnapshot.read(engine, sqlExecutionContext, "u");
            final TableSnapshot v = TableSnapshot.read(engine, sqlExecutionContext, "v");
            final List<Integer> tAll = t.allRowIndices();
            final List<Integer> uAll = u.allRowIndices();
            final List<Integer> vAll = v.allRowIndices();
            final List<SetRow> tS = t.toSetRows(tAll, t.col("s"));
            final List<SetRow> uS = u.toSetRows(uAll, u.col("s"));
            final List<SetRow> vS = v.toSetRows(vAll, v.col("s"));
            final List<SetRow> tSA = t.toSetRows(tAll, t.cols("s", "a"));
            final List<SetRow> uSA = u.toSetRows(uAll, u.cols("s", "a"));
            final List<SetRow> vSA = v.toSetRows(vAll, v.cols("s", "a"));

            assertBatchUnordered("SELECT s FROM t UNION SELECT s FROM u",
                    formatSetRows("s\n", evalSetOp(tS, uS, "UNION")));
            assertBatch("SELECT s, a FROM t UNION ALL SELECT s, a FROM u UNION ALL SELECT s, a FROM v",
                    formatSetRows("s\ta\n", evalSetOp(evalSetOp(tSA, uSA, "UNION ALL"), vSA, "UNION ALL")), null);
            assertBatchUnordered("SELECT s, a FROM t UNION (SELECT s, a FROM u UNION SELECT s, a FROM v)",
                    formatSetRows("s\ta\n", evalSetOp(tSA, evalSetOp(uSA, vSA, "UNION"), "UNION")));

            final List<String> filtTU = new ArrayList<>();
            for (int r = 0; r < t.rowCount; r++) {
                final String s = t.strAt("s", r);
                if (s == null || "c".equals(s) || "e".equals(s)) {
                    filtTU.add(s == null ? "" : s);
                }
            }
            for (int r = 0; r < u.rowCount; r++) {
                final String s = u.strAt("s", r);
                if (s == null || "c".equals(s) || "e".equals(s)) {
                    filtTU.add(s == null ? "" : s);
                }
            }
            assertBatch("SELECT * FROM (SELECT s FROM t UNION ALL SELECT s FROM u) WHERE s IN ('c', 'e') OR s IS NULL",
                    formatLines("s\n", filtTU), null);

            final List<SetRow> tuUnionSA = new ArrayList<>(evalSetOp(tSA, uSA, "UNION"));
            tuUnionSA.sort((x, y) -> {
                final String[] px = x.line.split("\t", -1);
                final String[] py = y.line.split("\t", -1);
                final int sc = px[0].compareTo(py[0]);
                return sc != 0 ? sc : Integer.compare(Integer.parseInt(px[1]), Integer.parseInt(py[1]));
            });
            assertBatch("SELECT * FROM (SELECT s, a FROM t UNION SELECT s, a FROM u) ORDER BY s, a",
                    formatSetRows("s\ta\n", tuUnionSA), null);

            assertBatch("SELECT * FROM (SELECT s, a FROM t UNION ALL SELECT s, a FROM v) LIMIT -5",
                    formatSetRows("s\ta\n", applyLimit(evalSetOp(tSA, vSA, "UNION ALL"), -5, 0, false)), null);
            assertBatchUnordered("(SELECT s FROM t UNION SELECT s FROM u) EXCEPT SELECT s FROM v",
                    formatSetRows("s\n", evalSetOp(evalSetOp(tS, uS, "UNION"), vS, "EXCEPT")));
            assertBatchUnordered("SELECT s FROM v INTERSECT (SELECT s FROM t UNION ALL SELECT s FROM u)",
                    formatSetRows("s\n", evalSetOp(vS, evalSetOp(tS, uS, "UNION ALL"), "INTERSECT")));
            assertBatch("SELECT s FROM t UNION ALL SELECT s::string FROM u",
                    formatSetRows("s\n", evalSetOp(tS, uS, "UNION ALL")), null);

            final List<TsRow> tSTs = new ArrayList<>(t.rowCount);
            for (int r = 0; r < t.rowCount; r++) {
                tSTs.add(new TsRow(t.longAt("ts", r), t.rowLine(r, t.cols("s", "ts"))));
            }
            final List<TsRow> uSTs = new ArrayList<>(u.rowCount);
            for (int r = 0; r < u.rowCount; r++) {
                uSTs.add(new TsRow(u.longAt("ts", r), u.rowLine(r, u.cols("s", "ts"))));
            }
            assertBatch("SELECT s, ts FROM t UNION ALL SELECT s, ts FROM u ORDER BY ts",
                    formatLines("s\tts\n", mergeByTs(List.of(tSTs, uSTs), false).stream().map(r -> r.line).toList()), "ts");

            final Map<String, Long> symCounts = new HashMap<>();
            for (TableSnapshot snap : new TableSnapshot[]{t, u, v}) {
                for (int r = 0; r < snap.rowCount; r++) {
                    symCounts.merge(snap.cell("s", r), 1L, Long::sum);
                }
            }
            final StringBuilder symCountExp = new StringBuilder("s\tc\n");
            symCounts.forEach((s, c) -> symCountExp.append(s).append('\t').append(c).append('\n'));
            assertBatchUnordered("SELECT s, count() c FROM (SELECT s FROM t UNION ALL SELECT s FROM u UNION ALL SELECT s FROM v)",
                    symCountExp.toString());
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s, a FROM t UNION ALL SELECT s, a FROM u UNION ALL SELECT s, a FROM v")) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(ColumnType.SYMBOL, metadata.getColumnType(0));
                Assert.assertFalse(metadata.isSymbolTableStatic(0));
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable table = cursor.getSymbolTable(0);
                        final SymbolTable copy = cursor.newSymbolTable(0);
                        final Record record = cursor.getRecord();
                        int rowCount = 0;
                        while (cursor.hasNext()) {
                            final int key = record.getInt(0);
                            final String value = Chars.toString(record.getSymA(0));
                            Assert.assertEquals(value, Chars.toString(record.getSymB(0)));
                            Assert.assertEquals(value, Chars.toString(table.valueOf(key)));
                            Assert.assertEquals(value, Chars.toString(table.valueBOf(key)));
                            Assert.assertEquals(value, Chars.toString(copy.valueOf(key)));
                            Assert.assertEquals(value == null, key == SymbolTable.VALUE_IS_NULL);
                            rowCount++;
                        }
                        Assert.assertEquals(600, rowCount);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrderBySymbolUsesCachedReaderOrderAndSkipsFullDictSortWhenFiltered() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        runParallel(4, (engine, compiler, context) -> {
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // Reverse-ordered 1,000-symbol dictionaries across multiple page frames.
                engine.execute(
                        "CREATE TABLE sym_filtered (s SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO sym_filtered "
                                + "SELECT CASE WHEN x % 250 = 0 THEN NULL ELSE 's' || (2000 - (x % 1000)) END, "
                                + "x, timestamp_sequence(0, 1_000) "
                                + "FROM long_sequence(20_000)",
                        context
                );
                engine.execute(
                        "CREATE TABLE sym_cached (s SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO sym_cached "
                                + "SELECT CASE WHEN x % 250 = 0 THEN NULL ELSE 's' || (2000 - (x % 1000)) END, "
                                + "x, timestamp_sequence(0, 1_000) "
                                + "FROM long_sequence(20_000)",
                        context
                );

                final StringBuilder expectedFilteredFull = new StringBuilder("s\tx\n");
                final StringBuilder expectedFilteredLimit = new StringBuilder("s\tx\n");
                for (int x = 20; x >= 1; x--) {
                    final String line = "s" + (2000 - x) + "\t" + x + "\n";
                    expectedFilteredFull.append(line);
                    if (x > 10) {
                        expectedFilteredLimit.append(line);
                    }
                }
                final StringBuilder expectedLimitAsc = new StringBuilder("s\tx\n");
                for (int i = 1; i <= 10; i++) {
                    expectedLimitAsc.append('\t').append(i * 250).append('\n');
                }
                final StringBuilder expectedLimitDesc = new StringBuilder("s\tx\n");
                for (int i = 0; i < 10; i++) {
                    expectedLimitDesc.append("s1999\t").append(i * 1_000 + 1).append('\n');
                }

                // 1) Filtered ORDER BY symbol (both full and LIMIT) must never sort the full dictionary via reader.
                final String filteredFullSql = "SELECT s, x FROM sym_filtered WHERE x <= 20 ORDER BY s ASC, x ASC";
                final String filteredLimitSql = "SELECT s, x FROM sym_filtered WHERE x <= 20 ORDER BY s ASC, x ASC LIMIT 10";
                final String batchFilteredFull;
                final String batchFilteredLimit;
                SymbolMapReaderImpl.testKeySorts.set(0);
                SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                try {
                    batchFilteredFull = printRows(compiler, context, filteredFullSql, QueryEngine.BATCH);
                    batchFilteredLimit = printRows(compiler, context, filteredLimitSql, QueryEngine.BATCH);
                    Assert.assertEquals(
                            "filtered ORDER BY symbol must not trigger full-dictionary sort",
                            0L,
                            SymbolMapReaderImpl.testKeySorts.get()
                    );
                } finally {
                    SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                }
                Assert.assertEquals(expectedFilteredFull.toString(), batchFilteredFull);
                Assert.assertEquals(expectedFilteredLimit.toString(), batchFilteredLimit);

                // 2) Unfiltered ORDER BY symbol LIMIT N uses SymbolMapReader's cached order: sorts once on first run,
                //    zero sorts on repeated executions (both cached factory and freshly compiled).
                final String limitAscSql = "SELECT s, x FROM sym_cached ORDER BY s ASC, x ASC LIMIT 10";
                final String limitDescSql = "SELECT s, x FROM sym_cached ORDER BY s DESC, x ASC LIMIT 10";
                final String run1;
                final String run2;
                final String run3;
                final String runDesc;
                SymbolMapReaderImpl.testKeySorts.set(0);
                SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(compiler, limitAscSql, context)) {
                        Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(0));
                        Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(0));
                        run1 = printFactory(factory, context);
                        Assert.assertEquals("first run should populate reader cache once", 1L, SymbolMapReaderImpl.testKeySorts.get());
                        run2 = printFactory(factory, context);
                        Assert.assertEquals("re-execution must reuse cached symbol order", 1L, SymbolMapReaderImpl.testKeySorts.get());
                    }
                    run3 = printRows(compiler, context, limitAscSql, QueryEngine.BATCH);
                    runDesc = printRows(compiler, context, limitDescSql, QueryEngine.BATCH);
                    Assert.assertEquals("fresh compile and DESC order must reuse cached symbol order", 1L, SymbolMapReaderImpl.testKeySorts.get());
                } finally {
                    SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                }
                Assert.assertEquals(expectedLimitAsc.toString(), run1);
                Assert.assertEquals(run1, run2);
                Assert.assertEquals(run1, run3);
                Assert.assertEquals(expectedLimitDesc.toString(), runDesc);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink out = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata md = factory.getMetadata();
            final Record record = cursor.getRecord();
            CursorPrinter.println(md, out);
            while (cursor.hasNext()) {
                TestUtils.println(record, md, out);
            }
        }
        return out.toString();
    }

    private static <T> List<T> applyLimit(List<T> rows, long lo, long hi, boolean hasHi) {
        if (!hasHi) {
            hi = 0;
        } else if (lo == Numbers.LONG_NULL && hi != Numbers.LONG_NULL) {
            lo = 0;
        }
        final long count = Math.abs(hi - lo);
        final boolean hasCount = count > -1 && (Numbers.sameSign(lo, hi) || (lo < 0 && hi == 0));
        if (hasCount && lo > hi) {
            final long tmp = lo;
            lo = hi;
            hi = tmp;
        }
        final int size = rows.size();
        if (lo == hi || hi == Numbers.LONG_NULL) {
            return List.of();
        }
        final long rowLo;
        final long rowHi;
        if (lo >= 0 && hi >= 0) {
            rowLo = lo;
            rowHi = hi;
        } else {
            rowLo = lo < 0 ? (lo <= -size ? 0 : size + lo) : lo;
            rowHi = hi <= -size ? 0 : size + hi;
        }
        final int from = (int) Math.min(size, Math.max(0, rowLo));
        final int to = (int) Math.min(size, Math.max(from, rowHi));
        return rows.subList(from, to);
    }

    private static <T> List<T> applyLimitSql(List<T> rows, String limitClause) {
        final String trimmed = limitClause.trim();
        final int comma = trimmed.indexOf(',');
        if (comma < 0) {
            return applyLimit(rows, parseLimitValue(trimmed), 0, false);
        }
        final String left = trimmed.substring(0, comma).trim();
        final String right = trimmed.substring(comma + 1).trim();
        if (left.isEmpty()) {
            return applyLimit(rows, 0, parseLimitValue(right), true);
        }
        if (right.isEmpty()) {
            return applyLimit(rows, parseLimitValue(left), 0, false);
        }
        return applyLimit(rows, parseLimitValue(left), parseLimitValue(right), true);
    }

    private static long parseLimitValue(String token) {
        return switch (token) {
            case "NULL::long" -> Numbers.LONG_NULL;
            case "-(2 * 3)" -> -6L;
            case "1 + 2" -> 3L;
            case "10 - 1" -> 9L;
            default -> Long.parseLong(token.replace("_", ""));
        };
    }

    private static String formatLines(String header, List<String> lines) {
        final StringBuilder sb = new StringBuilder(header.length() + lines.size() * 24);
        sb.append(header);
        for (int i = 0, n = lines.size(); i < n; i++) {
            sb.append(lines.get(i)).append('\n');
        }
        return sb.toString();
    }

    private static String formatSetRows(String header, List<SetRow> rows) {
        final StringBuilder sb = new StringBuilder(header.length() + rows.size() * 24);
        sb.append(header);
        for (int i = 0, n = rows.size(); i < n; i++) {
            sb.append(rows.get(i).line).append('\n');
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

    private static long parseTs(String literal) {
        try {
            return MicrosTimestampDriver.INSTANCE.parseFloorLiteral(literal);
        } catch (NumericException e) {
            throw new AssertionError("invalid timestamp literal: " + literal, e);
        }
    }

    private static String formatDate(long millis) {
        if (millis == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        DateFormatUtils.appendDateTime(sink, millis);
        return sink.toString();
    }

    private static String formatGeoHash(long hash, int bits) {
        if (hash == GeoHashes.NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        if (bits % 5 == 0) {
            GeoHashes.appendCharsUnsafe(hash, bits / 5, sink);
        } else {
            GeoHashes.appendBinaryStringUnsafe(hash, bits, sink);
        }
        return sink.toString();
    }

    private static String formatDoubleArray(double[] values) {
        if (values == null) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put('[');
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sink.put(',');
            }
            final double v = values[i];
            if (Numbers.isFinite(v)) {
                sink.put(v);
            } else {
                sink.put("null");
            }
        }
        sink.put(']');
        return sink.toString();
    }

    private static String rpad(String text, int length, char pad) {
        if (text.length() >= length) {
            return text.substring(0, length);
        }
        final char[] chars = new char[length];
        text.getChars(0, text.length(), chars, 0);
        Arrays.fill(chars, text.length(), length, pad);
        return new String(chars);
    }

    private static int utf8CharLength(byte[] bytes) {
        if (bytes == null) {
            return TableUtils.NULL_LEN;
        }
        int continuation = 0;
        for (byte b : bytes) {
            if ((b & 0xC0) == 0x80) {
                continuation++;
            }
        }
        return bytes.length - continuation;
    }

    private static int utf8HashCode(byte[] bytes) {
        int h = 0;
        for (byte b : bytes) {
            h = 31 * h + b;
        }
        return h;
    }

    private static <T> T modeMapWinner(List<T> values, ToLongFunction<T> hashFn) {
        final LinkedHashMap<T, Integer> counts = new LinkedHashMap<>();
        int maxCount = 0;
        for (int i = 0, n = values.size(); i < n; i++) {
            final T v = values.get(i);
            if (v != null) {
                final int c = counts.merge(v, 1, Integer::sum);
                if (c > maxCount) {
                    maxCount = c;
                }
            }
        }
        if (maxCount == 0) {
            return null;
        }
        int capacity = 8;
        int limit = 5;
        @SuppressWarnings("unchecked")
        T[] slots = (T[]) new Object[capacity];
        long[] hashes = new long[capacity];
        int inserted = 0;
        for (T key : counts.keySet()) {
            final long h = hashFn.applyAsLong(key);
            putModeSlot(slots, hashes, key, h);
            inserted++;
            if (inserted >= limit) {
                capacity *= 2;
                limit *= 2;
                final T[] oldSlots = slots;
                final long[] oldHashes = hashes;
                @SuppressWarnings("unchecked") final T[] nextSlots = (T[]) new Object[capacity];
                final long[] nextHashes = new long[capacity];
                for (int i = 0; i < oldSlots.length; i++) {
                    if (oldSlots[i] != null) {
                        putModeSlot(nextSlots, nextHashes, oldSlots[i], oldHashes[i]);
                    }
                }
                slots = nextSlots;
                hashes = nextHashes;
            }
        }
        for (T slot : slots) {
            if (slot != null && counts.get(slot) == maxCount) {
                return slot;
            }
        }
        return null;
    }

    private static <T> void putModeSlot(T[] slots, long[] hashes, T key, long hash) {
        final int mask = slots.length - 1;
        int idx = (int) (hash & mask);
        while (slots[idx] != null) {
            idx = (idx + 1) & mask;
        }
        slots[idx] = key;
        hashes[idx] = hash;
    }

    private static List<SetRow> evalSetOp(List<SetRow> left, List<SetRow> right, String op) {
        return switch (op) {
            case "UNION ALL" -> {
                final List<SetRow> out = new ArrayList<>(left.size() + right.size());
                out.addAll(left);
                out.addAll(right);
                yield out;
            }
            case "UNION" -> {
                final LinkedHashMap<Object, SetRow> seen = new LinkedHashMap<>();
                for (int i = 0, n = left.size(); i < n; i++) {
                    final SetRow row = left.get(i);
                    seen.putIfAbsent(row.key, row);
                }
                for (int i = 0, n = right.size(); i < n; i++) {
                    final SetRow row = right.get(i);
                    seen.putIfAbsent(row.key, row);
                }
                yield new ArrayList<>(seen.values());
            }
            case "EXCEPT" -> {
                final Set<Object> rightKeys = new HashSet<>(right.size() * 2 + 1);
                for (int i = 0, n = right.size(); i < n; i++) {
                    rightKeys.add(right.get(i).key);
                }
                final Set<Object> emitted = new HashSet<>();
                final List<SetRow> out = new ArrayList<>();
                for (int i = 0, n = left.size(); i < n; i++) {
                    final SetRow row = left.get(i);
                    if (!rightKeys.contains(row.key) && emitted.add(row.key)) {
                        out.add(row);
                    }
                }
                yield out;
            }
            case "EXCEPT ALL" -> {
                final Set<Object> rightKeys = new HashSet<>(right.size() * 2 + 1);
                for (int i = 0, n = right.size(); i < n; i++) {
                    rightKeys.add(right.get(i).key);
                }
                final List<SetRow> out = new ArrayList<>();
                for (int i = 0, n = left.size(); i < n; i++) {
                    final SetRow row = left.get(i);
                    if (!rightKeys.contains(row.key)) {
                        out.add(row);
                    }
                }
                yield out;
            }
            case "INTERSECT" -> {
                final Set<Object> rightKeys = new HashSet<>(right.size() * 2 + 1);
                for (int i = 0, n = right.size(); i < n; i++) {
                    rightKeys.add(right.get(i).key);
                }
                final Set<Object> emitted = new HashSet<>();
                final List<SetRow> out = new ArrayList<>();
                for (int i = 0, n = left.size(); i < n; i++) {
                    final SetRow row = left.get(i);
                    if (rightKeys.contains(row.key) && emitted.add(row.key)) {
                        out.add(row);
                    }
                }
                yield out;
            }
            case "INTERSECT ALL" -> {
                final Set<Object> rightKeys = new HashSet<>(right.size() * 2 + 1);
                for (int i = 0, n = right.size(); i < n; i++) {
                    rightKeys.add(right.get(i).key);
                }
                final List<SetRow> out = new ArrayList<>();
                for (int i = 0, n = left.size(); i < n; i++) {
                    final SetRow row = left.get(i);
                    if (rightKeys.contains(row.key)) {
                        out.add(row);
                    }
                }
                yield out;
            }
            default -> throw new IllegalArgumentException("unsupported set op: " + op);
        };
    }

    private static List<TsRow> mergeByTs(List<List<TsRow>> branches, boolean desc) {
        final int branchCount = branches.size();
        final int[] pos = new int[branchCount];
        int total = 0;
        for (int i = 0; i < branchCount; i++) {
            total += branches.get(i).size();
        }
        final List<TsRow> out = new ArrayList<>(total);
        for (int emitted = 0; emitted < total; emitted++) {
            int bestBranch = -1;
            long bestTs = 0;
            for (int b = 0; b < branchCount; b++) {
                final List<TsRow> list = branches.get(b);
                if (pos[b] < list.size()) {
                    final long ts = list.get(pos[b]).ts;
                    if (bestBranch < 0 || (desc ? ts > bestTs : ts < bestTs)) {
                        bestBranch = b;
                        bestTs = ts;
                    }
                }
            }
            out.add(branches.get(bestBranch).get(pos[bestBranch]++));
        }
        return out;
    }

    private static List<SetRow> projectCastedExpr(TableSnapshot snap, List<Integer> rows, String expr, int fromType, int toType) {
        final boolean isDec16Str = expr.equals("a_decimal16::string");
        final int col = snap.col(isDec16Str ? "a_decimal16" : expr);
        final int decScale = isDec16Str ? ColumnType.getDecimalScale(snap.types[col]) : 0;
        final List<SetRow> out = new ArrayList<>(rows.size());
        for (int i = 0, n = rows.size(); i < n; i++) {
            final int r = rows.get(i);
            final Object raw;
            final String cell;
            if (isDec16Str) {
                final BigInteger bi = (BigInteger) snap.raw(col, r);
                raw = bi == null ? null : new BigDecimal(bi, decScale).toPlainString();
                cell = raw == null ? "" : (String) raw;
            } else {
                raw = snap.raw(col, r);
                cell = snap.cell(col, r);
            }
            out.add(castSetValue(raw, cell, fromType, toType));
        }
        return out;
    }

    private static SetRow castSetValue(Object raw, String origCell, int fromType, int toType) {
        if (fromType == toType) {
            return new SetRow(wrapKeyValue(raw, fromType), origCell);
        }
        final short fromTag = ColumnType.tagOf(fromType);
        final short toTag = ColumnType.tagOf(toType);
        if (toTag == ColumnType.STRING || toTag == ColumnType.VARCHAR) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "");
            }
            final String text = origCell;
            final Object keyVal = toTag == ColumnType.VARCHAR ? text.getBytes(StandardCharsets.UTF_8) : text;
            return new SetRow(wrapKeyValue(keyVal, toType), text);
        }
        if (toTag == ColumnType.ARRAY) {
            if (fromTag == ColumnType.DOUBLE) {
                if (raw == null) {
                    return new SetRow(TupleKey.of(new Object[]{null}), "null");
                }
                final double d = (Double) raw;
                final double[] arr = new double[]{d};
                final StringSink sink = new StringSink();
                sink.put('[').put(d).put(']');
                return new SetRow(wrapKeyValue(arr, toType), sink.toString());
            }
            return new SetRow(wrapKeyValue(raw, toType), origCell);
        }
        if (ColumnType.isGeoHash(toType)) {
            final int toBits = ColumnType.getGeoHashBits(toType);
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "");
            }
            final long hash;
            if (ColumnType.isGeoHash(fromType)) {
                final int fromBits = ColumnType.getGeoHashBits(fromType);
                hash = ((Long) raw) >>> (fromBits - toBits);
            } else {
                final String ascii = fromTag == ColumnType.VARCHAR
                        ? new String((byte[]) raw, StandardCharsets.ISO_8859_1)
                        : (String) raw;
                long parsed;
                if (ascii.isEmpty()) {
                    parsed = GeoHashes.NULL;
                } else {
                    try {
                        parsed = CastStrToGeoHashFunctionFactory.parseGeoHash(ascii, 0, toBits);
                    } catch (SqlException e) {
                        parsed = GeoHashes.NULL;
                    }
                }
                hash = parsed;
            }
            if (hash == GeoHashes.NULL) {
                return new SetRow(TupleKey.of(new Object[]{null}), "");
            }
            return new SetRow(wrapKeyValue(hash, toType), formatGeoHash(hash, toBits));
        }
        if (ColumnType.isDecimalType(toTag)) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "");
            }
            final int toScale = ColumnType.getDecimalScale(toType);
            final BigInteger unscaled;
            if (ColumnType.isDecimalType(fromTag)) {
                final int fromScale = ColumnType.getDecimalScale(fromType);
                unscaled = ((BigInteger) raw).multiply(BigInteger.TEN.pow(toScale - fromScale));
            } else if (fromTag == ColumnType.INT) {
                unscaled = BigInteger.valueOf((Integer) raw).multiply(BigInteger.TEN.pow(toScale));
            } else if (fromTag == ColumnType.LONG) {
                unscaled = BigInteger.valueOf((Long) raw).multiply(BigInteger.TEN.pow(toScale));
            } else if (fromTag == ColumnType.STRING) {
                unscaled = new BigDecimal((String) raw).movePointRight(toScale).toBigIntegerExact();
            } else {
                throw new IllegalArgumentException("unsupported cast to decimal from " + ColumnType.nameOf(fromType));
            }
            return new SetRow(wrapKeyValue(unscaled, toType), new BigDecimal(unscaled, toScale).toPlainString());
        }
        if (toTag == ColumnType.TIMESTAMP) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "");
            }
            final long ts = fromTag == ColumnType.DATE ? ((Long) raw) * 1_000L : (Long) raw;
            return new SetRow(wrapKeyValue(ts, toType), formatTs(ts));
        }
        if (toTag == ColumnType.SHORT) {
            final short v = ((Number) raw).shortValue();
            return new SetRow(wrapKeyValue(v, toType), Short.toString(v));
        }
        if (toTag == ColumnType.INT) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "null");
            }
            final int v = ((Number) raw).intValue();
            return new SetRow(wrapKeyValue(v, toType), Integer.toString(v));
        }
        if (toTag == ColumnType.LONG) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "null");
            }
            final long v = ((Number) raw).longValue();
            return new SetRow(wrapKeyValue(v, toType), Long.toString(v));
        }
        if (toTag == ColumnType.DOUBLE) {
            if (raw == null) {
                return new SetRow(TupleKey.of(new Object[]{null}), "null");
            }
            final double v = ((Number) raw).doubleValue();
            final StringSink sink = new StringSink();
            sink.put(v);
            return new SetRow(wrapKeyValue(v, toType), sink.toString());
        }
        throw new IllegalArgumentException("unsupported cast " + ColumnType.nameOf(fromType) + " -> " + ColumnType.nameOf(toType));
    }

    private static TupleKey wrapKeyValue(Object raw, int type) {
        return TupleKey.of(new Object[]{normalizeKeyElem(raw, type)});
    }

    private static Object normalizeKeyElem(Object raw, int type) {
        if (raw == null) {
            return null;
        }
        final short tag = ColumnType.tagOf(type);
        if (tag == ColumnType.FLOAT) {
            final float f = (Float) raw;
            return f == 0.0f ? 0.0f : f;
        }
        if (tag == ColumnType.DOUBLE) {
            final double d = (Double) raw;
            return d == 0.0 ? 0.0 : d;
        }
        return raw;
    }

    private static int compareRaw(Object a, Object b, int type, boolean desc, @Nullable Boolean nullsFirst) {
        final short tag = ColumnType.tagOf(type);
        if (tag == ColumnType.LONG128 && nullsFirst == null) {
            final long[] la = (long[]) a;
            final long[] lb = (long[]) b;
            int cmp = Long.compare(la[1], lb[1]);
            if (cmp == 0) {
                cmp = Long.compareUnsigned(la[0], lb[0]);
            }
            return desc ? -cmp : cmp;
        }
        final boolean aNull = tag == ColumnType.LONG128
                ? Uuid.isNull(((long[]) a)[0], ((long[]) a)[1])
                : a == null;
        final boolean bNull = tag == ColumnType.LONG128
                ? Uuid.isNull(((long[]) b)[0], ((long[]) b)[1])
                : b == null;
        if (aNull || bNull) {
            if (aNull && bNull) {
                return 0;
            }
            final boolean isNullFirst = nullsFirst != null ? nullsFirst : !desc;
            return aNull ? (isNullFirst ? -1 : 1) : (isNullFirst ? 1 : -1);
        }
        final int cmp = switch (tag) {
            case ColumnType.BOOLEAN -> Boolean.compare((Boolean) a, (Boolean) b);
            case ColumnType.BYTE -> Byte.compare((Byte) a, (Byte) b);
            case ColumnType.SHORT -> Short.compare((Short) a, (Short) b);
            case ColumnType.CHAR -> Character.compare((Character) a, (Character) b);
            case ColumnType.INT -> Integer.compare((Integer) a, (Integer) b);
            case ColumnType.IPv4 -> Integer.compareUnsigned((Integer) a, (Integer) b);
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    Long.compare((Long) a, (Long) b);
            case ColumnType.FLOAT -> {
                final float fa = (Float) a;
                final float fb = (Float) b;
                yield Float.compare(fa == 0.0f ? 0.0f : fa, fb == 0.0f ? 0.0f : fb);
            }
            case ColumnType.DOUBLE -> {
                final double da = (Double) a;
                final double db = (Double) b;
                yield Double.compare(da == 0.0 ? 0.0 : da, db == 0.0 ? 0.0 : db);
            }
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    ((BigInteger) a).compareTo((BigInteger) b);
            case ColumnType.UUID -> {
                final long[] ua = (long[]) a;
                final long[] ub = (long[]) b;
                final int hiCmp = Long.compareUnsigned(ua[1], ub[1]);
                yield hiCmp != 0 ? hiCmp : Long.compareUnsigned(ua[0], ub[0]);
            }
            case ColumnType.LONG128 -> {
                final long[] la = (long[]) a;
                final long[] lb = (long[]) b;
                final int hiCmp = Long.compare(la[1], lb[1]);
                yield hiCmp != 0 ? hiCmp : Long.compareUnsigned(la[0], lb[0]);
            }
            case ColumnType.LONG256 -> {
                final long[] xa = (long[]) a;
                final long[] xb = (long[]) b;
                int c = 0;
                for (int i = 3; i >= 0; i--) {
                    c = Long.compareUnsigned(xa[i], xb[i]);
                    if (c != 0) {
                        break;
                    }
                }
                yield c;
            }
            case ColumnType.STRING, ColumnType.SYMBOL -> ((String) a).compareTo((String) b);
            case ColumnType.VARCHAR -> Arrays.compareUnsigned((byte[]) a, (byte[]) b);
            default -> throw new IllegalArgumentException("unsupported sort type: " + ColumnType.nameOf(type));
        };
        return desc ? -cmp : cmp;
    }

    private static BigInteger decimal128ToBigInteger(Decimal128 d) {
        final byte[] bytes = new byte[16];
        putLongBE(bytes, 0, d.getHigh());
        putLongBE(bytes, 8, d.getLow());
        return new BigInteger(bytes);
    }

    private static BigInteger decimal256ToBigInteger(Decimal256 d) {
        final byte[] bytes = new byte[32];
        putLongBE(bytes, 0, d.getHh());
        putLongBE(bytes, 8, d.getHl());
        putLongBE(bytes, 16, d.getLh());
        putLongBE(bytes, 24, d.getLl());
        return new BigInteger(bytes);
    }

    private static void putLongBE(byte[] out, int offset, long v) {
        for (int i = 7; i >= 0; i--) {
            out[offset + (7 - i)] = (byte) (v >>> (i * 8));
        }
    }

    private static int rndIntCC(Rnd rnd, int lo, int hi, int nanRate) {
        final int rate = nanRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Numbers.INT_NULL;
        }
        return lo + rnd.nextPositiveInt() % (hi - lo + 1);
    }

    private static long rndLongCC(Rnd rnd, long lo, long hi, int nanRate) {
        final int rate = nanRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Numbers.LONG_NULL;
        }
        return lo + rnd.nextPositiveLong() % (hi - lo + 1);
    }

    private static byte rndByteCC(Rnd rnd, byte lo, byte hi) {
        final byte range = (byte) (hi - lo + 1);
        final short s = rnd.nextShort();
        return s < 0 ? (byte) (lo - s % range) : (byte) (lo + s % range);
    }

    private static short rndShortCC(Rnd rnd, short lo, short hi) {
        final short range = (short) (hi - lo + 1);
        final short s = rnd.nextShort();
        return s < 0 ? (short) (lo - s % range) : (short) (lo + s % range);
    }

    private static float rndFloatC(Rnd rnd, int nanRate) {
        final int rate = nanRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Float.NaN;
        }
        return rnd.nextFloat();
    }

    private static double rndDoubleC(Rnd rnd, int nanRate) {
        final int rate = nanRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Double.NaN;
        }
        return rnd.nextDouble();
    }

    private static int rndIPv4CC(Rnd rnd, int lo, int range, int nullRate) {
        final int rate = nullRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Numbers.IPv4_NULL;
        }
        return lo + rnd.nextPositiveInt() % range;
    }

    private static long rndDateCCC(Rnd rnd, long lo, long hi, int nullRate) {
        final int rate = nullRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return Numbers.LONG_NULL;
        }
        return lo + rnd.nextPositiveLong() % (hi - lo + 1);
    }

    private static @Nullable String rndStr(Rnd rnd, int lo, int hi, int nullRate) {
        final int rate = nullRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return null;
        }
        return rnd.nextChars(lo + rnd.nextPositiveInt() % (hi - lo + 1)).toString();
    }

    private static @Nullable String rndVarchar(Rnd rnd, int lo, int hi, int nullRate, Utf8StringSink utf8Sink) {
        final int rate = nullRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return null;
        }
        utf8Sink.clear();
        final int len = lo + rnd.nextPositiveInt() % (hi - lo + 1);
        if (rnd.nextBoolean()) {
            rnd.nextUtf8AsciiStr(len, utf8Sink);
        } else {
            rnd.nextUtf8Str(len, utf8Sink);
        }
        return utf8Sink.toString();
    }

    private static String rndBinFormatted(Rnd rnd, long lo, long hi, int nullRate, StringSink out) {
        final int rate = nullRate + 1;
        if ((rnd.nextPositiveInt() % rate) == 1) {
            return "";
        }
        final long len = lo + rnd.nextPositiveLong() % (hi - lo + 1);
        out.clear();
        Chars.toSink(new BinarySequence() {
            @Override
            public byte byteAt(long index) {
                return rnd.nextByte();
            }

            @Override
            public long length() {
                return len;
            }
        }, out);
        return out.toString();
    }

    private static String rndDecimalFormatted(Rnd rnd, int precision, int scale, int nullRate, StringSink out, Decimal128 d128, Decimal256 d256) {
        final int rate = nullRate + 1;
        if ((rnd.nextInt() % rate) == 1) {
            return "";
        }
        out.clear();
        final int type = ColumnType.getDecimalType(precision, scale);
        switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> {
                final byte range = (byte) Numbers.getMaxValue(precision);
                final byte v = (byte) (rnd.nextPositiveInt() % range);
                Decimals.append(v, precision, scale, out);
            }
            case ColumnType.DECIMAL16 -> {
                final short range = (short) Numbers.getMaxValue(precision);
                final short v = (short) (rnd.nextPositiveInt() % range);
                Decimals.append(v, precision, scale, out);
            }
            case ColumnType.DECIMAL32 -> {
                final int range = (int) Numbers.getMaxValue(precision);
                final int v = rnd.nextPositiveInt() % range;
                Decimals.append(v, precision, scale, out);
            }
            case ColumnType.DECIMAL64 -> {
                final long range = Numbers.getMaxValue(precision);
                final long v = rnd.nextPositiveLong() % range;
                Decimals.append(v, precision, scale, out);
            }
            case ColumnType.DECIMAL128 -> {
                final int highPrecision = precision - Numbers.getPrecision(Long.MAX_VALUE) - 1;
                final long highRange = highPrecision > 0 ? Numbers.getMaxValue(highPrecision) : 0;
                d128.ofRaw(highRange > 0 ? rnd.nextPositiveLong() % highRange : 0, rnd.nextLong());
                Decimals.append(d128, precision, scale, out);
            }
            default -> {
                final int maxLongPrecision = Numbers.getPrecision(Long.MAX_VALUE);
                final int hhPrecision = Math.max(precision - 3 * maxLongPrecision - 1, 0);
                final long hhRange = hhPrecision > 0 ? Numbers.getMaxValue(hhPrecision) : 0;
                final int hlPrecision = Math.max(precision - 2 * maxLongPrecision - 1, 0);
                final long hlRange = hlPrecision > 0 ? Numbers.getMaxValue(hlPrecision) : 0;
                d256.ofRaw(
                        hhRange > 0 ? rnd.nextPositiveLong() % hhRange : 0,
                        hlRange > 0 ? rnd.nextPositiveLong() % hlRange : 0,
                        rnd.nextLong(),
                        rnd.nextLong()
                );
                Decimals.append(d256, precision, scale, out);
            }
        }
        return out.toString();
    }

    private void assertBatchFails(String sql, String message) throws Exception {
        final String[] actual = new String[1];
        withQueryEngine(QueryEngine.BATCH, () -> actual[0] = failure(sql));
        TestUtils.assertContains(actual[0], message);
    }

    private void assertBatchRowsBeforeError(String sql, String prefix, String error) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertRowsBeforeError(sql, prefix, error);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private void assertBatchBindings(String sql, long[][] values, Function<long[], String> expectedFn, boolean isOrdered) throws Exception {
        bindVariableService.clear();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink actual = new StringSink();
            for (long[] bindings : values) {
                for (int i = 0; i < bindings.length; i++) {
                    bindVariableService.setLong(i, bindings[i]);
                }
                final String expected = expectedFn.apply(bindings);
                if (isOrdered) {
                    assertFactory(expected, factory);
                } else {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    }
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchExecutions(SqlCompiler compiler, SqlExecutionContext context, String sql,
                                              String rawExpected, boolean isOrdered, int executions) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        final String expected = isOrdered ? rawExpected : sortedRows(rawExpected);
        final long rowCount = expected.lines().count() - 1;
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            for (int execution = 0; execution < executions; execution++) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        TestUtils.assertEquals(sql, expected, isOrdered ? actual : sortedRows(actual));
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

    private static void assertParallelBatch(SqlCompiler compiler, SqlExecutionContext context, String sql,
                                            String expected, boolean isOrdered) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                if (isOrdered) {
                    TestUtils.assertEquals(sql, expected, actual);
                } else {
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchMemoryFloorAt(SqlCompiler compiler, SqlExecutionContext context, String sql,
                                                 String expected, long limit) throws Exception {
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

    private void assertBatchPending(String sql, String expected, int period) throws Exception {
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
    }

    private static void assertBatchPlanningFailuresFreeWhatTheyBuilt(CairoEngine db, SqlCompiler compiler, SqlExecutionContext context,
                                                                     String[][] queryAndExpected) throws Exception {
        try (PlanningFailure failure = new PlanningFailure(db)) {
            for (String[] pair : queryAndExpected) {
                final String sql = pair[0];
                final String expected = pair[1];
                int failures = 0;
                for (int kind = 0; kind < PlanningFailure.KINDS; kind++) {
                    for (int event = 1; ; event++) {
                        failure.failAt(kind, event);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            if (!failure.hasFired()) {
                                break;
                            }
                            failure.failAt(-1, 0);
                            TestUtils.assertEquals(sql, expected, printFactoryRows(factory, context));
                        } catch (Throwable th) {
                            Assert.assertTrue(sql, failure.hasFired());
                            TestUtils.assertContains(sql + ": " + th, th.getMessage(), "injected planning failure");
                            failures++;
                        } finally {
                            failure.failAt(-1, 0);
                            context.setQueryEngine(previousEngine);
                        }
                        Assert.assertEquals(sql, 0, db.getBusyReaderCount());
                    }
                }
                Assert.assertTrue(sql, failures > 0);
                TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            }
        }
    }

    private void assertBatchRandomResult(String sql, String expected) throws Exception {
        final Rnd rnd = new Rnd();
        sqlExecutionContext.setRandom(rnd);
        try {
            final StringSink actual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, () -> {
                rnd.reset(42, 7);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                }
            });
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            sqlExecutionContext.setRandom(null);
        }
    }

    private void assertBatchVolatileFilterResult(String sql, String expected, long expectedFilterOnlyRows) throws SqlException {
        try (SqlExecutionContextImpl batchContext = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
            batchContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql, batchContext)) {
                Assert.assertFalse(batch.recordCursorSupportsRandomAccess());
                Assert.assertEquals(-1, batch.getMetadata().getTimestampIndex());
                Assert.assertEquals(sql, expected, print(batch, batchContext));
                try (RecordCursor actual = batch.getCursor(batchContext)) {
                    long rows = 0;
                    while (actual.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(sql, expectedFilterOnlyRows, rows);
                    for (int skip : new int[]{0, 7}) {
                        actual.toTop();
                        final long prefix = Math.min(skip, rows);
                        for (int i = 0; i < prefix; i++) {
                            Assert.assertTrue(sql, actual.hasNext());
                        }
                        final RecordCursor.Counter remaining = new RecordCursor.Counter();
                        actual.calculateSize(batchContext.getCircuitBreaker(), remaining);
                        Assert.assertEquals(sql, rows - prefix, remaining.get());
                    }
                }
            }
        }
    }

    private void assertBatchTopKPresortedRunsInDrivers() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 11 = 0 THEN null ELSE (x * 7_919 % 1_000)::INT END v, "
                    + "('v' || x % 97)::VARCHAR s, "
                    + "(CASE WHEN x BETWEEN 3_001 AND 9_000 THEN 1_001 ELSE x / 3 END * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            record Row(long id, @Nullable Integer v, String s, long ts, String line) {
            }
            final List<Row> allRows = new ArrayList<>(20_000);
            for (long x = 1; x <= 20_000; x++) {
                final Integer v = (x % 11 == 0) ? null : (int) ((x * 7_919L) % 1_000L);
                final String s = "v" + (x % 97);
                final long ts = ((x >= 3_001 && x <= 9_000) ? 1_001L : (x / 3L)) * 1_000_000L;
                final String line = x + "\t" + (v == null ? "null" : v) + "\t" + s + "\t" + formatTs(ts);
                allRows.add(new Row(x, v, s, ts, line));
            }
            final Comparator<Integer> intAsc = (a, b) -> {
                if (a == null || b == null) {
                    return a == b ? 0 : (a == null ? -1 : 1);
                }
                return Integer.compare(a, b);
            };
            final Map<String, Comparator<Row>> comparators = new LinkedHashMap<>();
            comparators.put("ts, v, id", Comparator.comparingLong((Row r) -> r.ts)
                    .thenComparing(r -> r.v, intAsc)
                    .thenComparingLong(r -> r.id));
            comparators.put("ts DESC, v DESC, id", Comparator.comparingLong((Row r) -> r.ts).reversed()
                    .thenComparing(r -> r.v, intAsc.reversed())
                    .thenComparingLong(r -> r.id));
            comparators.put("ts, s, v DESC, id DESC", Comparator.comparingLong((Row r) -> r.ts)
                    .thenComparing(r -> r.s)
                    .thenComparing(r -> r.v, intAsc.reversed())
                    .thenComparing(Comparator.comparingLong((Row r) -> r.id).reversed()));
            comparators.put("ts, v", Comparator.comparingLong((Row r) -> r.ts)
                    .thenComparing(r -> r.v, intAsc));

            final String[] filters = {"", " WHERE id % 5 <> 0", " WHERE id > 8_500 AND id < 8_600", " WHERE id < 0"};
            final List<List<Row>> filteredLists = List.of(
                    allRows,
                    allRows.stream().filter(r -> r.id % 5 != 0).toList(),
                    allRows.stream().filter(r -> r.id > 8_500 && r.id < 8_600).toList(),
                    List.of()
            );

            context.changePageFrameSizes(500, 500);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (Map.Entry<String, Comparator<Row>> entry : comparators.entrySet()) {
                    final String order = entry.getKey();
                    final Comparator<Row> cmp = entry.getValue();
                    for (int f = 0; f < filters.length; f++) {
                        final List<Row> sorted = new ArrayList<>(filteredLists.get(f));
                        sorted.sort(cmp);
                        for (String limit : new String[]{"1", "2", "16", "2_999", "3_100", "8_990", "5, 9", "2_990, 9_010", "15_000", "20_001", "20_000, 20_010"}) {
                            final String sql = "SELECT id, v, s, ts FROM t" + filters[f] + " ORDER BY " + order + " LIMIT " + limit;
                            TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Top K");
                            final List<Row> limited = applyLimitSql(sorted, limit);
                            final StringBuilder sb = new StringBuilder("id\tv\ts\tts\n");
                            for (int i = 0, n = limited.size(); i < n; i++) {
                                sb.append(limited.get(i).line).append('\n');
                            }
                            assertParallelBatch(compiler, context, sql, sb.toString(), true);
                        }
                    }
                }
                final List<Row> byTsAscIdDesc = new ArrayList<>(allRows);
                byTsAscIdDesc.sort(Comparator.comparingLong((Row r) -> r.ts)
                        .thenComparing(Comparator.comparingLong((Row r) -> r.id).reversed()));
                final String value = "(CASE WHEN id = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0)";
                final Object[][] failures = {
                        {16, 5, true}, {16, 700, false}, {16, 1_200, false}, {16, 19_999, false}, {600, 550, true}, {600, 1_600, false},
                        {3_000, 2_900, true}, {3_000, 3_600, false}, {3_001, 3_600, true}, {3_001, 8_900, true}, {3_001, 9_600, false}
                };
                for (String query : new String[]{
                        "SELECT id, ts FROM t WHERE " + value + " > 0 ORDER BY ts, id DESC LIMIT %d",
                        "SELECT id, ts FROM t ORDER BY ts, " + value + ", id DESC LIMIT %d"
                }) {
                    for (Object[] failure : failures) {
                        final int limitN = (int) failure[0];
                        final String expected;
                        if ((boolean) failure[2]) {
                            expected = "id\tts\nerror: inconvertible value: 1000 [INT -> DECIMAL(2,0)]\n";
                        } else {
                            final StringBuilder sb = new StringBuilder("id\tts\n");
                            for (int i = 0; i < limitN; i++) {
                                final Row r = byTsAscIdDesc.get(i);
                                sb.append(r.id).append('\t').append(formatTs(r.ts)).append('\n');
                            }
                            expected = sb.toString();
                        }
                        final String sql = String.format(query, failure[1], failure[0]);
                        for (int i = 0; i < 10; i++) {
                            TestUtils.assertEquals(sql, expected, horizonFaultRows(compiler, context, sql, QueryEngine.BATCH));
                        }
                    }
                }
                db.execute("CREATE TABLE u AS (SELECT x id, (CASE WHEN x <= 10_000 THEN x / 3 ELSE x - 6_400 END * 1_000_000)::TIMESTAMP ts "
                        + "FROM long_sequence(10_008)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
                final List<TsRow> uRows = new ArrayList<>(10_008);
                for (long x = 1; x <= 10_008; x++) {
                    final long ts = (x <= 10_000 ? x / 3L : x - 6_400L) * 1_000_000L;
                    uRows.add(new TsRow(ts, x, x + "\t" + formatTs(ts)));
                }
                uRows.sort(Comparator.comparingLong((TsRow r) -> r.ts)
                        .thenComparing(Comparator.comparingLong((TsRow r) -> r.id).reversed()));
                final StringBuilder keptSb = new StringBuilder("id\tts\n");
                for (int i = 0; i < 9_000; i++) {
                    keptSb.append(uRows.get(i).line).append('\n');
                }
                final String kept = keptSb.toString();
                context.changePageFrameSizes(20_000, 20_000);
                final String small = "SELECT id, ts FROM u WHERE " + value + " > 0 ORDER BY ts, id DESC LIMIT %d";
                for (int i = 0; i < 50; i++) {
                    TestUtils.assertEquals(kept, horizonFaultRows(compiler, context, String.format(small, 10_004, 9_000), QueryEngine.BATCH));
                }
                TestUtils.assertContains(horizonFaultRows(compiler, context, String.format(small, 10_004, 10_005), QueryEngine.BATCH), "error: inconvertible value");
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    private record SortSpec(int col, boolean desc, @Nullable Boolean nullsFirst) {
        static SortSpec asc(int col) {
            return new SortSpec(col, false, null);
        }

        static SortSpec desc(int col) {
            return new SortSpec(col, true, null);
        }
    }

    private record SetRow(Object key, String line) {
    }

    private record TsRow(long ts, long id, String line) {
        TsRow(long ts, String line) {
            this(ts, 0, line);
        }
    }

    private static final class TupleKey {
        private final Object[] values;
        private final int hash;

        private TupleKey(Object[] values) {
            this.values = values;
            int h = 1;
            for (Object v : values) {
                h = 31 * h + elemHash(v);
            }
            this.hash = h;
        }

        static TupleKey of(Object... values) {
            return new TupleKey(values);
        }

        private static int elemHash(Object v) {
            if (v == null) {
                return 0;
            }
            if (v instanceof byte[] b) {
                return Arrays.hashCode(b);
            }
            if (v instanceof long[] l) {
                return Arrays.hashCode(l);
            }
            if (v instanceof double[] d) {
                return Arrays.hashCode(d);
            }
            return v.hashCode();
        }

        private static boolean elemEquals(Object a, Object b) {
            if (a == b) {
                return true;
            }
            if (a == null || b == null) {
                return false;
            }
            if (a instanceof byte[] ba && b instanceof byte[] bb) {
                return Arrays.equals(ba, bb);
            }
            if (a instanceof long[] la && b instanceof long[] lb) {
                return Arrays.equals(la, lb);
            }
            if (a instanceof double[] da && b instanceof double[] db) {
                return Arrays.equals(da, db);
            }
            return a.equals(b);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TupleKey other) || values.length != other.values.length) {
                return false;
            }
            for (int i = 0; i < values.length; i++) {
                if (!elemEquals(values[i], other.values[i])) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    private static final class TableSnapshot {
        final int rowCount;
        final String[] names;
        final int[] types;
        final Map<String, Integer> colIndex;
        final String[][] cells;
        final Object[][] raw;
        final int[][] symKeys;

        private TableSnapshot(int rowCount, String[] names, int[] types, Map<String, Integer> colIndex,
                              String[][] cells, Object[][] raw, int[][] symKeys) {
            this.rowCount = rowCount;
            this.names = names;
            this.types = types;
            this.colIndex = colIndex;
            this.cells = cells;
            this.raw = raw;
            this.symKeys = symKeys;
        }

        static TableSnapshot read(CairoEngine db, SqlExecutionContext ctx, String tableName) throws SqlException {
            final TableReader reader = db.getReader(tableName);
            boolean ownedByCursor = false;
            try {
                final RecordMetadata md = reader.getMetadata();
                final int colCount = md.getColumnCount();
                final String[] names = new String[colCount];
                final int[] types = new int[colCount];
                final Map<String, Integer> colIndex = new HashMap<>(colCount * 2);
                final IntList colIndexes = new IntList(colCount);
                final IntList colSizeShifts = new IntList(colCount);
                for (int i = 0; i < colCount; i++) {
                    names[i] = md.getColumnName(i);
                    types[i] = md.getColumnType(i);
                    colIndex.put(names[i], i);
                    colIndexes.add(i);
                    colSizeShifts.add(ColumnType.pow2SizeOf(types[i]));
                }
                @SuppressWarnings("unchecked") final List<String>[] cellLists = new List[colCount];
                @SuppressWarnings("unchecked") final List<Object>[] rawLists = new List[colCount];
                final IntList[] symKeyLists = new IntList[colCount];
                for (int i = 0; i < colCount; i++) {
                    cellLists[i] = new ArrayList<>();
                    rawLists[i] = new ArrayList<>();
                    if (ColumnType.isSymbol(types[i])) {
                        symKeyLists[i] = new IntList();
                    }
                }
                final FullFwdPartitionFrameCursor partCursor = new FullFwdPartitionFrameCursor();
                final FwdTableReaderPageFrameCursor pageCursor = new FwdTableReaderPageFrameCursor(colIndexes, colSizeShifts, null, 1);
                try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                        db.getConfiguration(),
                        md,
                        new PageFrameRowCursorFactory(PartitionFrameCursorFactory.ORDER_ASC),
                        true,
                        null
                )) {
                    partCursor.of(reader);
                    ownedByCursor = true;
                    try {
                        pageCursor.of(ctx, partCursor);
                    } catch (Throwable th) {
                        Misc.free(partCursor);
                        throw th;
                    }
                    try {
                        cursor.of(pageCursor, ctx);
                    } catch (Throwable th) {
                        Misc.free(pageCursor);
                        throw th;
                    }
                    final Record record = cursor.getRecord();
                    final StringSink cellSink = new StringSink();
                    final Decimal128 d128 = new Decimal128();
                    final Decimal256 d256 = new Decimal256();
                    int rows = 0;
                    while (cursor.hasNext()) {
                        for (int c = 0; c < colCount; c++) {
                            cellSink.clear();
                            CursorPrinter.printColumn(record, md, c, cellSink);
                            cellLists[c].add(cellSink.toString());
                            final int type = types[c];
                            if (symKeyLists[c] != null) {
                                symKeyLists[c].add(record.getInt(c));
                            }
                            rawLists[c].add(readRaw(record, c, type, d128, d256));
                        }
                        rows++;
                    }
                    final String[][] cells = new String[colCount][rows];
                    final Object[][] raw = new Object[colCount][rows];
                    final int[][] symKeys = new int[colCount][];
                    for (int c = 0; c < colCount; c++) {
                        cellLists[c].toArray(cells[c]);
                        rawLists[c].toArray(raw[c]);
                        if (symKeyLists[c] != null) {
                            symKeys[c] = new int[rows];
                            for (int r = 0; r < rows; r++) {
                                symKeys[c][r] = symKeyLists[c].getQuick(r);
                            }
                        }
                    }
                    return new TableSnapshot(rows, names, types, colIndex, cells, raw, symKeys);
                }
            } finally {
                if (!ownedByCursor) {
                    Misc.free(reader);
                }
            }
        }

        private static Object readRaw(Record record, int col, int type, Decimal128 d128, Decimal256 d256) {
            return switch (ColumnType.tagOf(type)) {
                case ColumnType.BOOLEAN -> record.getBool(col);
                case ColumnType.BYTE -> record.getByte(col);
                case ColumnType.SHORT -> record.getShort(col);
                case ColumnType.CHAR -> {
                    final char ch = record.getChar(col);
                    yield ch == 0 ? null : ch;
                }
                case ColumnType.INT -> {
                    final int v = record.getInt(col);
                    yield v == Numbers.INT_NULL ? null : v;
                }
                case ColumnType.IPv4 -> {
                    final int v = record.getIPv4(col);
                    yield v == Numbers.IPv4_NULL ? null : v;
                }
                case ColumnType.LONG -> {
                    final long v = record.getLong(col);
                    yield v == Numbers.LONG_NULL ? null : v;
                }
                case ColumnType.DATE -> {
                    final long v = record.getDate(col);
                    yield v == Numbers.LONG_NULL ? null : v;
                }
                case ColumnType.TIMESTAMP -> {
                    final long v = record.getTimestamp(col);
                    yield v == Numbers.LONG_NULL ? null : v;
                }
                case ColumnType.FLOAT -> {
                    final float v = record.getFloat(col);
                    yield Numbers.isFinite(v) ? v : null;
                }
                case ColumnType.DOUBLE -> {
                    final double v = record.getDouble(col);
                    yield Numbers.isFinite(v) ? v : null;
                }
                case ColumnType.GEOBYTE -> {
                    final byte v = record.getGeoByte(col);
                    yield v == GeoHashes.BYTE_NULL ? null : (long) v;
                }
                case ColumnType.GEOSHORT -> {
                    final short v = record.getGeoShort(col);
                    yield v == GeoHashes.SHORT_NULL ? null : (long) v;
                }
                case ColumnType.GEOINT -> {
                    final int v = record.getGeoInt(col);
                    yield v == GeoHashes.INT_NULL ? null : (long) v;
                }
                case ColumnType.GEOLONG -> {
                    final long v = record.getGeoLong(col);
                    yield v == GeoHashes.NULL ? null : v;
                }
                case ColumnType.DECIMAL8 -> {
                    final byte v = record.getDecimal8(col);
                    yield v == Decimals.DECIMAL8_NULL ? null : BigInteger.valueOf(v);
                }
                case ColumnType.DECIMAL16 -> {
                    final short v = record.getDecimal16(col);
                    yield v == Decimals.DECIMAL16_NULL ? null : BigInteger.valueOf(v);
                }
                case ColumnType.DECIMAL32 -> {
                    final int v = record.getDecimal32(col);
                    yield v == Decimals.DECIMAL32_NULL ? null : BigInteger.valueOf(v);
                }
                case ColumnType.DECIMAL64 -> {
                    final long v = record.getDecimal64(col);
                    yield v == Decimals.DECIMAL64_NULL ? null : BigInteger.valueOf(v);
                }
                case ColumnType.DECIMAL128 -> {
                    record.getDecimal128(col, d128);
                    yield d128.isNull() ? null : decimal128ToBigInteger(d128);
                }
                case ColumnType.DECIMAL256 -> {
                    record.getDecimal256(col, d256);
                    yield d256.isNull() ? null : decimal256ToBigInteger(d256);
                }
                case ColumnType.UUID -> {
                    final long lo = record.getLong128Lo(col);
                    final long hi = record.getLong128Hi(col);
                    yield Uuid.isNull(lo, hi) ? null : new long[]{lo, hi};
                }
                case ColumnType.LONG128 -> new long[]{record.getLong128Lo(col), record.getLong128Hi(col)};
                case ColumnType.LONG256 -> {
                    final Long256 l256 = record.getLong256A(col);
                    yield Long256Impl.isNull(l256) ? null
                            : new long[]{l256.getLong0(), l256.getLong1(), l256.getLong2(), l256.getLong3()};
                }
                case ColumnType.STRING -> {
                    final CharSequence cs = record.getStrA(col);
                    yield cs == null ? null : cs.toString();
                }
                case ColumnType.SYMBOL -> {
                    final CharSequence cs = record.getSymA(col);
                    yield cs == null ? null : cs.toString();
                }
                case ColumnType.VARCHAR -> {
                    final Utf8Sequence u = record.getVarcharA(col);
                    if (u == null) {
                        yield null;
                    }
                    final int sz = u.size();
                    final byte[] bytes = new byte[sz];
                    for (int i = 0; i < sz; i++) {
                        bytes[i] = u.byteAt(i);
                    }
                    yield bytes;
                }
                case ColumnType.BINARY -> {
                    final BinarySequence bin = record.getBin(col);
                    if (bin == null) {
                        yield null;
                    }
                    final int len = (int) bin.length();
                    final byte[] bytes = new byte[len];
                    for (int i = 0; i < len; i++) {
                        bytes[i] = bin.byteAt(i);
                    }
                    yield bytes;
                }
                case ColumnType.ARRAY -> {
                    final ArrayView av = record.getArray(col, type);
                    if (av == null || av.isNull()) {
                        yield null;
                    }
                    final int len = av.getFlatViewLength();
                    final double[] values = new double[len];
                    for (int i = 0; i < len; i++) {
                        values[i] = av.getDouble(i);
                    }
                    yield values;
                }
                default -> null;
            };
        }

        int col(String name) {
            final Integer idx = colIndex.get(name);
            if (idx == null) {
                throw new IllegalArgumentException("unknown column: " + name);
            }
            return idx;
        }

        int colType(String name) {
            return types[col(name)];
        }

        int colCount() {
            return names.length;
        }

        String cell(int c, int r) {
            return cells[c][r];
        }

        String cell(String name, int r) {
            return cells[col(name)][r];
        }

        Object raw(int c, int r) {
            return raw[c][r];
        }

        Object raw(String name, int r) {
            return raw[col(name)][r];
        }

        boolean boolAt(String name, int r) {
            return (Boolean) raw[col(name)][r];
        }

        Integer intAt(String name, int r) {
            return (Integer) raw[col(name)][r];
        }

        Long longAt(String name, int r) {
            return (Long) raw[col(name)][r];
        }

        String strAt(String name, int r) {
            return (String) raw[col(name)][r];
        }

        byte[] utf8At(String name, int r) {
            return (byte[]) raw[col(name)][r];
        }

        double[] arrayAt(String name, int r) {
            return (double[]) raw[col(name)][r];
        }

        int symKeyAt(String name, int r) {
            return symKeys[col(name)][r];
        }

        int[] allCols() {
            final int[] cols = new int[names.length];
            for (int i = 0; i < cols.length; i++) {
                cols[i] = i;
            }
            return cols;
        }

        int[] cols(String... colNames) {
            final int[] cols = new int[colNames.length];
            for (int i = 0; i < colNames.length; i++) {
                cols[i] = col(colNames[i]);
            }
            return cols;
        }

        List<Integer> allRowIndices() {
            final List<Integer> list = new ArrayList<>(rowCount);
            for (int r = 0; r < rowCount; r++) {
                list.add(r);
            }
            return list;
        }

        List<Integer> filterIndices(IntPredicate predicate) {
            final List<Integer> list = new ArrayList<>();
            for (int r = 0; r < rowCount; r++) {
                if (predicate.test(r)) {
                    list.add(r);
                }
            }
            return list;
        }

        List<Integer> sortIndices(List<Integer> input, SortSpec... specs) {
            final List<Integer> out = new ArrayList<>(input);
            out.sort((ra, rb) -> {
                for (SortSpec spec : specs) {
                    final int cmp = compareRaw(raw[spec.col][ra], raw[spec.col][rb], types[spec.col], spec.desc, spec.nullsFirst);
                    if (cmp != 0) {
                        return cmp;
                    }
                }
                return 0;
            });
            return out;
        }

        String header(int... cols) {
            final StringBuilder sb = new StringBuilder();
            for (int i = 0; i < cols.length; i++) {
                if (i > 0) {
                    sb.append('\t');
                }
                sb.append(names[cols[i]]);
            }
            return sb.append('\n').toString();
        }

        String rowLine(int r, int... cols) {
            final StringBuilder sb = new StringBuilder();
            for (int i = 0; i < cols.length; i++) {
                if (i > 0) {
                    sb.append('\t');
                }
                sb.append(cells[cols[i]][r]);
            }
            return sb.toString();
        }

        String formatRows(List<Integer> rows, int... cols) {
            final StringBuilder sb = new StringBuilder(rows.size() * cols.length * 8 + 32);
            sb.append(header(cols));
            for (int i = 0, n = rows.size(); i < n; i++) {
                final int r = rows.get(i);
                for (int c = 0; c < cols.length; c++) {
                    if (c > 0) {
                        sb.append('\t');
                    }
                    sb.append(cells[cols[c]][r]);
                }
                sb.append('\n');
            }
            return sb.toString();
        }

        List<SetRow> toSetRows(List<Integer> rows, int... cols) {
            final List<SetRow> out = new ArrayList<>(rows.size());
            for (int i = 0, n = rows.size(); i < n; i++) {
                final int r = rows.get(i);
                final Object[] keyArr = new Object[cols.length];
                for (int c = 0; c < cols.length; c++) {
                    keyArr[c] = normalizeKeyElem(raw[cols[c]][r], types[cols[c]]);
                }
                out.add(new SetRow(TupleKey.of(keyArr), rowLine(r, cols)));
            }
            return out;
        }
    }
}
