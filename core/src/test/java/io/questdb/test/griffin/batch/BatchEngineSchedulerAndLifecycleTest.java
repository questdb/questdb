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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cairo.sql.async.QueryParallelOwnerLoop;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.sort.BatchMerge;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchUnionAllSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.functions.test.TestWorkerCloneFunctionFactory;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.histogram.org.HdrHistogram.DoubleHistogram;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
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
import java.util.function.BiConsumer;
import java.util.function.LongPredicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;


public class BatchEngineSchedulerAndLifecycleTest extends AbstractBatchEngineTest {
    @Test
    public void testCancellationStopsComputedRows() throws Exception {
        // a cancel while the rows of a computed batch wait, as in a suspended PG portal, lets the batch out and fails
        // the end rather than reporting success
        assertMemoryLeak(() -> {
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // a source that tests no breaker when it ends
            try (RecordCursorFactory factory = select("SELECT x FROM long_sequence(4)")) {
                int rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                }
                Assert.assertEquals(3, rowCount);
                breaker.reset();
                assertFactory("x\n1\n2\n3\n4\n", factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCancellationStopsTheScan() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a_int + 1 AS b, a_varchar FROM all_types WHERE a_boolean")) {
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
                    Assert.assertTrue(rowCount < 2_048);
                }
                breaker.reset();
                final StringSink expected = new StringSink();
                expected.put("b\ta_varchar\n");
                scanTable(engine, sqlExecutionContext, "all_types", (rec, meta) -> {
                    final int boolCol = meta.getColumnIndex("a_boolean");
                    if (rec.getBool(boolCol)) {
                        final int aInt = rec.getInt(meta.getColumnIndex("a_int"));
                        if (aInt == Numbers.INT_NULL) {
                            expected.put("null");
                        } else {
                            expected.put(aInt + 1);
                        }
                        expected.put('\t');
                        CursorPrinter.printColumn(rec, meta, meta.getColumnIndex("a_varchar"), expected);
                        expected.put('\n');
                    }
                });
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testClosedCursorRejectsUseAndLeavesTheNextExecutionAlone() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rewind_closed AS (SELECT x FROM long_sequence(3))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM rewind_closed WHERE x > 1")) {
                for (RecordCursorFactory owner : List.of(factory, factory.getBaseFactory())) {
                    final RecordCursor closed = owner.getCursor(sqlExecutionContext);
                    Assert.assertTrue(closed.hasNext());
                    closed.close();
                    try (RecordCursor open = owner.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals("query cursor is closed", Assert.assertThrows(IllegalStateException.class, closed::toTop).getMessage());
                        Assert.assertEquals("query cursor is closed", Assert.assertThrows(IllegalStateException.class, closed::hasNext).getMessage());
                        Assert.assertEquals("query cursor is closed", Assert.assertThrows(IllegalStateException.class, closed::size).getMessage());
                        closed.setDeliveryBlocked(true);
                        closed.setDeliveryPaused(true);
                        closed.suspendTimer();
                        closed.close();
                        Assert.assertTrue(open.hasNext());
                        Assert.assertEquals(2, open.getRecord().getLong(0));
                        open.toTop();
                        Assert.assertTrue(open.hasNext());
                        Assert.assertEquals(2, open.getRecord().getLong(0));
                        Assert.assertTrue(open.hasNext());
                        Assert.assertEquals(3, open.getRecord().getLong(0));
                        Assert.assertFalse(open.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDeliveryCompetingFailures() throws Exception {
        // document 07, ordered gather, and document 21, section 2: two drivers fail in different morsels, the later
        // morsel first, see CompetingFailures. A consumer that reads the rows in order, as the result does, raises the
        // earliest failing morsel's error after the rows before it. Any other consumer that reads every row, an
        // aggregate or a hash build, takes the first failure to arrive at once, the last row's, while an earlier
        // morsel still holds its driver; the factory then runs again and returns the expected rows.
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 120)::INT k, x v FROM long_sequence(500))", context);
            context.changePageFrameSizes(64, 64);
            final String filter = " WHERE test_latched_counter() AND id > 0";
            // {query, the operation whose drivers fail}
            final String[][] ordered = {
                    {"SELECT id, v FROM d" + filter, "Table Scan"}
            };
            final long[] sumByK = new long[97];
            final long[] modSumByK = new long[97];
            long totalSumV = 0;
            final ObjList<LongList> idsByK = new ObjList<>(97);
            for (int k = 0; k < 97; k++) {
                idsByK.add(new LongList());
            }
            for (long x = 1; x <= 20_000; x++) {
                final int k = (int) ((x * 62L) % 97L);
                idsByK.getQuick(k).add(x);
                if (x % 7 != 0) {
                    final long v = x * 3L - 30_000L;
                    sumByK[k] += v;
                    modSumByK[k] += v % 10L;
                    totalSumV += v;
                }
            }
            final StringSink sumByKSink = new StringSink();
            sumByKSink.put("k\ts\n");
            final StringSink modSumByKSink = new StringSink();
            modSumByKSink.put("k\ts\n");
            for (int k = 0; k < 97; k++) {
                sumByKSink.put(k).put('\t').put(sumByK[k]).put('\n');
                modSumByKSink.put(k).put('\t').put(modSumByK[k]).put('\n');
            }
            final StringSink joinSink = new StringSink();
            joinSink.put("v\tid\n");
            for (long ux = 1; ux <= 500; ux++) {
                final int uk = (int) (ux % 120L);
                if (uk < 97) {
                    final LongList ids = idsByK.getQuick(uk);
                    for (int i = 0, n = ids.size(); i < n; i++) {
                        joinSink.put(ux).put('\t').put(ids.getQuick(i)).put('\n');
                    }
                }
            }
            final String[][] arrivals = {
                    {"SELECT k, sum(v) s FROM d" + filter + " GROUP BY k ORDER BY k", "Partial Group By", sumByKSink.toString()},
                    {"SELECT k, sum(v) s FROM d" + filter + " GROUP BY k", "Partial Group By", sumByKSink.toString()},
                    {"SELECT k, sum((v % 10)::DECIMAL(4, 0)) s FROM d" + filter + " GROUP BY k", "Partial Group By", modSumByKSink.toString()},
                    {"SELECT count(), sum(v) FROM d" + filter, "Partial Group By", "count\tsum\n20000\t" + totalSumV + "\n"},
                    {"SELECT /*+ leading(u d) */ u.v, d.id FROM (SELECT * FROM u WHERE v > 0) u JOIN (SELECT * FROM d" + filter + ") d ON u.k = d.k", "Hash Build", joinSink.toString()}
            };
            try {
                for (String[] query : ordered) {
                    final String sql = query[0];
                    Assert.assertEquals(sql, 1, countPlanLines(explainBatch(compiler, context, sql), query[1], 4));
                    // the late row's morsel is within the claim window of an ordered gather whose head the early one holds
                    final CompetingFailures failures = new CompetingFailures(800, true);
                    final String actual;
                    try {
                        actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                    Assert.assertFalse(sql, failures.isGuardFired());
                    final long held = failures.heldId();
                    Assert.assertTrue(sql + ": no driver read an early row", held > 0);
                    final long firstFail = Math.min(held, 800);
                    final StringSink expectedOrdered = new StringSink();
                    expectedOrdered.put("id\tv\n");
                    for (long x = 1; x < firstFail; x++) {
                        expectedOrdered.put(x).put('\t');
                        if (x % 7 == 0) {
                            expectedOrdered.put("null");
                        } else {
                            expectedOrdered.put(x * 3L - 30_000L);
                        }
                        expectedOrdered.put('\n');
                    }
                    expectedOrdered.put("error: fails at ").put(firstFail).put('\n');
                    TestUtils.assertContains(sql, actual, "error: fails at " + held + "\n");
                    TestUtils.assertEquals(sql, expectedOrdered, actual);
                }
                for (String[] query : arrivals) {
                    final String arrival = query[0];
                    Assert.assertEquals(arrival, 1, countPlanLines(explainBatch(compiler, context, arrival), query[1], 4));
                    // the last row, which fails once a worker holds an earlier row
                    final CompetingFailures unordered = new CompetingFailures(20_000, false);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(arrival, context).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                try {
                                    // a result that reads every contribution has no row before the failure
                                    Assert.assertFalse(cursor.hasNext());
                                    Assert.fail(arrival);
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "fails at 20000");
                                }
                                Assert.assertFalse(unordered.isGuardFired());
                                Assert.assertTrue("no worker read an early row", unordered.heldId() > 0);
                                unordered.stopFailing();
                            }
                            TestLatchedCounterFunctionFactory.reset(null);
                            final String expected = query[2];
                            context.setQueryEngine(QueryEngine.BATCH);
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            final boolean isSorted = arrival.contains("ORDER BY");
                            TestUtils.assertEquals(arrival, isSorted ? expected : sortedRows(expected), isSorted ? actual : sortedRows(actual));
                        }
                    } finally {
                        unordered.stopFailing();
                        TestLatchedCounterFunctionFactory.reset(null);
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDeliveryDirectStateMerge() throws Exception {
        // every driver merges its rows into its own state, which the owner merges: no row batch reaches a gather
        for (int workers : new int[]{2, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                createDeliveryTable(engine, context);
                context.changePageFrameSizes(64, 64);
                try {
                    final String plan = explainBatch(compiler, context, "SELECT count(v), min(v), max(v), sum(v) FROM d WHERE keep");
                    if (workers == 4) {
                        TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                                ---------------------------------------------------
                                | Id | Seg | Operation          | Table | Workers |
                                ---------------------------------------------------
                                |  0 | S0  | Group By           |       |       1 |
                                ---------------------------------------------------
                                |  1 | S1  | └─Partial Group By |       |       4 |
                                |* 2 | S1  |   └─Table Scan     | d     |       4 |
                                ---------------------------------------------------
                                
                                  0 - values: [count(v), min(v), max(v), sum(v)]
                                  2 - filter: keep
                                      read after filter: v
                                
                                Note
                                  - operation 0 merges partial groups
                                """), plan);
                    }
                    TestUtils.assertNotContains(plan, "Gather");
                    // empty, all NULL, full and sparse input (keep id referenced so column 0 stays id for MorselHold)
                    final String[] predicates = {"id < 0", "id > 0 AND keep AND v IS NULL", "id > 0", "id % 997 = 0", "id > 0 AND keep"};
                    for (int p = 0; p < predicates.length; p++) {
                        final String predicate = predicates[p];
                        final String sql = "SELECT count(v), min(v), max(v), sum(v), count() FROM d WHERE test_latched_counter() AND " + predicate;
                        long countV = 0;
                        long minV = Long.MAX_VALUE;
                        long maxV = Long.MIN_VALUE;
                        long sumV = 0;
                        long countAll = 0;
                        for (long x = 1; x <= 20_000; x++) {
                            final boolean keep = x % 5 == 0;
                            final boolean isNull = x % 7 == 0;
                            final boolean matches = switch (p) {
                                case 0 -> false;
                                case 1 -> keep && isNull;
                                case 2 -> true;
                                case 3 -> x % 997 == 0;
                                case 4 -> keep;
                                default -> throw new AssertionError();
                            };
                            if (matches) {
                                countAll++;
                                if (!isNull) {
                                    final long v = x * 3L - 30_000L;
                                    countV++;
                                    if (v < minV) {
                                        minV = v;
                                    }
                                    if (v > maxV) {
                                        maxV = v;
                                    }
                                    sumV += v;
                                }
                            }
                        }
                        final String expected = "count\tmin\tmax\tsum\tcount1\n" + countV + '\t'
                                + (countV == 0 ? "null" : minV) + '\t'
                                + (countV == 0 ? "null" : maxV) + '\t'
                                + (countV == 0 ? "null" : sumV) + '\t'
                                + countAll + '\n';
                        final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                        try {
                            TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                            Assert.assertFalse(sql, hold.isGuardFired());
                        } finally {
                            TestLatchedCounterFunctionFactory.reset(null);
                        }
                    }
                } finally {
                    context.restoreToDefaultPageFrameSizes();
                }
                engine.execute("DROP TABLE d", context);
            });
        }
    }

    @Test
    public void testDeliveryFourTableHashJoinGathersOnlyTheProbeStream() throws Exception {
        // document 22, section 1: three probes share the drivers of t, each build reads its scan's drivers through local
        // sinks, and only the probe stream reaches an ordered exchange, for the result
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::int id, (x % 6)::int k, (x % 4)::int j, timestamp_sequence('2024-01-01', 600_000_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT x::int k, (x * 10)::int v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::int j, (x * 100)::int c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT (x * 100)::int c, rnd_varchar('e', 'f') e FROM long_sequence(400))", context);
            final String sql = "SELECT t.id, u.v, w.c, y.e FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN y ON w.c = y.c";
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                    --------------------------------------------------------
                    |  Id | Seg | Operation              | Table | Workers |
                    --------------------------------------------------------
                    |   0 | S0  | Ordered Gather         |       |       1 |
                    --------------------------------------------------------
                    |   1 | S1  | └─Projection           |       |       4 |
                    |*  2 | S1  |   └─Hash Join          |       |       4 |
                    |*  3 | S1  |     ├─Hash Join        |       |       4 |
                    |*  4 | S1  |     │ ├─Hash Join      |       |       4 |
                    |   5 | S1  |     │ │ ├─Table Scan   | t     |       4 |
                    --------------------------------------------------------
                    |   6 | S2  |     │ │ └─Hash Build   |       |       4 |
                    |   7 | S2  |     │ │   └─Table Scan | u     |       4 |
                    --------------------------------------------------------
                    |   8 | S3  |     │ └─Hash Build     |       |       4 |
                    |   9 | S3  |     │   └─Table Scan   | w     |       4 |
                    --------------------------------------------------------
                    |  10 | S4  |     └─Hash Build       |       |       4 |
                    |  11 | S4  |       └─Table Scan     | y     |       4 |
                    --------------------------------------------------------
                    
                       1 - columns: [t.id, u.v, w.c, y.e]
                       2 - condition: w.c = y.c
                       3 - condition: t.j = w.j
                       4 - condition: t.k = u.k
                    
                    Note
                      - operation 0 restores scan order for the result
                    """), explainBatch(compiler, context, sql));
            final Map<Integer, String> yByC = new HashMap<>();
            final StringSink cell = new StringSink();
            scanTable(engine, context, "y", (rec, meta) -> {
                final int c = rec.getInt(0);
                if (c == 100 || c == 200 || c == 300) {
                    cell.clear();
                    CursorPrinter.printColumn(rec, meta, 1, cell);
                    yByC.put(c, cell.toString());
                }
            });
            final StringSink expected = new StringSink();
            expected.put("id\tv\tc\te\n");
            for (int x = 1; x <= 20_000; x++) {
                final int k = x % 6;
                final int j = x % 4;
                if (k != 0 && j != 0) {
                    final int c = j * 100;
                    expected.put(x).put('\t').put(k * 10).put('\t').put(c).put('\t').put(yByC.get(c)).put('\n');
                }
            }
            assertBatchParallel(compiler, context, sql, expected.toString(), false);
        });
    }

    @Test
    public void testDeliveryKeyedGroupByDeliversItsGroupsInAnyOrder() throws Exception {
        // the groups reach the result in no order, also under a filter and UNION ALL, so the drivers keep partial groups
        // that merge as they arrive, with no gather: the rows are those of a serial execution, also when a later morsel
        // finishes first. A LIMIT without ORDER BY takes any of them
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            context.changePageFrameSizes(64, 64);
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ---------------------------------------------------
                        | Id | Seg | Operation          | Table | Workers |
                        ---------------------------------------------------
                        |  0 | S0  | Group By           |       |       4 |
                        ---------------------------------------------------
                        |  1 | S1  | └─Partial Group By |       |       4 |
                        |  2 | S1  |   └─Table Scan     | d     |       4 |
                        ---------------------------------------------------
                        
                          0 - keys: [k]
                              values: [sum(v) AS s]
                        
                        Note
                          - operation 0 merges partial groups
                        """), explainBatch(compiler, context, "SELECT k, sum(v) s FROM d GROUP BY k"));
                final String[] queries = {
                        "SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k",
                        "SELECT * FROM (SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k) WHERE s > 0",
                        "SELECT k, first(v) fv FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k",
                        "SELECT k, count() c FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k UNION ALL SELECT k, count() FROM d WHERE keep GROUP BY k",
                };
                for (String sql : queries) {
                    final String expected = printRows(compiler, serial, sql, QueryEngine.BATCH);
                    final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                    try {
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                        Assert.assertFalse(sql, hold.isGuardFired());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
                final Set<String> groups = new HashSet<>(printRows(compiler, serial, queries[0], QueryEngine.BATCH).lines().skip(1).toList());
                for (int limit : new int[]{5, -3}) {
                    final String sql = queries[0] + " LIMIT " + limit;
                    final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                    try {
                        final List<String> rows = printRows(compiler, context, sql, QueryEngine.BATCH).lines().skip(1).toList();
                        Assert.assertEquals(sql, Math.abs(limit), new HashSet<>(rows).size());
                        Assert.assertEquals(sql, Math.abs(limit), rows.size());
                        Assert.assertTrue(sql, groups.containsAll(rows));
                        Assert.assertFalse(sql, hold.isGuardFired());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDeliveryKeyedGroupByIsUnorderedForConsumersThatReadNoOrder() throws Exception {
        // a sort, a further aggregate and a join build read no layout of the groups, so the partial groups stay in
        // their drivers and merge without a gather, also when a later morsel finishes first
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            context.changePageFrameSizes(64, 64);
            try {
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ---------------------------------------------------------
                        | Id | Seg | Operation                | Table | Workers |
                        ---------------------------------------------------------
                        |  0 | S0  | Ordered Gather           |       |       1 |
                        ---------------------------------------------------------
                        |  1 | S1  | └─Sort                   |       |       4 |
                        ---------------------------------------------------------
                        |  2 | S2  |   └─Partial Sort         |       |       4 |
                        |  3 | S2  |     └─Group By           |       |       4 |
                        ---------------------------------------------------------
                        |  4 | S3  |       └─Partial Group By |       |       4 |
                        |  5 | S3  |         └─Table Scan     | d     |       4 |
                        ---------------------------------------------------------
                        
                          1 - keys: [k]
                          3 - keys: [k]
                              values: [sum(v) AS s]
                        
                        Note
                          - operation 0 restores sort order for the result
                          - operation 3 merges partial groups
                        """), explainBatch(compiler, context, "SELECT k, sum(v) s FROM d GROUP BY k ORDER BY k"));
                final long[] sumByK = new long[97];
                final long[] dCountByK = new long[97];
                final long[] firstVByK = new long[97];
                final boolean[] hasFirstByK = new boolean[97];
                final long[] lastVByK = new long[97];
                long totalSumV = 0;
                for (long x = 1; x <= 20_000; x++) {
                    final int k = (int) ((x * 62L) % 97L);
                    final long v = x % 7 == 0 ? Numbers.LONG_NULL : x * 3L - 30_000L;
                    dCountByK[k]++;
                    if (!hasFirstByK[k]) {
                        hasFirstByK[k] = true;
                        firstVByK[k] = v;
                    }
                    lastVByK[k] = v;
                    if (v != Numbers.LONG_NULL) {
                        sumByK[k] += v;
                        totalSumV += v;
                    }
                }
                final long[] uCountByK = new long[97];
                final long[] uSumByK = new long[97];
                for (long ux = 1; ux <= 500; ux++) {
                    final int uk = (int) (ux % 120L);
                    if (uk < 97) {
                        uCountByK[uk]++;
                        uSumByK[uk] += ux;
                    }
                }
                final StringSink exp0 = new StringSink();
                exp0.put("k\ts\n");
                final StringSink exp2 = new StringSink();
                exp2.put("k\tfv\tlv\n");
                final StringSink exp4 = new StringSink();
                exp4.put("k\ts\tc\n");
                for (int k = 0; k < 97; k++) {
                    exp0.put(k).put('\t').put(sumByK[k]).put('\n');
                    exp2.put(k).put('\t').put(firstVByK[k] == Numbers.LONG_NULL ? "null" : Long.toString(firstVByK[k])).put('\t')
                            .put(lastVByK[k] == Numbers.LONG_NULL ? "null" : Long.toString(lastVByK[k])).put('\n');
                    exp4.put(k).put('\t').put(dCountByK[k] * uSumByK[k]).put('\t').put(dCountByK[k] * uCountByK[k]).put('\n');
                }
                final StringSink exp3 = new StringSink();
                exp3.put("id\ts\n");
                for (long x = 1; x <= 20_000; x++) {
                    exp3.put(x).put('\t').put(sumByK[(int) ((x * 62L) % 97L)]).put('\n');
                }
                final String[][] queries = {
                        {"SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k ORDER BY k", exp0.toString()},
                        {"SELECT count(), sum(s) FROM (SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k)", "count\tsum\n97\t" + totalSumV + "\n"},
                        {"SELECT k, first(v) fv, last(v) lv FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k ORDER BY k", exp2.toString()},
                        {"SELECT d.id, g.s FROM d JOIN (SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k) g ON d.k = g.k", exp3.toString()},
                        // the probe drivers aggregate their rows in partial states, which merge with no gather
                        {"SELECT d.k, sum(u.v) s, count() c FROM d JOIN u ON d.k = u.k GROUP BY d.k ORDER BY d.k", exp4.toString()},
                };
                engine.execute("CREATE TABLE u AS (SELECT (x % 120)::int k, x v FROM long_sequence(500))", context);
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String plan = explainBatch(compiler, context, sql);
                    // the result alone gathers rows: those of the join's probe stream, or those of the sort
                    Assert.assertEquals(plan, sql.contains("g.s") || sql.contains("ORDER BY") ? 1 : 0,
                            plan.lines().filter(line -> line.contains("Ordered Gather")).count());
                    if (sql.contains("ORDER BY")) {
                        TestUtils.assertContains(plan, "operation 0 restores sort order for the result");
                    }
                    TestUtils.assertNotContains(plan, "└─Gather");
                    if (sql.contains("u.v")) {
                        TestUtils.assertContains(plan, "merges partial groups");
                    }
                    final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                    try {
                        TestUtils.assertEquals(sql, query[1], printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertFalse(sql, hold.isGuardFired());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDeliveryOrderedStreamNamesItsConsumerAndRestoresScanOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            context.changePageFrameSizes(64, 64);
            try {
                TestUtils.assertContains(explainBatch(compiler, context, "SELECT id, v FROM d WHERE id > 0"), "restores scan order for the result");
                TestUtils.assertContains(explainBatch(compiler, context, "SELECT id, v FROM d WHERE id > 0 LIMIT 7"), "restores scan order for Limit");
                // the first morsel in delivery order waits until a later one has run: the head of a forward scan, the
                // tail of a backward one (symmetric 4-frame lookahead so non-head LIMIT parking does not stall release)
                final long[][] holds = {{0, 64, 300, Long.MAX_VALUE}, {19_937, Long.MAX_VALUE, 0, 19_740}};
                final String[] suffixes = {"", " LIMIT 7", " LIMIT -7", " LIMIT 3, 9"};
                final String[] predicates = {"id > 0", "(id < 100 OR id > 19_000)"};
                for (int direction = 0; direction < 2; direction++) {
                    for (int sIdx = 0; sIdx < suffixes.length; sIdx++) {
                        final String suffix = suffixes[sIdx];
                        for (int pIdx = 0; pIdx < predicates.length; pIdx++) {
                            final String predicate = predicates[pIdx];
                            final String sql = "SELECT id, v FROM d WHERE test_latched_counter() AND " + predicate
                                    + (direction == 0 ? "" : " ORDER BY ts DESC") + suffix;
                            final LongList matchedIds = new LongList();
                            if (direction == 0) {
                                for (long x = 1; x <= 20_000; x++) {
                                    if (pIdx == 0 || x < 100 || x > 19_000) {
                                        matchedIds.add(x);
                                    }
                                }
                            } else {
                                for (long x = 20_000; x >= 1; x--) {
                                    if (pIdx == 0 || x < 100 || x > 19_000) {
                                        matchedIds.add(x);
                                    }
                                }
                            }
                            final int total = matchedIds.size();
                            final int lo = switch (sIdx) {
                                case 0, 1 -> 0;
                                case 2 -> Math.max(0, total - 7);
                                case 3 -> Math.min(3, total);
                                default -> throw new AssertionError();
                            };
                            final int hi = switch (sIdx) {
                                case 0, 2 -> total;
                                case 1 -> Math.min(7, total);
                                case 3 -> Math.min(9, total);
                                default -> throw new AssertionError();
                            };
                            final StringSink exp = new StringSink();
                            exp.put("id\tv\n");
                            for (int i = lo; i < hi; i++) {
                                final long x = matchedIds.getQuick(i);
                                exp.put(x).put('\t');
                                if (x % 7 == 0) {
                                    exp.put("null");
                                } else {
                                    exp.put(x * 3L - 30_000L);
                                }
                                exp.put('\n');
                            }
                            assertBatchHeld(compiler, context, sql, exp.toString(), holds[direction], true);
                        }
                    }
                }
                // the first observation anchors the buckets: one thread reads the morsel that has it before the drivers,
                // which form the buckets, start, so the morsel after it waits
                final String sample = "SELECT ts, count() c, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 "
                        + "SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
                assertPlanLine(compiler, context, sample, "Sample By", 4);
                final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
                final StringSink sampleExpected = new StringSink();
                sampleExpected.put("ts\tc\ts\n");
                for (int b = 0; b < 6; b++) {
                    final long startX = b * 3_600L + 1;
                    final long endX = Math.min(20_000L, (b + 1) * 3_600L);
                    long sumV = 0;
                    for (long x = startX; x <= endX; x++) {
                        if (x % 7 != 0) {
                            sumV += x * 3L - 30_000L;
                        }
                    }
                    appendMicros(sampleExpected, baseTs + b * 3_600_000_000L);
                    sampleExpected.put('\t').put(endX - startX + 1).put('\t').put(sumV).put('\n');
                }
                assertBatchHeld(compiler, context, sample, sampleExpected.toString(), new long[]{65, 129, 300, Long.MAX_VALUE}, true);
                // a random stream, which the consumer calls once per row in scan order
                final String random = "SELECT id, rnd_long() r FROM d WHERE test_latched_counter() AND id % 3 = 0 LIMIT 40";
                final Rnd rnd = new Rnd(17, 7);
                final StringSink randomExpected = new StringSink();
                randomExpected.put("id\tr\n");
                for (int i = 1; i <= 40; i++) {
                    randomExpected.put(i * 3L).put('\t').put(rnd.nextLong()).put('\n');
                }
                context.setRandom(new Rnd(17, 7));
                final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                try {
                    TestUtils.assertEquals(randomExpected, printRows(compiler, context, random, QueryEngine.BATCH));
                    Assert.assertFalse(hold.isGuardFired());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                // a row that fails after a valid prefix, while later morsels have rows ready: the prefix, then the error
                final StringSink prefix = new StringSink();
                prefix.put("id\tv\n");
                for (long x = 1; x < 5_000; x++) {
                    prefix.put(x).put('\t');
                    if (x % 7 == 0) {
                        prefix.put("null");
                    } else {
                        prefix.put(x * 3L - 30_000L);
                    }
                    prefix.put('\n');
                }
                prefix.put("error: fails at 5000\n");
                final MorselHold failing = new MorselHold(0, 64, 300, Long.MAX_VALUE, 5_000);
                try {
                    TestUtils.assertEquals(prefix, printRows(compiler, context, "SELECT id, v FROM d WHERE test_latched_counter() AND id > 0", QueryEngine.BATCH));
                    Assert.assertFalse(failing.isGuardFired());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDeliveryRelayedJoinOverGroupsAsMultiset() throws Exception {
        // the probe input is a keyed aggregate whose groups have no order through the join: the result is a multiset
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::int id, (x % 100)::int k, x::timestamp ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 2)::int v, x::int k FROM long_sequence(300))", context);
            final String sql = "SELECT x.k, u.v FROM (SELECT k, max(id) m FROM t GROUP BY k) x LEFT JOIN u ON x.k = u.k";
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + EXPLAIN_RELAYED_JOIN), explainBatch(compiler, context, sql));
            final StringSink expected = new StringSink();
            expected.put("k\tv\n0\tnull\n");
            for (int k = 1; k < 100; k++) {
                expected.put(k).put('\t').put(k * 2).put('\n');
            }
            TestUtils.assertEquals(sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
        });
    }

    @Test
    public void testDeliveryScanThatFailsToOpenReleasesDriversItNeverOpened() throws Exception {
        // a plan compiled before its table changed fails to open its scan with the out-of-date signal, so its driver
        // segment releases drivers that never opened, in the first execution and again: the failure carries nothing
        // suppressed, nothing leaks, and the query compiled again returns the expected rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE d AS (SELECT x id, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT id FROM d WHERE id % 7 = 0";
            context.changePageFrameSizes(64, 64);
            try {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    engine.execute("ALTER TABLE d ADD COLUMN z INT", context);
                    for (int i = 0; i < 2; i++) {
                        final TableReferenceOutOfDateException e = Assert.assertThrows(TableReferenceOutOfDateException.class,
                                () -> factory.getCursor(context));
                        Assert.assertArrayEquals(new Throwable[0], e.getSuppressed());
                        Assert.assertNull(context.getMemoryTracker());
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                final StringSink expected = new StringSink();
                expected.put("id\n");
                for (long x = 7; x <= 2_000; x += 7) {
                    expected.put(x).put('\n');
                }
                TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDeliverySerialKeyedGroupByExplainsWhyItRunsOnOneDriver() throws Exception {
        // a keyed aggregate whose input's drivers keep no partial groups says why: its aggregate accumulates values in
        // input order, as isOrdered() does, it groups by a key that one thread computes, or an aggregate argument has no
        // parallel support; a keyed aggregate whose drivers keep partial groups notes none of it, also where its input, a
        // LIMIT, is one stream, whose batches the drivers claim, and where it computes grouping sets
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(64, 64);
            try {
                final long[] sumByK = new long[97];
                final long[] modSumByK = new long[97];
                final long[] sumByKMod7 = new long[7];
                final long[] firstVPlus1ByK = new long[97];
                final boolean[] hasFirstByK = new boolean[97];
                final long[] sumByK5000 = new long[97];
                long sumKeepTrue = 0;
                long sumKeepFalse = 0;
                for (long x = 1; x <= 20_000; x++) {
                    final int k = (int) ((x * 62L) % 97L);
                    final long v = x % 7 == 0 ? Numbers.LONG_NULL : x * 3L - 30_000L;
                    if (!hasFirstByK[k]) {
                        hasFirstByK[k] = true;
                        firstVPlus1ByK[k] = v == Numbers.LONG_NULL ? Numbers.LONG_NULL : v + 1;
                    }
                    if (v != Numbers.LONG_NULL) {
                        sumByK[k] += v;
                        modSumByK[k] += v % 10L;
                        sumByKMod7[k % 7] += v;
                        if (x <= 5_000) {
                            sumByK5000[k] += v;
                        }
                        if (x % 5 == 0) {
                            sumKeepTrue += v;
                        } else {
                            sumKeepFalse += v;
                        }
                    }
                }
                final StringSink isOrderedExp = new StringSink();
                isOrderedExp.put("k\tm\n");
                final StringSink serialKeyExp = new StringSink();
                serialKeyExp.put("m\ts\n");
                final StringSink kSumExp = new StringSink();
                kSumExp.put("k\ts\n");
                final StringSink modSumExp = new StringSink();
                modSumExp.put("k\ts\n");
                final StringSink kOnlyExp = new StringSink();
                kOnlyExp.put("k\n");
                final StringSink firstPlus1Exp = new StringSink();
                firstPlus1Exp.put("k\tf\n");
                final StringSink modeExp = new StringSink();
                modeExp.put("k\tm\n");
                final StringSink groupingSetsExp = new StringSink();
                groupingSetsExp.put("k\tkeep\ts\n");
                final StringSink limit5000Exp = new StringSink();
                limit5000Exp.put("k\ts\n");
                for (int k = 0; k < 97; k++) {
                    isOrderedExp.put(k).put("\ttrue\n");
                    serialKeyExp.put(k).put('\t').put(sumByK[k]).put('\n');
                    kSumExp.put(k).put('\t').put(sumByK[k]).put('\n');
                    modSumExp.put(k).put('\t').put(modSumByK[k]).put('\n');
                    kOnlyExp.put(k).put('\n');
                    firstPlus1Exp.put(k).put('\t').put(firstVPlus1ByK[k] == Numbers.LONG_NULL ? "null" : Long.toString(firstVPlus1ByK[k])).put('\n');
                    modeExp.put(k).put('\t').put(k).put('\n');
                    groupingSetsExp.put(k).put("\tfalse\t").put(sumByK[k]).put('\n');
                    limit5000Exp.put(k).put('\t').put(sumByK5000[k]).put('\n');
                }
                groupingSetsExp.put("null\tfalse\t").put(sumKeepFalse).put('\n');
                groupingSetsExp.put("null\ttrue\t").put(sumKeepTrue).put('\n');
                final StringSink kMod7Exp = new StringSink();
                kMod7Exp.put("m\ts\n");
                for (int m = 0; m < 7; m++) {
                    kMod7Exp.put(m).put('\t').put(sumByKMod7[m]).put('\n');
                }
                // {query, the note of its Group By, expected rows}
                final String[][] serial = {
                        {"SELECT k, isOrdered(id) m FROM d GROUP BY k", "accumulates values in input order", isOrderedExp.toString()},
                        {"SELECT serial_id(k) m, sum(v) s FROM d GROUP BY m", "groups by a key that cannot run in parallel", serialKeyExp.toString()},
                        {"SELECT k, sum(serial_id(v)) s FROM d GROUP BY k", "evaluates an aggregate that cannot run in parallel", kSumExp.toString()}
                };
                for (String[] query : serial) {
                    final String plan = explainBatch(compiler, context, query[0]);
                    Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.startsWith("|  0 | S0  | Group By ") && line.endsWith(" 1 |")));
                    TestUtils.assertContains(plan, "operation 0 runs on one driver as it " + query[1]);
                    TestUtils.assertEquals(query[0], sortedRows(query[2]),
                            sortedRows(printRows(compiler, context, query[0], QueryEngine.BATCH)));
                }
                final String ordered = "SELECT k, sum((v % 10)::DECIMAL(4, 0)) s FROM d GROUP BY k";
                TestUtils.assertContains(explainBatch(compiler, context, ordered), "Partial Group By");
                TestUtils.assertEquals(sortedRows(modSumExp), sortedRows(printRows(compiler, context, ordered, QueryEngine.BATCH)));
                // one driver computes a random projection, whose batches the drivers of the aggregate claim
                final String random = explainBatch(compiler, context, "SELECT k, sum(r) s FROM (SELECT k, rnd_int(0, 9, 0) r FROM d) GROUP BY k");
                Assert.assertEquals(random, 1, countPlanLines(random, "Partial Group By", 4));
                Assert.assertEquals(random, 1, countPlanLines(random, "Projection", 1));
                final String parallel = explainBatch(compiler, context, "SELECT k, sum(v) s FROM d GROUP BY k");
                TestUtils.assertContains(parallel, "merges partial groups");
                TestUtils.assertNotContains(parallel, "runs on one driver");
                // so does a SYMBOL the drivers compute, whose dictionary they share
                final String symbol = "SELECT k::SYMBOL m, sum(v) s FROM d GROUP BY m";
                final String symbolPlan = explainBatch(compiler, context, symbol);
                TestUtils.assertContains(symbolPlan, "merges partial groups");
                TestUtils.assertNotContains(symbolPlan, "runs on one driver");
                TestUtils.assertEquals(sortedRows(serialKeyExp), sortedRows(printRows(compiler, context, symbol, QueryEngine.BATCH)));
                // a computed key that the merge computes again keeps partial groups, as first() of a computed value does,
                // whose kernel merges by the tokens of its rows, and so do keys without an aggregate
                final String[][] distributed = {
                        {"SELECT k FROM d GROUP BY k", "merges partial groups", kOnlyExp.toString()},
                        {"SELECT k % 7 m, sum(v) s FROM d GROUP BY m", "merges partial groups", kMod7Exp.toString()},
                        {"SELECT k, first(v + 1) f FROM d GROUP BY k", "merges partial groups", firstPlus1Exp.toString()},
                        {"SELECT k, mode(k::LONG) m FROM d GROUP BY k", "merges partial groups", modeExp.toString()},
                        {"SELECT k, keep, sum(v) s FROM d GROUP BY GROUPING SETS ((k), (keep))", "merges partial groups", groupingSetsExp.toString()},
                        {"SELECT k, sum(v) s FROM (d LIMIT 5_000) GROUP BY k", "merges partial groups", limit5000Exp.toString()}
                };
                for (String[] query : distributed) {
                    final String plan = explainBatch(compiler, context, query[0]);
                    TestUtils.assertContains(query[0], plan, query[1]);
                    TestUtils.assertNotContains(query[0], plan, "runs on one driver");
                    TestUtils.assertEquals(query[0], sortedRows(query[2]),
                            sortedRows(printRows(compiler, context, query[0], QueryEngine.BATCH)));
                }
                TestUtils.assertNotContains(explainBatch(compiler, context, "SELECT isOrdered(v) m FROM d"), "runs on one driver");
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testExplainDoesNotExecute() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 'a', 1), ('2024-01-02', 'b', 2)");
            execute("CREATE TABLE src (ts TIMESTAMP)");
            execute("INSERT INTO src VALUES (0)");
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            // the key sub-query runs when the pipeline opens
            final String sql = "SELECT * FROM t WHERE s IN (SELECT test_timestamp_counter(ts)::STRING FROM src) LATEST ON ts PARTITION BY s";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String format : new String[]{"", "(FORMAT BASIC) ", "(FORMAT ALL) ", "(FORMAT JSON) "}) {
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursorFactory factory = select("EXPLAIN " + format + sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    Assert.assertEquals(format, 0, TestTimestampCounterFactory.COUNTER.get());
                }
                TestTimestampCounterFactory.COUNTER.set(0);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(0, count(factory, sqlExecutionContext));
                }
                Assert.assertEquals(1, TestTimestampCounterFactory.COUNTER.get());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExplainExpressionsAsSql() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, b LONG, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // each filter, as EXPLAIN shows it, and the columns the scan reads after it when it reads the column files
            // explicitly: those the filter does not name
            final String[] cases = {
                    "a > 0 AND b < 5", "a > 0 AND b < 5", "s, v, ts",
                    "a > 0 OR b < 5 AND a < 3", "a > 0 OR b < 5 AND a < 3", "s, v, ts",
                    "(a > 0 OR b < 5) AND a < 3", "(a > 0 OR b < 5) AND a < 3", "s, v, ts",
                    "a > 0 AND (b < 5 AND a < 3)", "a > 0 AND b < 5 AND a < 3", "s, v, ts",
                    "NOT a > 0", "NOT a > 0", "b, s, v, ts",
                    "a IN (1, 2, 3)", "a IN (1, 2, 3)", "b, s, v, ts",
                    "a NOT IN (1, 2)", "a NOT IN (1, 2)", "b, s, v, ts",
                    "a BETWEEN 1 AND 5", "a BETWEEN 1 AND 5", "b, s, v, ts",
                    "a NOT BETWEEN b - 1 AND b + 1", "a NOT BETWEEN b - 1 AND b + 1", "s, v, ts",
                    "v LIKE 'a%'", "v LIKE 'a%'", "a, b, s, ts",
                    "v ILIKE 'a%'", "v ILIKE 'a%'", "a, b, s, ts",
                    "v NOT LIKE 'a%'", "v NOT LIKE 'a%'", "a, b, s, ts",
                    "v NOT ILIKE 'a%'", "v NOT ILIKE 'a%'", "a, b, s, ts",
                    "v ~ 'a.*'", "v ~ 'a.*'", "a, b, s, ts",
                    "s IS NULL", "s IS NULL", "a, b, v, ts",
                    "s IS NOT NULL", "s IS NOT NULL", "a, b, v, ts",
                    "a + b * 2 > 3", "a + b * 2 > 3", "s, v, ts",
                    "(a + b) * 2 > 3", "(a + b) * 2 > 3", "s, v, ts",
                    "a - (b - 1) > 0", "a - (b - 1) > 0", "s, v, ts",
                    "a - b - 1 > 0", "a - b - 1 > 0", "s, v, ts",
                    "-a > 0", "-a > 0", "b, s, v, ts",
                    "-(a + b) > 0", "-(a + b) > 0", "s, v, ts",
                    "(a + 1)::long > b", "(a + 1)::LONG > b", "s, v, ts",
                    "a % 3 = 0 AND a & 1 = 1", "a % 3 = 0 AND a & 1 = 1", "b, s, v, ts",
                    "(a & 1) + 1 = 1", "(a & 1) + 1 = 1", "b, s, v, ts",
                    "s IN ('x', 'y')", "s IN ('x', 'y')", "a, b, v, ts",
                    "a <> 1", "a != 1", "b, s, v, ts",
                    "a = 1 AND (b = 2 OR b > 3)", "a = 1 AND (b = 2 OR b > 3)", "s, v, ts",
                    // the optimiser merges the tests of one value into a list
                    "a = 1 AND (b = 2 OR b = 3)", "a = 1 AND b IN (2, 3)", "s, v, ts",
                    "(a > 0) = (b > 0)", "(a > 0) = (b > 0)", "s, v, ts"
            };
            for (int i = 0; i < cases.length; i += 3) {
                assertExplain("SELECT * FROM t WHERE " + cases[i], "-------------------------------------\n| Id | Operation  | Table | Workers |\n-------------------------------------\n|* 0 | Table Scan | t     |       1 |\n-------------------------------------\n\n  0 - filter: " + cases[i + 1] + "\n      read after filter: " + cases[i + 2] + "\n\nNote\n  - output ordered by ts\n");
            }
        });
    }

    @Test
    public void testExplainFormats() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, a + 1 AS b FROM t WHERE a > 0";
            assertExplain("(FORMAT BASIC) " + sql, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    """);
            assertExplain("(format Basic) " + sql, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    """);
            assertExplain("(FORMAT TYPICAL) " + sql, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [ts, a + 1 AS b]
                      1 - filter: a > 0
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT TEXT) " + sql, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [ts, a + 1 AS b]
                      1 - filter: a > 0
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT ALL) " + sql, """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [ts, a + 1 AS b]
                          output: [ts TIMESTAMP, b INT]
                      1 - filter: a > 0
                          read after filter: ts
                          output: [ts TIMESTAMP, a INT]
                    
                    Note
                      - output ordered by ts
                    """);
            // a scan that reads the column files explicitly records its read path and late columns under details
            final String readDetails = isExplicitRead()
                    ? ",\n      \"details\": {\n        \"read\": \"io\"\n      }"
                    : "";
            final String lateReadDetails = isExplicitRead()
                    ? ",\n      \"details\": {\n        \"read\": \"io\",\n        \"read after filter\": \"ts\"\n      }"
                    : "";
            final String nestedLateReadDetails = isExplicitRead()
                    ? ",\n          \"details\": {\n            \"read\": \"io\",\n            \"read after filter\": \"ts\"\n          }"
                    : "";
            assertExplain("(FORMAT JSON) SELECT * FROM t", """
                    [
                      {
                        "Plan": {
                          "id": 0,
                          "Node Type": "Table Scan",
                          "table": "t",
                          "workers": 1,
                          "output": "[ts TIMESTAMP, a INT]"%s
                        },
                        "notes": [
                          "output ordered by ts"
                        ]
                      }
                    ]
                    """.formatted(readDetails));
            assertExplain("(FORMAT JSON) SELECT * FROM t WHERE ts IN '2024-01' AND a > 0", """
                    [
                      {
                        "Plan": {
                          "id": 0,
                          "Node Type": "Interval Scan",
                          "table": "t",
                          "workers": 1,
                          "output": "[ts TIMESTAMP, a INT]"%s,
                          "predicates": {
                            "intervals": "ts in [2024-01-01, 2024-02-01)",
                            "filter": "a > 0"
                          }
                        },
                        "notes": [
                          "output ordered by ts"
                        ]
                      }
                    ]
                    """.formatted(lateReadDetails));
            assertExplain("(FORMAT JSON) " + sql, """
                    [
                      {
                        "Plan": {
                          "id": 0,
                          "Node Type": "Projection",
                          "workers": 1,
                          "output": "[ts TIMESTAMP, b INT]",
                          "details": {
                            "columns": "[ts, a + 1 AS b]"
                          },
                          "Plans": [
                            {
                              "id": 1,
                              "Node Type": "Table Scan",
                              "table": "t",
                              "workers": 1,
                              "output": "[ts TIMESTAMP, a INT]"%s,
                              "predicates": {
                                "filter": "a > 0"
                              }
                            }
                          ]
                        },
                        "notes": [
                          "output ordered by ts"
                        ]
                      }
                    ]
                    """.formatted(nestedLateReadDetails));
            withQueryEngine(QueryEngine.BATCH, () -> {
                assertException("EXPLAIN (FORMAT XML) " + sql, 16, "unexpected explain format found");
                assertException("EXPLAIN (FORMAT BASIC " + sql, 22, "unexpected explain option found");
            });
        });
    }

    @Test
    public void testExplainIntervals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a FROM t WHERE ts IN '2024-01-01;1d;2d;2'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [2024-01-01, 2024-01-02), [2024-01-03, 2024-01-04)
                    """);
            assertExplain("SELECT a FROM t WHERE ts > '2024-01-02T03'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [2024-01-02T03:00:00.000001Z, +inf)
                    """);
            assertExplain("SELECT a FROM t WHERE ts IN ('2024-01-01', '2024-01-03')", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in 2024-01-01T00:00:00Z, 2024-01-03T00:00:00Z
                    """);
            assertExplain("SELECT a FROM t WHERE ts < '2024-01-02'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [-inf, 2024-01-02)
                    """);
            execute("INSERT INTO t SELECT timestamp_sequence('2023-12-31T12', 3_600_000_000), x::int FROM long_sequence(48)");
            execute("CREATE TABLE d AS (SELECT x::int n FROM long_sequence(30))");
            // decorrelation copies the scan of t, intervals included, into the domain of t.a
            final long jan1 = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expected = new StringSink();
            expected.put("ts\tc\n");
            for (int a = 13; a <= 36; a++) {
                appendMicros(expected, jan1 + (a - 13) * 3_600_000_000L);
                expected.put('\t').put(Math.min(a - 1, 30)).put('\n');
            }
            assertBatch("SELECT t.ts, l.c FROM t LEFT JOIN LATERAL (SELECT count() c FROM d WHERE d.n < t.a) l ON true WHERE t.ts IN '2024-01-01'",
                    expected.toString(), "ts");
        });
    }

    @Test
    public void testExplainOfSeveralInputs() {
        final ExplainNode join = new ExplainNode("Hash Join").workers(5).detail("keys", "[sym]")
                .child(new ExplainNode("Filter").workers(5).predicate("filter", "price > 0")
                        .child(new ExplainNode("Interval Scan").workers(5).table("trades").predicate("intervals", "ts in [2024-01-01, 2024-02-01)")))
                .child(new ExplainNode("Hash Build").workers(5).startSegment()
                        .child(new ExplainNode("Table Scan").workers(5).table("instruments")));
        final ObjList<String> notes = new ObjList<>();
        notes.add("first note");
        notes.add("second note");
        final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
        explain.render(join, notes);
        final StringSink lines = new StringSink();
        for (int i = 1, n = explain.getLineCount(); i <= n; i++) {
            lines.put(explain.getLine(i)).put('\n');
        }
        TestUtils.assertEquals("""
                --------------------------------------------------------
                | Id | Seg | Operation         | Table       | Workers |
                --------------------------------------------------------
                |  0 | S0  | Hash Join         |             |       4 |
                |* 1 | S0  | ├─Filter          |             |       4 |
                |* 2 | S0  | │ └─Interval Scan | trades      |       4 |
                --------------------------------------------------------
                |  3 | S1  | └─Hash Build      |             |       4 |
                |  4 | S1  |   └─Table Scan    | instruments |       4 |
                --------------------------------------------------------
                
                  0 - keys: [sym]
                  1 - filter: price > 0
                  2 - intervals: ts in [2024-01-01, 2024-02-01)
                
                Note
                  - first note
                  - second note
                """, lines);

        final BatchExplain all = new BatchExplain(BatchExplain.LEVEL_ALL);
        all.render(new ExplainNode("Ordered Gather").child(new ExplainNode("Projection").workers(17).detail("columns", "[a]")), new ObjList<>());
        lines.clear();
        for (int i = 1, n = all.getLineCount(); i <= n; i++) {
            lines.put(all.getLine(i)).put('\n');
        }
        TestUtils.assertEquals("""
                ---------------------------------------
                | Id | Seg | Operation      | Workers |
                ---------------------------------------
                |  0 | S0  | Ordered Gather |       1 |
                ---------------------------------------
                |  1 | S1  | └─Projection   |      16 |
                ---------------------------------------
                
                  1 - columns: [a]
                """, lines);
    }

    @Test
    public void testExplainOverViewShowsBatchPlanAndChecksViews() throws Exception {
        // a query over a view shows the operations of its batch plan, with their details and notes, as the query over
        // the view's own SQL does, and a statement over a view shows itself over that plan; an EXPLAIN compiled before
        // its view changed fails with the out-of-date signal, so its caller compiles it again. The assertions keep the
        // view that the leak check of each assertion would clear
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tgt (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW v AS (SELECT id, ts FROM src WHERE id > 1)");
            drainWalAndViewQueues();
            final String scan = """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |* 0 | Table Scan | src   |       1 |
                    -------------------------------------
                    
                      0 - filter: id > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """;
            assertExplainNoLeakCheck("SELECT id, ts FROM src WHERE id > 1", scan);
            assertExplainNoLeakCheck("SELECT * FROM v", scan);
            assertExplainNoLeakCheck("INSERT INTO tgt SELECT * FROM v", """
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
            assertExplainNoLeakCheck("CREATE TABLE c AS (SELECT * FROM v)", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Create Table | c     |       1 |
                    |* 1 | └─Table Scan | src   |       1 |
                    ---------------------------------------
                    
                      1 - filter: id > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("EXPLAIN SELECT * FROM v")) {
                execute("CREATE OR REPLACE VIEW v AS (SELECT id, ts FROM src WHERE id > 2)");
                drainWalAndViewQueues();
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> factory.getCursor(sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertExplainNoLeakCheck("SELECT * FROM v", scan.replace("id > 1", "id > 2"));
        });
    }

    @Test
    public void testExplainPostJoinFilterOwnsItsSubquery() throws Exception {
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE t AS (SELECT x id FROM long_sequence(8))");
            execute("CREATE TABLE b AS (SELECT 3L v FROM long_sequence(1))");
            try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String join : new String[]{"LEFT JOIN t s ON t.id = s.id + 1", "CROSS JOIN t s"}) {
                    // two sub-queries: the query reads equal ones once, and shows them once
                    final String sql = "SELECT t.id > (SELECT v + 1 FROM b) flag, s.id FROM t " + join
                            + " WHERE t.id + coalesce(s.id, 0) > (SELECT v FROM b)";
                    try (RecordCursorFactory factory = select(sql, context)) {
                        final ExplainNode gather = ((BatchRecordCursorFactory) factory.getBaseFactory()).getExplainRoot();
                        Assert.assertEquals("Ordered Gather", gather.getOperation());
                        final ExplainNode project = gather.getChild(0);
                        final ExplainNode filter = project.getChild(0);
                        Assert.assertEquals("Projection", project.getOperation());
                        Assert.assertEquals("Filter", filter.getOperation());
                        Assert.assertEquals(sql, 2, filter.getChildCount());
                        Assert.assertEquals("Subquery #1", filter.getChild(1).getOperation());
                        Assert.assertEquals(sql, 2, project.getChildCount());
                        Assert.assertEquals("Subquery #2", project.getChild(1).getOperation());
                    }
                }
            }
        });
    }

    @Test
    public void testExplainSampleBySubqueryBoundsShareNumbers() throws Exception {
        // the range filter of the scan, the grid and the fill each bind the FROM and the TO of the SQL text, and the
        // execution reads each of the two once: the plan shows it once, under the first node that reads it, and each
        // detail that reads it cites its number. The generation runs bottom up and numbers the sub-queries as their text
        // first cites them, so the range filter numbers FROM before TO, and a sub-query nested in FROM, whose plan
        // generates first, numbers before FROM. An operation lists its sub-queries by number
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE b AS (SELECT '2024-01-01T01:00:00'::TIMESTAMP lo, '2024-01-01T02:00:00'::TIMESTAMP hi FROM long_sequence(1))");
            final String both = "SELECT ts, count() FROM t SAMPLE BY 1h FROM (SELECT min(ts) FROM t) TO (SELECT max(ts) FROM t)";
            final String filled = "SELECT ts, count() FROM t SAMPLE BY 1h FROM (SELECT lo FROM b) TO (SELECT hi FROM b) FILL(NULL)";
            final String from = "SELECT ts, count() FROM t SAMPLE BY 1h FROM (SELECT lo FROM b)";
            final String to = "SELECT ts, count() FROM t SAMPLE BY 1h TO (SELECT hi FROM b) FILL(NULL)";
            final String nested = "SELECT ts, count() FROM t SAMPLE BY 1h FROM (SELECT min(ts) FROM t WHERE ts > (SELECT lo FROM b)) TO (SELECT hi FROM b)";
            assertBatch(both, """
                    ts\tcount
                    2024-01-01T00:00:00.000000Z\t6
                    2024-01-01T01:00:00.000000Z\t6
                    2024-01-01T02:00:00.000000Z\t6
                    2024-01-01T03:00:00.000000Z\t1
                    """, "ts");
            assertBatch(filled, """
                    ts\tcount
                    2024-01-01T01:00:00.000000Z\t6
                    """, "ts");
            assertBatch(from, """
                    ts\tcount
                    2024-01-01T01:00:00.000000Z\t6
                    2024-01-01T02:00:00.000000Z\t6
                    2024-01-01T03:00:00.000000Z\t2
                    """, "ts");
            assertBatch(to, """
                    ts\tcount
                    2024-01-01T00:00:00.000000Z\t6
                    2024-01-01T01:00:00.000000Z\t6
                    """, "ts");
            assertBatch(nested, """
                    ts\tcount
                    2024-01-01T01:10:00.000000Z\t5
                    """, "ts");
            // the min(ts) plan reads the first row, the max(ts) plan the last one
            assertExplain(both, """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Sample By            |       |       1 |
                    |* 1 | └─Interval Scan      | t     |       1 |
                    |  2 |   ├─Subquery #1      |       |       1 |
                    |  3 |   │ └─Group By       |       |       1 |
                    |  4 |   │   └─Limit        |       |       1 |
                    |  5 |   │     └─Table Scan | t     |       1 |
                    |  6 |   └─Subquery #2      |       |       1 |
                    |  7 |     └─Group By       |       |       1 |
                    |  8 |       └─Limit        |       |       1 |
                    |  9 |         └─Table Scan | t     |       1 |
                    -----------------------------------------------
                    
                      0 - stride: 1h
                          keys: [ts]
                          values: [count()]
                          align: calendar
                          offset: '00:00'
                          range: [(subquery #1), (subquery #2))
                      1 - intervals: ts >= (subquery #1) AND ts < (subquery #2)
                      3 - values: [min(ts)]
                      4 - limit: 1
                      7 - values: [max(ts)]
                      8 - limit: 1
                      9 - order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(filled, """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Fill               |       |       1 |
                    |  1 | └─Sample By        |       |       1 |
                    |* 2 |   └─Interval Scan  | t     |       1 |
                    |  3 |     ├─Subquery #1  |       |       1 |
                    |  4 |     │ └─Table Scan | b     |       1 |
                    |  5 |     └─Subquery #2  |       |       1 |
                    |  6 |       └─Table Scan | b     |       1 |
                    ---------------------------------------------
                    
                      0 - stride: 1h
                          fill: [NULL]
                          range: [(subquery #1), (subquery #2))
                      1 - stride: 1h
                          keys: [ts]
                          values: [count()]
                          align: calendar
                          offset: '00:00'
                          range: [(subquery #1), (subquery #2))
                      2 - intervals: ts >= (subquery #1) AND ts < (subquery #2)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(from, """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Sample By        |       |       1 |
                    |* 1 | └─Interval Scan  | t     |       1 |
                    |  2 |   └─Subquery #1  |       |       1 |
                    |  3 |     └─Table Scan | b     |       1 |
                    -------------------------------------------
                    
                      0 - stride: 1h
                          keys: [ts]
                          values: [count()]
                          align: calendar
                          offset: '00:00'
                          range: [(subquery #1), +inf)
                      1 - intervals: ts >= (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
            // without FROM the grid needs no alignment and groups by the floor of ts
            assertExplain(to, """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Fill               |       |       1 |
                    |  1 | └─Stream Group By  |       |       1 |
                    |* 2 |   └─Interval Scan  | t     |       1 |
                    |  3 |     └─Subquery #1  |       |       1 |
                    |  4 |       └─Table Scan | b     |       1 |
                    ---------------------------------------------
                    
                      0 - stride: 1h
                          fill: [NULL]
                          range: [-inf, (subquery #1))
                      1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                          values: [count()]
                      2 - intervals: ts < (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
            // the two bindings of FROM are one also where each reads a sub-query of its own
            assertExplain(nested, """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Sample By                |       |       1 |
                    |* 1 | └─Interval Scan          | t     |       1 |
                    |  2 |   ├─Subquery #2          |       |       1 |
                    |  3 |   │ └─Group By           |       |       1 |
                    |  4 |   │   └─Limit            |       |       1 |
                    |* 5 |   │     └─Interval Scan  | t     |       1 |
                    |  6 |   │       └─Subquery #1  |       |       1 |
                    |  7 |   │         └─Table Scan | b     |       1 |
                    |  8 |   └─Subquery #3          |       |       1 |
                    |  9 |     └─Table Scan         | b     |       1 |
                    ---------------------------------------------------
                    
                      0 - stride: 1h
                          keys: [ts]
                          values: [count()]
                          align: calendar
                          offset: '00:00'
                          range: [(subquery #2), (subquery #3))
                      1 - intervals: ts >= (subquery #2) AND ts < (subquery #3)
                      3 - values: [min(ts)]
                      4 - limit: 1
                      5 - intervals: ts > (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testExplainTimestampFunctionBoundBySubquery() throws Exception {
        // a monotonic function of the timestamp that a runtime value bounds bounds the intervals of the scan, which invert
        // it as the frames open, and stays in the filter, since a runtime value can make the inversion decline. The
        // intervals line prints it as it prints the other conjuncts that bound runtime intervals, in SQL order, and the
        // filter repeats it. The drivers of the scan run the filter, over the value that the intervals of the scan read of
        // the sub-query, so the sub-query shows once. A timestamp conjunct the intervals do not read, such as != or an OR that cannot widen an
        // interval extracted before it, prints in the filter alone
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE b AS (SELECT '2024-01-01T01:00:00'::TIMESTAMP lo, '2024-01-01T02:00:00'::TIMESTAMP hi FROM long_sequence(1))");
            final String less = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) < (SELECT lo FROM b)";
            final String greater = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) > (SELECT lo FROM b)";
            final String between = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) BETWEEN (SELECT lo FROM b) AND (SELECT hi FROM b)";
            final String fixed = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) < (SELECT lo FROM b) AND ts IN '2024-01-01'";
            final String direct = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) < (SELECT lo FROM b) AND ts > (SELECT hi FROM b)";
            final String clock = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) < now()";
            final String unread = "SELECT id, ts FROM t WHERE dateadd('s', 3, ts) != (SELECT lo FROM b) AND ts > (SELECT hi FROM b)";
            final String union = "SELECT id, ts FROM t WHERE ts > (SELECT lo FROM b) AND (ts IN '2024-01-01T00' OR ts IN '2024-01-01T02')";
            final String disjoint = "SELECT id, ts FROM t WHERE (ts IN '2024-01-01T00' OR ts IN '2024-01-01T02') AND ts > (SELECT lo FROM b)";
            final String secondUnion = "SELECT id, ts FROM t WHERE (ts IN '2024-01-01T00' OR ts IN '2024-01-01T02') AND (ts IN '2024-01-01T01' OR ts IN '2024-01-01T02') AND ts > (SELECT lo FROM b)";
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final String[][] dataCases = {
                    {less, "1", "6"},
                    {greater, "7", "20"},
                    {between, "7", "12"},
                    {fixed, "1", "6"},
                    {direct, "1", "0"},
                    {unread, "14", "20"},
                    {union, "13", "18"},
                    {disjoint, "13", "18"},
                    {secondUnion, "13", "18"}
            };
            for (String[] dataCase : dataCases) {
                final int lo = Integer.parseInt(dataCase[1]);
                final int hi = Integer.parseInt(dataCase[2]);
                final StringSink expected = new StringSink();
                expected.put("id\tts\n");
                for (int x = lo; x <= hi; x++) {
                    expected.put(x).put('\t');
                    appendMicros(expected, baseTs + (x - 1L) * 600_000_000L);
                    expected.put('\n');
                }
                assertBatch(dataCase[0], expected.toString(), "ts");
            }
            assertExplain(less, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) < (subquery #1)
                          filter: dateadd('s', 3, ts) < (subquery #1)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(greater, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) > (subquery #1)
                          filter: dateadd('s', 3, ts) > (subquery #1)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(between, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | ├─Subquery #1  |       |       1 |
                    |  2 | │ └─Table Scan | b     |       1 |
                    |  3 | └─Subquery #2  |       |       1 |
                    |  4 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) BETWEEN (subquery #1) AND (subquery #2)
                          filter: dateadd('s', 3, ts) BETWEEN (subquery #1) AND (subquery #2)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            // a static interval joins the conjuncts the intervals read
            assertExplain(fixed, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) < (subquery #1) AND ts IN ('2024-01-01')
                          filter: dateadd('s', 3, ts) < (subquery #1)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain(direct, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | ├─Subquery #1  |       |       1 |
                    |  2 | │ └─Table Scan | b     |       1 |
                    |  3 | └─Subquery #2  |       |       1 |
                    |  4 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) < (subquery #1) AND ts > (subquery #2)
                          filter: dateadd('s', 3, ts) < (subquery #1)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            // a runtime function bounds the intervals as a sub-query does
            assertExplain(clock, """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: dateadd('s', 3, ts) < now()
                          filter: dateadd('s', 3, ts) < now()
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            // != declines before it evaluates its bound, so the filter, which the scan runs, evaluates its own copy
            assertExplain(unread, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | ├─Subquery #1  |       |       1 |
                    |  2 | │ └─Table Scan | b     |       1 |
                    |  3 | └─Subquery #2  |       |       1 |
                    |  4 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: ts > (subquery #1)
                          filter: dateadd('s', 3, ts) != (subquery #2)
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
            // the extraction reads the right conjunct first: here the OR, which no interval precedes, is a union
            assertExplain(union, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: ts > (subquery #1) AND (ts IN ('2024-01-01T00') OR ts IN ('2024-01-01T02'))
                    
                    Note
                      - output ordered by ts
                    """);
            // IntervalExtractor extracts a timestamp union conjunct first regardless of AND order
            assertExplain(disjoint, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: (ts IN ('2024-01-01T00') OR ts IN ('2024-01-01T02')) AND ts > (subquery #1)
                    
                    Note
                      - output ordered by ts
                    """);
            // a second timestamp OR union cannot widen the extracted union and stays in the filter
            assertExplain(secondUnion, """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Interval Scan  | t     |       1 |
                    |  1 | └─Subquery #1  |       |       1 |
                    |  2 |   └─Table Scan | b     |       1 |
                    -----------------------------------------
                    
                      0 - intervals: (ts IN ('2024-01-01T01') OR ts IN ('2024-01-01T02')) AND ts > (subquery #1)
                          filter: ts IN ('2024-01-01T00') OR ts IN ('2024-01-01T02')
                          read after filter: id
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testMorselSplitIndexSelectionsReadInTheDirectionOfTheIndex() throws Exception {
        // the selections of an index read deliver the rows of a morsel in the direction of the index, the last first for
        // a backward read: a key filter over the windows of a Parquet day, which selects the rows of each window, and the
        // rows of a key of the bitmap index over the packed windows of the day
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, rpad(x::VARCHAR, 64, 'p')::VARCHAR v, CASE WHEN x % 8 = 0 THEN 'b' ELSE 'a' END::SYMBOL g,
                            timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(40_000)
                    ), INDEX(g) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (id, g, ts) VALUES (0, 'c', '2024-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String sql : new String[]{"SELECT id, v FROM t WHERE g = 'a'", "SELECT id, v FROM t WHERE g = 'b'"}) {
                    final boolean isA = sql.contains("'a'");
                    final String plan = isA ? "Frame Scan" : "Index Scan";
                    for (String order : new String[]{"", " ORDER BY ts DESC"}) {
                        final String query = sql + order;
                        TestUtils.assertContains(query, explainBatch(compiler, context, query), plan);
                        final StringSink expected = new StringSink();
                        expected.put("id\tv\n");
                        final boolean isDesc = !order.isEmpty();
                        for (int i = 0; i < 40_000; i++) {
                            final int x = isDesc ? 40_000 - i : i + 1;
                            if (isA ? x % 8 != 0 : x % 8 == 0) {
                                final String digits = Integer.toString(x);
                                expected.put(x).put('\t').put(digits);
                                for (int p = digits.length(); p < 64; p++) {
                                    expected.put('p');
                                }
                                expected.put('\n');
                            }
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, query, expected.toString());
                        Assert.assertTrue(query + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testMorselSplitWarmExecutionsReuseTheirFrameStorages() throws Exception {
        // the drivers of a reused plan keep their frame storages between executions: a warm parallel scan and a hash join
        // over native days take one storage for each driver and build none after the first execution, and the end of each
        // execution frees what the storages of a scan of Parquet days decoded, also of one the consumer ends early, so the
        // storages they keep hold no memory
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE morsel_storages AS (
                        SELECT x id, rpad(x::VARCHAR, 16, '.')::VARCHAR v, timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE morsel_storages_parquet AS (SELECT * FROM morsel_storages) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE morsel_storages_parquet CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);
            final String[] shapes = {
                    "SELECT id, v FROM morsel_storages",
                    "SELECT a.id, b.v FROM morsel_storages a JOIN morsel_storages b ON (id)",
                    "SELECT id, v FROM morsel_storages_parquet",
                    // the drivers of a read the consumer ends early keep the windows they decoded until the execution ends
                    "SELECT id, v FROM morsel_storages_parquet LIMIT 30_000"
            };
            final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : shapes) {
                    final boolean isParquet = sql.contains("parquet");
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int execution = 0; execution < 4; execution++) {
                            // the first execution opens the partitions, whose decoders the table reader keeps
                            final long decoded = Unsafe.getMemUsedByTag(tag);
                            long rows = 0;
                            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertTrue(sql, metrics.get(PlanAnalysis.Metric.DRIVERS) > 1);
                                if (!isParquet && !isExplicitRead()) {
                                    // Mapped native scans bind frame slices lazily without building FrameStorages.
                                    Assert.assertEquals(sql, 0, metrics.get(PlanAnalysis.Metric.BUILT_STORAGES));
                                } else if (execution == 0) {
                                    Assert.assertTrue(sql, metrics.get(PlanAnalysis.Metric.BUILT_STORAGES) > 0);
                                }
                            }
                            Assert.assertEquals(sql, sql.contains("LIMIT") ? 30_000 : 200_000, rows);
                            if (execution > 0) {
                                Assert.assertEquals(sql, decoded, Unsafe.getMemUsedByTag(tag));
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
    public void testOpenWaitBoundAndKeysFailAfterTheWait() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // the sub-query that a scan's bound or its keys read fails once its open resumes after the wait: the scan's
            // open fails with the expected error, and the cursor reports it again
            final String[][] queries = {
                    {"SELECT v FROM w WHERE ts > (SELECT ts FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3))",
                            "scalar sub-query returned more than one row"},
                    {"SELECT v FROM sx WHERE k IN (SELECT k FROM sx LIMIT " + waits + "-3 END, 5)",
                            "LIMIT <negative>, <positive> is not allowed"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expectedMessage = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final int expectedPosition = batchOpenFailurePosition(sql, expectedMessage);
                execute("INSERT INTO waiting VALUES (1)");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final AtomicReference<TaskWait> registered = new AtomicReference<>();
                    guardOpenWait(sql, () -> {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                            Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                            Assert.assertNotNull(sql, registered.getAndSet(null));
                            drainWalQueue();
                            ResultBatch.Status status = result.poll();
                            while (status == ResultBatch.Status.PENDING && isExplicitRead()) {
                                // the sub-query reads on the pool once the open resumed, which does not wait for the WAL again
                                Assert.assertFalse(sql, registered.getAndSet(null) instanceof TaskWalWait);
                                status = result.poll();
                            }
                            Assert.assertEquals(sql, ResultBatch.Status.FAILED, status);
                            assertBatchCairoFailure(expectedMessage, expectedPosition, result.getFailure());
                            Assert.assertEquals(sql, ResultBatch.Status.FAILED, result.poll());
                        }
                    });
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testOpenWaitBoundAndKeysReadSubqueryOnce() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // the sub-query of a scan's bound or keys reads a sub-query of its own and then waits as it opens: the step
            // that runs again after the wait continues that open, rather than opening the sub-query again, so the inner
            // sub-query reads its rows once, and a commit while the open waits adds no second wait, as the sub-query
            // keeps the WAL target its open bound
            final String[][] queries = {
                    {"SELECT v FROM w WHERE ts <= (SELECT max(ts) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN ("
                            + waits + "10 ELSE 2 END, 3))",
                            "v\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n", "50"},
                    {"SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v <= (SELECT max(v) FROM sx WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3))",
                            "v\n1\n3\n5\n7\n9\n11\n13\n15\n17\n19\n", "20"},
                    {"SELECT * FROM sy WHERE k IN (SELECT k FROM sy WHERE v <= (SELECT max(v) FROM sy WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)) LATEST ON ts PARTITION BY k",
                            "ts\tk\tv\n1970-01-01T00:00:00.000017Z\tk1\t17\n1970-01-01T00:00:00.000019Z\tk3\t19\n", "20"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                final int expectedCount = Integer.parseInt(query[2]);
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                Assert.assertEquals(sql, expectedCount, TestLatchedCounterFunctionFactory.getCount());
                execute("INSERT INTO waiting VALUES (1)");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                final AtomicBoolean isCommitted = new AtomicBoolean();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual, () -> {
                    drainWalQueue();
                    if (isCommitted.compareAndSet(false, true)) {
                        execute("INSERT INTO waiting VALUES (1)");
                    }
                }));
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertEquals(sql, expectedCount, TestLatchedCounterFunctionFactory.getCount());
                drainWalQueue();
            }
            TestLatchedCounterFunctionFactory.reset(null);
        });
    }

    @Test
    public void testOpenWaitBoundAndKeysWaitInPlaceWithoutSink() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("waiting"));
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink v2To50 = new StringSink();
            v2To50.put("v\n");
            for (int v = 2; v <= 50; v++) {
                v2To50.put(v).put('\n');
            }
            final String[][] queries = {
                    {"SELECT v FROM w WHERE ts > (SELECT min(ts) FROM (SELECT ts FROM w LIMIT " + waits + "4 END))", v2To50.toString()},
                    {"SELECT v FROM sx WHERE k IN (SELECT k FROM sx LIMIT " + waits + "2 END)",
                            "v\n1\n2\n5\n6\n9\n10\n13\n14\n17\n18\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final long registered = tracker.getWaiterRegistrationCount();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    // the cursor opens without waiting: its open is pending at the sub-query's wait
                    final AtomicReference<RecordCursor> opened = new AtomicReference<>();
                    guardOpenWait(sql, () -> opened.set(factory.getCursor(sqlExecutionContext)));
                    try (RecordCursor cursor = opened.get()) {
                        // a consumer without a task-wait sink reads the cursor row by row: the scan's open waits in place for
                        // the sub-query's open, which the step that runs again after the wait continues
                        final StringSink actual = new StringSink();
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final Thread consumer = new Thread(() -> {
                            try {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                            } catch (Throwable th) {
                                failure.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        consumer.start();
                        TestUtils.assertEventually(() -> Assert.assertTrue(tracker.getWaiterRegistrationCount() > registered), 10);
                        Assert.assertTrue(consumer.isAlive());
                        drainWalQueue();
                        consumer.join();
                        Assert.assertNull(failure.get());
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testOpenWaitFailureAfterTheWait() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // the bounds that the wait yields are invalid: the open fails where it resumes
            final String sql = "SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN -3 END, 5";
            final String expectedMessage = "LIMIT <negative>, <positive> is not allowed";
            execute("INSERT INTO waiting VALUES (1)");
            drainWalQueue();
            final int expectedPosition = batchOpenFailurePosition(sql, expectedMessage);
            execute("INSERT INTO waiting VALUES (1)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertNotNull(registered.getAndSet(null));
                    drainWalQueue();
                    Assert.assertEquals(ResultBatch.Status.FAILED, result.poll());
                    assertBatchCairoFailure(expectedMessage, expectedPosition, result.getFailure());
                    // the failure is the cursor's: a later poll reports it again
                    Assert.assertEquals(ResultBatch.Status.FAILED, result.poll());
                }
                // a consumer that reads row by row completes the open in place, and fails the same way
                execute("INSERT INTO waiting VALUES (1)");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    drainWalQueue();
                    assertBatchCairoFailure(expectedMessage, expectedPosition, Assert.assertThrows(CairoException.class, cursor::hasNext));
                    assertBatchCairoFailure(expectedMessage, expectedPosition, Assert.assertThrows(CairoException.class, cursor::hasNext));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitInjectionPausesEveryOpenStep() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final StringSink winExp = new StringSink();
            winExp.put("v\tsum\n");
            final long[] runningSum = new long[3];
            for (int v = 1; v <= 50; v++) {
                final int k = v % 3;
                runningSum[k] += v;
                winExp.put(v).put('\t').put((double) runningSum[k]).put('\n');
            }
            final String[][] queries = {
                    {"SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN 3 ELSE 4 END", "v\n1\n2\n3\n"},
                    {"SELECT v FROM w ORDER BY v DESC LIMIT 5", "v\n50\n49\n48\n47\n46\n"},
                    {"SELECT k, count() FROM w WHERE v IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3, 7) GROUP BY k ORDER BY k",
                            "k\tcount\n0\t1\n1\t2\n"},
                    {"SELECT a.v, b.k FROM (SELECT v FROM w LIMIT 4) a JOIN w b ON a.v = b.v ORDER BY a.v",
                            "v\tk\n1\t1\n2\t2\n3\t0\n4\t1\n"},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FILL(NULL)", """
                            ts\tcount
                            1970-01-01T00:00:00.000000Z\t9
                            1970-01-01T00:00:00.000010Z\t10
                            1970-01-01T00:00:00.000020Z\t10
                            1970-01-01T00:00:00.000030Z\t10
                            1970-01-01T00:00:00.000040Z\t10
                            1970-01-01T00:00:00.000050Z\t1
                            """},
                    {"SELECT v, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM w", winExp.toString()},
                    {"SELECT count() FROM sleep(0.001) a CROSS JOIN w b", "count\n50\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                final StringSink nonInjected = new StringSink();
                printBatchSql(sql, nonInjected);
                TestUtils.assertEquals(sql, expected, nonInjected);
                final AtomicLong injected = new AtomicLong();
                final StringSink actual = new StringSink();
                openInjectedRows(sql, injected, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected.get() > 1);
            }
        });
    }

    @Test
    public void testOpenWaitInjectionPausesNewOpenSteps() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink leftNullExp = new StringSink();
            leftNullExp.put("v\tv1\n");
            for (int v = 1; v <= 50; v++) {
                leftNullExp.put(v).put("\tnull\n");
            }
            // the steps that evaluate table-function arguments, a join's ON residual, a fused aggregate's chain, a SAMPLE BY
            // bucket's FROM and a sub-query a waiting step reads
            final String[][] queries = {
                    {"SELECT x FROM long_sequence(" + waits + "3 END)", "x\n1\n2\n3\n"},
                    {"SELECT count() FROM sleep(" + waits + "0.001 END)", "count\n1\n"},
                    {"SELECT * FROM generate_series(1, " + waits + "4 END)", "generate_series\n1\n2\n3\n4\n"},
                    {"SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3) ORDER BY a.v, b.v",
                            leftNullExp.toString()},
                    {"SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)", "sum\n2\n"},
                    {"SELECT ts, count() FROM (w WHERE v > 2) SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)", """
                            ts\tcount
                            1970-01-01T00:00:00.000005Z\t10
                            1970-01-01T00:00:00.000015Z\t10
                            1970-01-01T00:00:00.000025Z\t10
                            1970-01-01T00:00:00.000035Z\t5
                            """},
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)", "v\n1\n3\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                final StringSink nonInjected = new StringSink();
                printBatchSql(sql, nonInjected);
                TestUtils.assertEquals(sql, expected, nonInjected);
                final AtomicLong injected = new AtomicLong();
                final StringSink actual = new StringSink();
                openInjectedNestedRows(sql, injected, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected.get() > 1);
            }
        });
    }

    @Test
    public void testOpenWaitInjectionReadsSubqueryOnce() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("CREATE TABLE sx AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink v11To49 = new StringSink();
            v11To49.put("v\n");
            for (int v = 11; v <= 49; v++) {
                v11To49.put(v).put('\n');
            }
            // waits injected into the steps of every open and the pipelines that run under a task-wait sink: a sub-query
            // that a waiting step reads stops at them and continues where it stopped, or reads in place, so it reads its
            // rows once
            final String[][] queries = {
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                            "v\n1\n3\n"},
                    {"SELECT v FROM w WHERE v::STRING::SYMBOL IN (SELECT v::STRING::SYMBOL FROM w WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)",
                            "v\n1\n3\n"},
                    {"SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w WHERE test_latched_counter())",
                            v11To49.toString()},
                    {"SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v < 3 AND test_latched_counter()) AND ts > " + waits + "4::TIMESTAMP END",
                            "v\n5\n6\n9\n10\n13\n14\n17\n18\n"},
                    // the sub-query that the sub-query a waiting step reads opens with reads its rows once too
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter())) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)",
                            "v\n1\n3\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink nonInjected = new StringSink();
                printBatchSql(sql, nonInjected);
                TestUtils.assertEquals(sql, expected, nonInjected);
                final int nonInjectedCount = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(sql, nonInjectedCount > 0);
                TestLatchedCounterFunctionFactory.reset(null);
                final AtomicLong injected = new AtomicLong();
                final StringSink actual = new StringSink();
                openInjectedNestedRows(sql, injected, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected.get() > 1);
                Assert.assertEquals(sql, nonInjectedCount, TestLatchedCounterFunctionFactory.getCount());
            }
            TestLatchedCounterFunctionFactory.reset(null);
        });
    }

    @Test
    public void testOpenWaitInjectionSuspendsBoundAndKeyOpens() throws Exception {
        // the test counts the waits that reach the consumer, to which asynchronous reads would add their own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            // waits injected before every step of every open, the sub-query's that a scan's bound or keys read included:
            // each one suspends the open of the query at its consumer, none waits in place, and the sub-query reads its
            // rows once
            final ObjList<String> queries = new ObjList<>(openWaitBoundQueries(waits));
            queries.addAll(new ObjList<>(openWaitKeyQueries(waits)));
            queries.add("SELECT v FROM w WHERE ts <= (SELECT max(ts) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN ("
                    + waits + "10 ELSE 2 END, 3))");
            queries.add("SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v <= (SELECT max(v) FROM sx WHERE test_latched_counter()) AND v IN ("
                    + waits + "1 ELSE 2 END, 3))");
            final ObjList<String> expectedRows = new ObjList<>(expectedOpenWaitBoundQueries());
            expectedRows.addAll(new ObjList<>(expectedOpenWaitKeyQueries()));
            expectedRows.add("v\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n");
            expectedRows.add("v\n1\n3\n5\n7\n9\n11\n13\n15\n17\n19\n");
            bindVariableService.setLong(0, 4);
            for (int i = 0, n = queries.size(); i < n; i++) {
                final String sql = queries.getQuick(i);
                final String expected = expectedRows.getQuick(i);
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink nonInjected = new StringSink();
                printBatchSql(sql, nonInjected);
                TestUtils.assertEquals(sql, expected, nonInjected);
                final int nonInjectedCount = TestLatchedCounterFunctionFactory.getCount();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                final long injected = openInjectedSuspendedRows(sql, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected > 2);
                Assert.assertEquals(sql, nonInjectedCount, TestLatchedCounterFunctionFactory.getCount());
            }
            TestLatchedCounterFunctionFactory.reset(null);
        });
    }

    @Test
    public void testOpenWaitKeepsTheStatementTime() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // the scan of b opens after the wait, so its interval and the projection read the time when the open resumes:
            // now() is the statement's, fixed when it starts, and systimestamp() the clock's when it reads it, after the
            // wait
            final String sql = "SELECT now() n, systimestamp() s, b.v FROM (SELECT x FROM long_sequence(1) LIMIT "
                    + "CASE WHEN wait_wal_table('waiting') THEN 1 END) a CROSS JOIN (w WHERE ts > dateadd('h', -1, now())) b";
            final long start = 3_600_000_000L + 45;
            final long resumed = start + 7_200_000_000L;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                setCurrentMicros(start);
                execute("INSERT INTO waiting VALUES (1)");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final AtomicReference<TaskWait> registered = new AtomicReference<>();
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertNotNull(registered.getAndSet(null));
                    // the clock moves on while the open waits; no other statement starts
                    currentMicros = resumed;
                    drainWalQueue();
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), actual);
                    for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                        if (status == ResultBatch.Status.PENDING && isExplicitRead()) {
                            // the scan of b reads on the pool once the open resumed, which the poll may wait for; the
                            // open does not wait for the WAL again
                            final TaskWait wait = registered.getAndSet(null);
                            Assert.assertNotNull(wait);
                            Assert.assertFalse(wait instanceof TaskWalWait);
                            continue;
                        }
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        while (result.remaining() > 0) {
                            CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                        }
                    }
                    final StringSink expected = new StringSink();
                    expected.put("n\ts\tv\n");
                    for (int v = 46; v <= 50; v++) {
                        expected.put("1970-01-01T01:00:00.000045Z\t1970-01-01T03:00:00.000045Z\t").put(v).put('\n');
                    }
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                setCurrentMicros(-1);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitReadsSubqueryOnce() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink projExp = new StringSink();
            projExp.put("v\tl\tm\n");
            for (int v = 1; v <= 50; v++) {
                projExp.put(v).put('\t').put(v < 50).put('\t').put(v == 1).put('\n');
            }
            final StringSink v11To49 = new StringSink();
            v11To49.put("v\n");
            for (int v = 11; v <= 49; v++) {
                v11To49.put(v).put('\n');
            }
            // the sub-query, read before the wait, counts its rows: the step that runs again after the wait keeps the
            // value it read, so the sub-query reads its 50 rows once
            final String[][] queries = {
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                            "v\n1\n3\n"},
                    {"SELECT v, v < (SELECT max(v) FROM w WHERE test_latched_counter()) l, v IN (" + waits + "1 ELSE 2 END) m FROM w",
                            projExp.toString()},
                    {"SELECT v FROM w WHERE v::STRING::SYMBOL IN (SELECT v::STRING::SYMBOL FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                            "v\n1\n3\n"},
                    // the scan's intervals read the sub-query bound before the bound that waits
                    {"SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w WHERE test_latched_counter())",
                            v11To49.toString()}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                Assert.assertEquals(sql, 50, TestLatchedCounterFunctionFactory.getCount());
                execute("INSERT INTO waiting VALUES (1)");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertEquals(sql, 50, TestLatchedCounterFunctionFactory.getCount());
            }
            TestLatchedCounterFunctionFactory.reset(null);
        });
    }

    @Test
    public void testOpenWaitReleasesAbandonedBoundAndKeyOpens() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final ObjList<String> queries = new ObjList<>(openWaitBoundQueries(waits));
            queries.addAll(new ObjList<>(openWaitKeyQueries(waits)));
            final ObjList<String> expectedRows = new ObjList<>(expectedOpenWaitBoundQueries());
            expectedRows.addAll(new ObjList<>(expectedOpenWaitKeyQueries()));
            bindVariableService.setLong(0, 4);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    execute("INSERT INTO waiting VALUES (1)");
                    try (RecordCursorFactory factory = select(sql)) {
                        final AtomicReference<TaskWait> registered = new AtomicReference<>();
                        // the consumer abandons the open pending at the sub-query's wait: closing the cursor releases the
                        // sub-query's cursor, which the open holds, with the tables it reads
                        guardOpenWait(sql, () -> {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                                Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                                Assert.assertNotNull(sql, registered.getAndSet(null));
                                Assert.assertTrue(sql, engine.getBusyReaderCount() > 0);
                            }
                        });
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        // the factory still serves an execution, which reads the applied WAL
                        drainWalQueue();
                        assertFactory(expectedRows.getQuick(i), factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitReleasesAbandonedNewOpens() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink leftNullExp = new StringSink();
            leftNullExp.put("v\tv1\n");
            for (int v = 1; v <= 50; v++) {
                leftNullExp.put(v).put("\tnull\n");
            }
            final String[][] queries = {
                    {"SELECT x FROM long_sequence(" + waits + "3 END)", "x\n1\n2\n3\n"},
                    {"SELECT count() FROM sleep(" + waits + "0.001 END)", "count\n1\n"},
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)", "v\n1\n3\n"},
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))",
                            "v\n1\n3\n"},
                    {"SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3)", leftNullExp.toString()},
                    {"SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)", "sum\n2\n"}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String[] query : queries) {
                    final String sql = query[0];
                    execute("INSERT INTO waiting VALUES (1)");
                    try (RecordCursorFactory factory = select(sql)) {
                        final AtomicReference<TaskWait> registered = new AtomicReference<>();
                        // the consumer abandons the pending open: closing the cursor releases what the open opened
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                            Assert.assertEquals(sql, ResultBatch.Status.PENDING, result.poll());
                            Assert.assertNotNull(sql, registered.getAndSet(null));
                        }
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        Assert.assertEquals(sql, 0, engine.getTimerShards().size());
                        // the factory still serves an execution, which reads the applied WAL
                        drainWalQueue();
                        assertFactory(query[1], factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitReleasesAbandonedOpen() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String sql = "SELECT v FROM w WHERE v IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3) "
                    + "LIMIT CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 4 END";
            execute("INSERT INTO waiting VALUES (1)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                for (int i = 0; i < 2; i++) {
                    // the consumer abandons the pending open: closing the cursor releases what the open opened
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertNotNull(registered.getAndSet(null));
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertNotNull(registered.getAndSet(null));
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                // the factory still serves an execution, which reads the applied WAL
                drainWalQueue();
                assertFactory("v\n1\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitSampleByBucketBindsScanTargets() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // the scan's intervals, the bucket and the fill read FROM or TO, which waits: a commit after the scan's wait
            // was registered does not make the bucket or the fill, which open after the wait, wait for it
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final String from5To40 = """
                    ts\tcount
                    1970-01-01T00:00:00.000005Z\t10
                    1970-01-01T00:00:00.000015Z\t10
                    1970-01-01T00:00:00.000025Z\t10
                    1970-01-01T00:00:00.000035Z\t5
                    """;
            final String from5 = """
                    ts\tcount
                    1970-01-01T00:00:00.000005Z\t10
                    1970-01-01T00:00:00.000015Z\t10
                    1970-01-01T00:00:00.000025Z\t10
                    1970-01-01T00:00:00.000035Z\t10
                    1970-01-01T00:00:00.000045Z\t6
                    """;
            final String[][] queries = {
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)", from5To40},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END", from5},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO " + waits + "40::TIMESTAMP END FILL(NULL)", from5To40},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(LINEAR)", from5To40},
                    // the bucket and the fill alone read the OFFSET, which waits as they open
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:00' END", from5},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO 40::TIMESTAMP FILL(NULL) ALIGN TO CALENDAR WITH OFFSET "
                            + waits + "'00:00' END", from5To40}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                final AtomicBoolean isCommitted = new AtomicBoolean();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual, () -> {
                    drainWalQueue();
                    if (isCommitted.compareAndSet(false, true)) {
                        execute("INSERT INTO waiting VALUES (1)");
                    }
                }));
                TestUtils.assertEquals(sql, expected, actual);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testOpenWaitSettlesBeforeCursorAccessors() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("CREATE TABLE s AS (SELECT x::TIMESTAMP ts, ('k' || (x % 3))::SYMBOL k FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT k FROM s LIMIT CASE WHEN wait_wal_table('waiting') THEN 4 END";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 0; i < 3; i++) {
                    execute("INSERT INTO waiting VALUES (1)");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // the open is pending at the wait; once the WAL is applied, an accessor completes it in place
                        drainWalQueue();
                        switch (i) {
                            case 0 -> Assert.assertEquals(4, cursor.size());
                            case 1 -> Assert.assertFalse(cursor.isUsingIndex());
                            default ->
                                    Assert.assertNull(Objects.requireNonNull(ResultBatch.of(cursor)).getProjectionScan());
                        }
                        // the symbol table the first execution's consumer took reads the dictionary of this execution
                        final SymbolTable symbols = cursor.getSymbolTable(0);
                        final StringSink actual = new StringSink();
                        while (cursor.hasNext()) {
                            actual.put(symbols.valueOf(cursor.getRecord().getInt(0))).put(',');
                        }
                        TestUtils.assertEquals("k1,k2,k0,k1,", actual);
                        final SymbolTable table = cursor.newSymbolTable(0);
                        try {
                            TestUtils.assertEquals("k2", table.valueOf(1));
                        } finally {
                            Misc.freeIfCloseable(table);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // an UPDATE, which cannot wait, assigns its values in the last step of its open
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("UPDATE w SET k = k + 10 WHERE v IN (1, 3)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            final StringSink updated = new StringSink();
            printBatchSql("SELECT v, k FROM w WHERE k >= 10", updated);
            TestUtils.assertEquals("v\tk\n1\t11\n3\t10\n", updated);
        });
    }

    @Test
    public void testOpenWaitSleepSuspendsUntilItsDeadline() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT sleep FROM sleep(0.05) UNION ALL SELECT sleep FROM sleep(0.05)")) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ConcurrentLinkedQueue<TaskWait> waits = new ConcurrentLinkedQueue<>();
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, waits::add));
                        int pending = 0;
                        ResultBatch.Status status;
                        while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                            pending++;
                            final CountDownLatch fired = new CountDownLatch(1);
                            Objects.requireNonNull(waits.poll()).arm(fired::countDown);
                            Assert.assertTrue(fired.await(10, TimeUnit.SECONDS));
                        }
                        // the second branch opens once the first one's wait ends, and waits for a deadline of its own
                        Assert.assertTrue(pending >= 2);
                        final long first = readSleepTimestamp(result, status);
                        final long second = readSleepTimestamp(result, result.poll());
                        // sleep() sets its deadline on the millisecond clock, from the tick its open starts in, while
                        // it stamps its wake in microseconds, so its wait can be up to a millisecond short of 50 ms;
                        // a second branch that started its wait with the first one's would wake within a few ms of it
                        final long gap = second - first;
                        Assert.assertTrue("the second sleep woke " + gap + "us after the first", gap > 49_000);
                        Assert.assertEquals(ResultBatch.Status.END, result.poll());
                    }
                    Assert.assertEquals(0, engine.getTimerShards().size());
                }
                // a consumer that abandons the pending open retires the timer it armed
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ConcurrentLinkedQueue<TaskWait> waits = new ConcurrentLinkedQueue<>();
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, waits::add));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Objects.requireNonNull(waits.poll()).arm(() -> {
                    });
                    Assert.assertTrue(engine.getTimerShards().size() > 0);
                }
                Assert.assertEquals(0, engine.getTimerShards().size());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsAtConsumer() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink v1To50 = new StringSink();
            v1To50.put("v\n");
            final StringSink vAndM = new StringSink();
            vAndM.put("v\tm\n");
            for (int v = 1; v <= 50; v++) {
                v1To50.put(v).put('\n');
                vAndM.put(v).put('\t').put(v == 1).put('\n');
            }
            final StringSink v11To50 = new StringSink();
            v11To50.put("v\n");
            final StringSink asof11To50 = new StringSink();
            asof11To50.put("v\tv1\n");
            for (int v = 11; v <= 50; v++) {
                v11To50.put(v).put('\n');
                asof11To50.put(v).put('\t').put(v).put('\n');
            }
            final String from5To40 = """
                    ts\tcount
                    1970-01-01T00:00:00.000005Z\t10
                    1970-01-01T00:00:00.000015Z\t10
                    1970-01-01T00:00:00.000025Z\t10
                    1970-01-01T00:00:00.000035Z\t5
                    """;
            final String[][] queries = {
                    // LIMIT bounds: the first rows, a range and the last rows, over a scan, under a sort and in a join input
                    {"SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END", "v\n1\n2\n3\n"},
                    {"SELECT v FROM w LIMIT 2, " + waits + "5 END", "v\n3\n4\n5\n"},
                    {"SELECT v FROM w LIMIT " + waits + "-3 END", "v\n48\n49\n50\n"},
                    {"SELECT v FROM w ORDER BY v DESC LIMIT " + waits + "3 ELSE 4 END", "v\n50\n49\n48\n"},
                    {"SELECT a.v, b.k FROM (SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END) a JOIN w b ON a.v = b.v ORDER BY a.v",
                            "v\tk\n1\t1\n2\t2\n3\t0\n"},
                    {"SELECT v FROM w WHERE v < 3 UNION ALL SELECT v FROM (SELECT v FROM w LIMIT " + waits + "-2 END)",
                            "v\n1\n2\n49\n50\n"},
                    // arguments read when a filter, a projection or an aggregate key opens
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3)", "v\n1\n3\n"},
                    {"SELECT k, count() FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3, 7) GROUP BY k ORDER BY k",
                            "k\tcount\n0\t1\n1\t2\n"},
                    {"SELECT v FROM w WHERE ts::VARCHAR LIKE " + waits + "'%1%' END", v1To50.toString()},
                    {"SELECT v, v IN (" + waits + "1 ELSE 2 END) m FROM w", vAndM.toString()},
                    // SAMPLE BY TIME ZONE and OFFSET, which the bucket key reads when it opens
                    {"SELECT ts, count() FROM w SAMPLE BY 10U ALIGN TO CALENDAR TIME ZONE " + waits + "'Europe/Berlin' END", """
                            ts\tcount
                            1970-01-01T00:00:00.000000Z\t9
                            1970-01-01T00:00:00.000010Z\t10
                            1970-01-01T00:00:00.000020Z\t10
                            1970-01-01T00:00:00.000030Z\t10
                            1970-01-01T00:00:00.000040Z\t10
                            1970-01-01T00:00:00.000050Z\t1
                            """},
                    {"SELECT ts, count() FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END",
                            "ts\tcount\n1970-01-01T00:10:00.000000Z\t50\n"},
                    // SAMPLE BY FROM and TO, and timestamp predicates, which the scan's intervals read when it opens
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)", from5To40},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO " + waits + "40::TIMESTAMP END FILL(NULL)", from5To40},
                    {"SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END", """
                            ts\tcount
                            1970-01-01T00:00:00.000005Z\t10
                            1970-01-01T00:00:00.000015Z\t10
                            1970-01-01T00:00:00.000025Z\t10
                            1970-01-01T00:00:00.000035Z\t10
                            1970-01-01T00:00:00.000045Z\t6
                            """},
                    {"SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END", v11To50.toString()},
                    {"SELECT v FROM w WHERE ts BETWEEN 5::TIMESTAMP AND " + waits + "9::TIMESTAMP END ORDER BY v DESC",
                            "v\n9\n8\n7\n6\n5\n"},
                    // both inputs of a join wait as they open: the second one's scan defers its wait after the first one's
                    {"SELECT a.v, b.v FROM (w WHERE ts > " + waits + "10::TIMESTAMP END) a ASOF JOIN (w WHERE ts > " + waits + "5::TIMESTAMP END) b",
                            asof11To50.toString()},
                    // the bounds a wait reaches and those of a bind variable
                    {"SELECT v FROM w LIMIT " + waits + "$1 END", "v\n1\n2\n"}
            };
            bindVariableService.setLong(0, 2);
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsInJoinResidualAndFusedChain() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink leftNullExp = new StringSink();
            leftNullExp.put("v\tv1\n");
            for (int v = 1; v <= 50; v++) {
                leftNullExp.put(v).put("\tnull\n");
            }
            final StringSink rightJoinExp = new StringSink();
            rightJoinExp.put("v\tv1\n");
            for (int b = 1; b <= 50; b++) {
                if (b % 3 != 0) {
                    rightJoinExp.put("null\t").put(b).put('\n');
                }
            }
            for (int a = 3; a <= 48; a += 3) {
                rightJoinExp.put(a).put('\t').put(51 - a).put('\n');
            }
            final String[][] queries = {
                    // an ON residual that a hash probe evaluates, which reads the bounds of its IN list as it opens
                    {"SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3) ORDER BY a.v, b.v",
                            leftNullExp.toString()},
                    {"SELECT a.v, b.v FROM w a RIGHT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3, 51) ORDER BY a.v, b.v",
                            rightJoinExp.toString()},
                    // an aggregate that reads its rows through an order-sensitive projection, whose expressions it opens
                    {"SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)", "sum\n2\n"},
                    {"SELECT k, sum(r) FROM (SELECT k, rnd_int(1, 2, 0) * 0 + v r FROM w) WHERE r IN (" + waits + "1 ELSE 2 END, 3) GROUP BY k ORDER BY k",
                            "k\tsum\n0\t3\n1\t1\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsInNestedOpen() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("CREATE TABLE sy AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink vLt4Exp = new StringSink();
            vLt4Exp.put("v\tl\n");
            for (int v = 1; v <= 50; v++) {
                vLt4Exp.put(v).put('\t').put(v < 4).put('\n');
            }
            // a sub-query whose own open waits: its reader passes the wait to the consumer, at a row of the outer query or
            // in a step of the outer open, which waits too
            final String[][] queries = {
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3))", "v\n1\n2\n3\n"},
                    {"SELECT v FROM w WHERE v = (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))", "v\n4\n"},
                    {"SELECT v FROM sy WHERE k IN (SELECT k FROM sy LIMIT " + waits + "2 END)", "v\n1\n2\n5\n6\n9\n10\n13\n14\n17\n18\n"},
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))",
                            "v\n1\n3\n"},
                    {"SELECT v, v < (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END)) l FROM w", vLt4Exp.toString()},
                    // the sub-query that a sub-query's open reads waits on a timer as that open opens it, apart from the
                    // waiting step of the outer open that reads the sub-query
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM w WHERE v <= (SELECT count() + 2 FROM sleep(0.01)))",
                            "v\n1\n3\n"},
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT m FROM (SELECT max(v) m FROM w) WHERE m >= (SELECT count() FROM sleep(0.01)))",
                            "v\n1\n3\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertTrue(sql, openWaitSuspendedRows(sql, actual) > 0);
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsInTableFunctionArguments() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final Rnd rnd = new Rnd(1, 2);
            final StringSink rndSeqExp = new StringSink();
            rndSeqExp.put("x\tr\n");
            for (int x = 1; x <= 5; x++) {
                rnd.nextInt(); // rnd_int nanRate check (nanRate=0 -> nr=1, never null)
                rndSeqExp.put(x).put('\t').put(1 + rnd.nextPositiveInt() % 100).put('\n');
            }
            final String[][] queries = {
                    {"SELECT x FROM long_sequence(" + waits + "3 END)", "x\n1\n2\n3\n"},
                    {"SELECT x, rnd_int(1, 100, 0) r FROM long_sequence(5, " + waits + "1 END, 2)", rndSeqExp.toString()},
                    // a duration of no whole millisecond registers no timer, whose waits would add to the argument's
                    {"SELECT count() FROM sleep(" + waits + "0 END)", "count\n1\n"},
                    {"SELECT * FROM generate_series(1, " + waits + "5 END)", "generate_series\n1\n2\n3\n4\n5\n"},
                    {"SELECT * FROM generate_series(" + waits + "1::TIMESTAMP END, 5::TIMESTAMP, '1U')", """
                            generate_series
                            1970-01-01T00:00:00.000001Z
                            1970-01-01T00:00:00.000002Z
                            1970-01-01T00:00:00.000003Z
                            1970-01-01T00:00:00.000004Z
                            1970-01-01T00:00:00.000005Z
                            """},
                    {"SELECT a.x, b.v FROM long_sequence(" + waits + "2 END) a CROSS JOIN (SELECT v FROM w LIMIT 2) b",
                            "x\tv\n1\t1\n1\t2\n2\t1\n2\t2\n"},
                    {"SELECT b.x, a.v FROM (SELECT v FROM w LIMIT 2) a CROSS JOIN long_sequence(" + waits + "2 END) b",
                            "x\tv\n1\t1\n2\t1\n1\t2\n2\t2\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                // a commit while the argument waits: the evaluation that runs again keeps the target it bound
                final AtomicBoolean isCommitted = new AtomicBoolean();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual, () -> {
                    drainWalQueue();
                    if (isCommitted.compareAndSet(false, true)) {
                        execute("INSERT INTO waiting VALUES (1)");
                    }
                }));
                TestUtils.assertEquals(sql, expected, actual);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsWhenIndexKeysReadWaitingOpen() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            createOpenWaitKeyTables();
            // the keys of an index read and of a LATEST ON come from a sub-query that they read row by row and keep no
            // row of, and whose own open waits: the open that reads them suspends at the consumer, as the scan bound's
            // does, and they read the rows once that open completes
            final String[] queries = openWaitKeyQueries("CASE WHEN wait_wal_table('waiting') THEN ");
            final String[] expectedRows = expectedOpenWaitKeyQueries();
            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final String expected = expectedRows[i];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsWhenScanBoundReadsWaitingOpen() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // a scan's sub-query bound reads its sub-query row by row and keeps no row, so it reads the rows in place;
            // the sub-query's own open, which waits, completes first under the scan's open, which suspends at its wait.
            // The open holds the sub-query's cursor until the step runs again, so the consumer's sink receives the wait,
            // as for every other wait of an open, where the open used to wait in place until the query's timeout
            final String[] queries = openWaitBoundQueries("CASE WHEN wait_wal_table('waiting') THEN ");
            final String[] expectedRows = expectedOpenWaitBoundQueries();
            bindVariableService.setLong(0, 4);
            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final String expected = expectedRows[i];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitSuspendsWhereOpenReadsSubquery() throws Exception {
        // the test counts the waits of the open, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            execute("CREATE TABLE sy AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sx AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final StringSink projExp = new StringSink();
            projExp.put("v\tm\tl\n");
            for (int v = 1; v <= 50; v++) {
                projExp.put(v).put('\t').put(v == 1).put('\t').put(v < 50).put('\n');
            }
            final StringSink v11To49 = new StringSink();
            v11To49.put("v\n");
            for (int v = 11; v <= 49; v++) {
                v11To49.put(v).put('\n');
            }
            // the step of the open that waits reads a sub-query before or after its wait: the open suspends, and the step
            // that runs again after the wait keeps what it read
            final String[][] queries = {
                    {"SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM w)", "v\n1\n3\n"},
                    {"SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)", "v\n1\n3\n"},
                    {"SELECT v, v IN (" + waits + "1 ELSE 2 END) m, v < (SELECT max(v) FROM w) l FROM w", projExp.toString()},
                    {"SELECT k, count() FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3, 7) AND v < (SELECT max(v) FROM w) GROUP BY k ORDER BY k",
                            "k\tcount\n0\t1\n1\t2\n"},
                    {"SELECT v FROM sy WHERE k IN (SELECT k FROM sy WHERE v < 3) AND v IN (" + waits + "1 ELSE 2 END, 5, 6)",
                            "v\n1\n5\n6\n"},
                    // the scan's intervals read the sub-query, and the scan's keys of an index read
                    {"SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w)", v11To49.toString()},
                    {"SELECT v FROM w WHERE ts < (SELECT max(ts) FROM w) AND ts > " + waits + "10::TIMESTAMP END", v11To49.toString()},
                    {"SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v < 3) AND ts > " + waits + "4::TIMESTAMP END",
                            "v\n5\n6\n9\n10\n13\n14\n17\n18\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitSuspendedRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testOpenWaitTracksStartedFunctionOnce() throws Exception {
        // an open that runs again after a wait initializes its functions again; its release closes each of them once
        final AtomicInteger closed = new AtomicInteger();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public void onCursorClosed() {
                closed.incrementAndGet();
            }
        });
        try (Function function = new TestLatchedCounterFunctionFactory().newInstance(0, null, null, configuration, sqlExecutionContext)) {
            final ObjList<Function> started = new ObjList<>();
            Function.initTracked(started, function, null, sqlExecutionContext);
            Function.initTracked(started, function, null, sqlExecutionContext);
            Function.cursorClosed(started);
            Assert.assertEquals(1, started.size());
            Assert.assertEquals(1, closed.get());
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test
    public void testOpenWaitWaitsInPlaceWithoutConsumerSink() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("waiting"));
            final String[][] queries = {
                    {"SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN 3 ELSE 4 END", "v\n1\n2\n3\n"},
                    {"SELECT v FROM w WHERE v IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3)", "v\n1\n3\n"}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final long registered = tracker.getWaiterRegistrationCount();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // a consumer without a task-wait sink reads the cursor row by row: the open waits in place, on the WAL
                    final StringSink actual = new StringSink();
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final Thread consumer = new Thread(() -> {
                        try {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        } catch (Throwable th) {
                            failure.set(th);
                        }
                    });
                    consumer.start();
                    TestUtils.assertEventually(() -> Assert.assertTrue(tracker.getWaiterRegistrationCount() > registered), 10);
                    Assert.assertTrue(consumer.isAlive());
                    drainWalQueue();
                    consumer.join();
                    Assert.assertNull(failure.get());
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testOpenWaitWindowSettlesRuntimeConstant() throws Exception {
        // the test counts the waits of the window's value, to which an asynchronous read would add its own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // windows that cannot repeat a call read a value fixed for the execution that waits: the stage ahead of them
            // waits for it at the first row, and the window's own call no longer waits
            final String following = "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING";
            final StringSink exp0 = new StringSink();
            exp0.put("v\tm\n");
            final StringSink exp1 = new StringSink();
            exp1.put("v\tm\n");
            final StringSink exp2 = new StringSink();
            exp2.put("v\tm\n");
            final StringSink exp3 = new StringSink();
            exp3.put("v\tm\tr\n");
            for (int v = 1; v <= 50; v++) {
                exp0.put(v).put("\t7\n");
                exp1.put(v).put('\t').put(v).put('\n');
                final int nextInPartition = v + 3 <= 50 ? v + 3 : v;
                exp2.put(v).put('\t').put(nextInPartition + 1).put('\n');
                exp3.put(v).put('\t').put(v + 3 <= 50 ? 2 : 1).put('\t').put(v).put('\n');
            }
            final String[][] queries = {
                    {"SELECT v, first_value(CASE WHEN wait_wal_table('waiting') THEN 7 END) OVER (ORDER BY ts " + following + ") m FROM w", exp0.toString()},
                    {"SELECT v, row_number() OVER (PARTITION BY wait_wal_table('waiting')) m FROM w", exp1.toString()},
                    {"SELECT v, max(wait_wal_table('waiting')::INT + v) OVER (PARTITION BY k ORDER BY ts " + following + ") m FROM w", exp2.toString()},
                    {"SELECT v, count(CASE WHEN wait_wal_table('waiting') THEN v END) OVER (PARTITION BY k ORDER BY ts " + following + ") m, "
                            + "row_number() OVER (PARTITION BY wait_wal_table('waiting')) r FROM w", exp3.toString()}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String expected = query[1];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink nonWaiting = new StringSink();
                printBatchSql(sql, nonWaiting);
                TestUtils.assertEquals(sql, expected, nonWaiting);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
            // no row reaches the window, which then reads no value and waits for none
            final String empty = queries[0][0].replace("FROM w", "FROM w WHERE v > 100");
            final StringSink actual = new StringSink();
            Assert.assertEquals(0, openWaitRows(empty, actual));
            TestUtils.assertEquals("v\tm\n", actual);
            drainWalQueue();
        });
    }

    @Test
    public void testParallelAggregateKeepsMergedTextUntilCursorClose() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE g AS (
                        SELECT (x % 4103)::INT k, (x % 5)::INT t, x::STRING s, x::VARCHAR v,
                               CASE WHEN x % 5 = 0 THEN '11223344-5555-6666-7777-888899990000'::UUID
                                    ELSE NULL END u, x::TIMESTAMP ts
                        FROM long_sequence(21000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("CREATE TABLE a AS (SELECT (x - 1)::INT id FROM long_sequence(4103))", context);
            engine.execute("CREATE TABLE b AS (SELECT (x - 1)::INT id FROM long_sequence(5))", context);
            engine.execute("ALTER TABLE g CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final StringSink actual = new StringSink();
            final StringSink expected = new StringSink();
            final String[] minSByT = new String[5];
            final String[] maxVByT = new String[5];
            final String[] minSByK = new String[4103];
            final String[] maxVByK = new String[4103];
            final long[] sumTByK = new long[4103];
            for (int x = 1; x <= 21_000; x++) {
                final int k = x % 4103;
                final int t = x % 5;
                final String sv = Integer.toString(x);
                if (minSByT[t] == null || sv.compareTo(minSByT[t]) < 0) {
                    minSByT[t] = sv;
                }
                if (maxVByT[t] == null || sv.compareTo(maxVByT[t]) > 0) {
                    maxVByT[t] = sv;
                }
                if (minSByK[k] == null || sv.compareTo(minSByK[k]) < 0) {
                    minSByK[k] = sv;
                }
                if (maxVByK[k] == null || sv.compareTo(maxVByK[k]) > 0) {
                    maxVByK[k] = sv;
                }
                sumTByK[k] += t;
            }
            final StringSink expByT = new StringSink();
            expByT.put("t\tmin\tmax\n");
            for (int t = 0; t < 5; t++) {
                expByT.put(t).put('\t').put(minSByT[t]).put('\t').put(maxVByT[t]).put('\n');
            }
            final StringSink expByK = new StringSink();
            expByK.put("k\tmin\tmax\n");
            final StringSink expById = new StringSink();
            expById.put("id\tmin\tmax\n");
            final StringSink expByIdDec = new StringSink();
            expByIdDec.put("id\tmin\tmax\tsum\n");
            for (int k = 0; k < 4103; k++) {
                expByK.put(k).put('\t').put(minSByK[k]).put('\t').put(maxVByK[k]).put('\n');
                expById.put(k).put('\t').put(minSByK[k]).put('\t').put(maxVByK[k]).put('\n');
                expByIdDec.put(k).put('\t').put(minSByK[k]).put('\t').put(maxVByK[k]).put('\t').put(sumTByK[k]).put('\n');
            }
            final String[][] queries = {
                    {"SELECT min(u) m FROM g", "m\n11223344-5555-6666-7777-888899990000\n"},
                    {"SELECT t, min(s), max(v) FROM g ORDER BY t", expByT.toString()},
                    {"SELECT k, min(s), max(v) FROM g ORDER BY k", expByK.toString()},
                    {"SELECT a.id, min(g.s), max(g.v) FROM g JOIN a ON g.k = a.id JOIN b ON g.t = b.id ORDER BY a.id", expById.toString()},
                    // the sum of a DECIMAL(4, 0), which can overflow, has partial states as well
                    {"SELECT a.id, min(g.s), max(g.v), sum(g.t::DECIMAL(4, 0)) FROM g JOIN a ON g.k = a.id JOIN b ON g.t = b.id", expByIdDec.toString()}
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String javaExpected = query[1];
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                    TestUtils.assertContains(actual, "Partial Group By");
                    TestUtils.printSql(compiler, serial, sql, expected);
                    if (sql.contains("ORDER BY")) {
                        TestUtils.assertEquals(sql, javaExpected, expected);
                    } else {
                        TestUtils.assertEquals(sql, sortedRows(javaExpected), sortedRows(expected));
                    }
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        for (int pass = 0; pass < 2; pass++) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            if (sql.contains("ORDER BY")) {
                                TestUtils.assertEquals(sql, javaExpected, actual);
                            } else {
                                TestUtils.assertEquals(sql, sortedRows(javaExpected), sortedRows(actual));
                            }
                            cursor.toTop();
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelAggregateLocalDelivery() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE agg AS (SELECT x, (x % 7)::int k, "
                    + "CASE WHEN x = 513 THEN 'first' WHEN x = 1025 THEN 'later' ELSE x::varchar END v "
                    + "FROM long_sequence(8192))", context);
            context.changePageFrameSizes(128, 128);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            final String metadata = "SELECT count() n FROM agg";
            final String filtered = metadata + " WHERE k = 0";
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN " + metadata, sink);
                TestUtils.assertNotContains(sink, "Gather");
                TestUtils.printSql(compiler, context, metadata, sink);
                TestUtils.assertEquals("n\n8192\n", sink);
                TestUtils.printSql(compiler, context, "EXPLAIN " + filtered, sink);
                TestUtils.assertContains(sink, "Partial Group By");
                TestUtils.assertNotContains(sink, "Gather");
                TestUtils.printSql(compiler, context, filtered, sink);
                TestUtils.assertEquals("n\n1170\n", sink);
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT k, sum(x) FROM agg", sink);
                TestUtils.assertContains(sink, "Partial Group By");
                TestUtils.assertNotContains(sink, "Gather");
                TestUtils.printSql(compiler, context, "SELECT k, sum(x) FROM agg", sink);
                TestUtils.assertEquals("k\tsum\n0\t4795245\n1\t4796416\n2\t4797587\n3\t4790565\n4\t4791735\n5\t4792905\n6\t4794075\n", sortedRows(sink));
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT k, sum((x % 10)::DECIMAL(4, 0)) FROM agg", sink);
                TestUtils.assertContains(sink, "Partial Group By");
                TestUtils.assertNotContains(sink, "Gather");
                try (RecordCursorFactory factory = select(compiler, "SELECT min(x) FROM agg WHERE v <= x", context)) {
                    // the driver that fails first ends the query, whichever of the two rows it read
                    final String failure = assertCastFails(factory, context).toString();
                    Assert.assertTrue(failure, failure.contains("`first`") || failure.contains("`later`"));
                }
                TestUtils.printSql(compiler, context, filtered, sink);
                TestUtils.assertEquals("n\n1170\n", sink);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelAggregateResolvesConstantSymbolResults() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(sampleByKernelTable("sk"), context);
            final long[] globalSum = {0};
            final boolean[] globalHasVal = {false};
            final TreeMap<String, long[]> byKey = new TreeMap<>();
            final TreeMap<Long, long[]> byBucket = new TreeMap<>();
            final long[] firstTs = {Numbers.LONG_NULL};
            scanTable(engine, context, "sk", (rec, meta) -> {
                final long v = rec.getLong(meta.getColumnIndex("v"));
                // in QuestDB, LONG_NULL % 7 is LONG_NULL and LONG_NULL <> 0 is true
                if (v == Numbers.LONG_NULL || v % 7 != 0) {
                    final CharSequence sym = rec.getSymA(meta.getColumnIndex("k"));
                    final String k = sym == null ? "" : sym.toString();
                    final long ts = rec.getTimestamp(meta.getColumnIndex("ts"));
                    if (firstTs[0] == Numbers.LONG_NULL) {
                        firstTs[0] = ts;
                    }
                    final long bucket = firstTs[0] + ((ts - firstTs[0]) / 60_000_000L) * 60_000_000L;
                    final long[] keyAcc = byKey.computeIfAbsent(k, ignored -> new long[2]);
                    final long[] bucketAcc = byBucket.computeIfAbsent(bucket, ignored -> new long[2]);
                    if (v != Numbers.LONG_NULL) {
                        globalSum[0] += v;
                        globalHasVal[0] = true;
                        keyAcc[0] += v;
                        keyAcc[1] = 1;
                        bucketAcc[0] += v;
                        bucketAcc[1] = 1;
                    }
                }
            });
            final String globalExp = "label\tmissing\ttotal\nλ's\t\t" + (globalHasVal[0] ? Long.toString(globalSum[0]) : "null") + "\n";
            final StringSink keyedExp = new StringSink();
            keyedExp.put("k\tlabel\tmissing\ttotal\n");
            for (Map.Entry<String, long[]> entry : byKey.entrySet()) {
                keyedExp.put(entry.getKey()).put("\tλ's\t\t")
                        .put(entry.getValue()[1] != 0 ? Long.toString(entry.getValue()[0]) : "null").put('\n');
            }
            final StringSink sampleExp = new StringSink();
            sampleExp.put("ts\tlabel\tmissing\ttotal\n");
            for (Map.Entry<Long, long[]> entry : byBucket.entrySet()) {
                appendMicros(sampleExp, entry.getKey());
                sampleExp.put("\tλ's\t\t").put(entry.getValue()[1] != 0 ? Long.toString(entry.getValue()[0]) : "null").put('\n');
            }
            final String calls = "first('λ''s'::SYMBOL) label, last(NULL::SYMBOL) missing, sum(v) total FROM sk WHERE v % 7 <> 0";
            final String[][] queries = {
                    {"SELECT " + calls, globalExp},
                    {"SELECT k, " + calls + " GROUP BY k ORDER BY k", keyedExp.toString()},
                    {"SELECT ts, " + calls + " SAMPLE BY 1m ALIGN TO FIRST OBSERVATION", sampleExp.toString()}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, sql.contains("SAMPLE BY") ? "Sample By" : "Partial Group By", 4));
                assertBatchParallel(compiler, context, sql, query[1], true);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor first = factory.getCursor(context)) {
                    final int label = factory.getMetadata().getColumnIndexQuiet("label");
                    final int missing = factory.getMetadata().getColumnIndexQuiet("missing");
                    final SymbolTable held = first.newSymbolTable(label);
                    try {
                        try (RecordCursor second = factory.getCursor(context)) {
                            Assert.assertTrue(sql, second.hasNext());
                            TestUtils.assertEquals("λ's", second.getRecord().getSymA(label));
                        }
                        Assert.assertTrue(sql, first.hasNext());
                        TestUtils.assertEquals("λ's", held.valueOf(first.getRecord().getInt(label)));
                        Assert.assertNull(first.getSymbolTable(missing).valueOf(first.getRecord().getInt(missing)));
                    } finally {
                        Misc.freeIfCloseable(held);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            assertBatchParallel(compiler, context, "SELECT first('λ''s'::SYMBOL), sum(v) FROM sk WHERE id < 0", "first\tsum\n\tnull\n", true);
        });
    }

    @Test
    public void testParallelAppliedFilterPreservesRawPosition() throws Exception {
        // the WHERE of a live view runs in each driver of a read of its applied base, which reports the raw position of
        // each row it delivers for every start, and evaluates each row after the start once; a read whose budget is under
        // a batch runs on the consumer's thread and evaluates no batch past its budget
        final TestWorkerPool pool = new TestWorkerPool("live-view-scan", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            engine.execute("create table r as (select x, ((x - 1) * 30000000L)::timestamp ts from long_sequence(12_000)) timestamp(ts) partition by day", context);
            engine.execute("alter table r convert partition to parquet where ts < '1970-01-05'", context);
            final CountDownLatch lastPartition = new CountDownLatch(1);
            final AtomicBoolean ranOnWorker = new AtomicBoolean();
            final AtomicInteger calls = new AtomicInteger();
            final Thread owner = Thread.currentThread();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long value = rec.getLong(0);
                    if (value == 1) {
                        try {
                            Assert.assertTrue(lastPartition.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    } else if (value == 11_521) {
                        lastPartition.countDown();
                    }
                    calls.incrementAndGet();
                    if (Thread.currentThread() != owner) {
                        ranOnWorker.set(true);
                    }
                    return value % 97 == 0;
                }
            });
            context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (RecordCursorFactory factory = engine.select("select x, ts, sum(x) over (order by ts rows 1 preceding) s from r "
                    + "where test_latched_counter()", context);
                 LiveViewFrameScan scan = new LiveViewFrameScan()) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, Numbers.LONG_NULL,
                        Long.MAX_VALUE), true, BatchRuntime.BATCH_ROW_COUNT, context);
                for (int start : new int[]{0, 3103, 11_999, 12_001}) {
                    scan.toTop();
                    calls.set(0);
                    scan.skipRawRows(start);
                    long expected = (start / 97L + 1) * 97;
                    for (BatchView batch; (batch = scan.nextBatch()) != null; ) {
                        BatchRecord record = scan.getRecord();
                        record.of(batch);
                        for (int row = 0; row < batch.getRowCount(); row++) {
                            record.setRow(row);
                            Assert.assertEquals(expected, record.getLong(0));
                            Assert.assertEquals(expected - start, scan.filteredScanRows(batch, row));
                            expected += 97;
                        }
                    }
                    Assert.assertEquals(Math.max(0, 12_000 - start), scan.filteredScanRows(null, 0));
                    Assert.assertEquals(Math.max(0, 12_000 - start), calls.get());
                    Assert.assertEquals(12_028, expected);
                }
                Assert.assertTrue(ranOnWorker.get());
                scan.toTop();
                Assert.assertTrue(scan.hasNext());
                Assert.assertEquals(97, scan.getRecord().getLong(0));
                scan.close();
                for (long budget : new long[]{1, BatchRuntime.BATCH_ROW_COUNT - 1}) {
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, Numbers.LONG_NULL,
                            Long.MAX_VALUE), true, budget, context);
                    Assert.assertTrue(scan.hasPushedFilter());
                    calls.set(0);
                    final BatchView batch = scan.nextBatch();
                    Assert.assertNotNull(batch);
                    final BatchRecord record = scan.getRecord();
                    record.of(batch);
                    record.setRow(0);
                    Assert.assertEquals(97, record.getLong(0));
                    Assert.assertEquals(97, scan.filteredScanRows(batch, 0));
                    // one row a batch reads up to the row it delivers, a batch of a budget under a batch reads that batch
                    Assert.assertEquals(budget == 1 ? 97 : budget, calls.get());
                    Assert.assertEquals(launches, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
                    scan.close();
                }
            } finally {
                context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testParallelAppliedFrameScanRewindsAndSkipsInOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            engine.execute("create table readings as (select x, x::timestamp ts from long_sequence(50000)) timestamp(ts)", context);
            context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (RecordCursorFactory factory = engine.select("select x, ts, sum(x) over (order by ts rows 1 preceding) s from readings", context);
                 LiveViewFrameScan scan = new LiveViewFrameScan()) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFrameCursor(context,
                        PartitionFrameCursorFactory.ORDER_ASC), true, Long.MAX_VALUE, context);
                RecordCursor.Counter skip = new RecordCursor.Counter();
                skip.set(3103);
                scan.skipRows(skip, Long.MAX_VALUE);
                Assert.assertEquals(0, skip.get());
                long expected = 3104;
                BatchRecord record = scan.getRecord();
                for (BatchView batch; (batch = scan.nextBatch()) != null; ) {
                    record.of(batch);
                    for (int r = 0; r < batch.getRowCount(); r++) {
                        record.setRow(r);
                        Assert.assertEquals(expected++, record.getLong(0));
                    }
                }
                Assert.assertEquals(50001, expected);
                for (int pass = 0; pass < 2; pass++) {
                    scan.toTop();
                    for (int i = 1; i <= 3000; i++) {
                        Assert.assertTrue(scan.hasNext());
                        Assert.assertEquals(i, record.getLong(0));
                    }
                }
            } finally {
                context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
            }
        });
    }

    @Test
    public void testParallelAppliedInputProjection() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("live-view-scan", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            engine.execute("create table base (ts timestamp, sym symbol, px double) timestamp(ts) partition by day bypass wal", context);
            engine.execute("insert into base select (x * 30000000L)::timestamp, case when x % 2 = 0 then 's' else 'x' end, x::double from long_sequence(12000)", context);
            context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (RecordCursorFactory factory = engine.select("select ts, sym, px * 2 as p2, avg(px) over "
                    + "(partition by p2 order by ts rows 10 preceding) as ma from base where px > 2000 and sym::string ~ '^s$'", context)) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                Assert.assertNotNull(plan.getBatchInputProjection());
                Assert.assertFalse(plan.getFilter().isThreadSafe());
                final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p2");
                Assert.assertTrue(projected >= 0);
                for (long budget : new long[]{Long.MAX_VALUE, 127, Long.MAX_VALUE}) {
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    try (LiveViewFrameScan source = new LiveViewFrameScan()) {
                        source.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0, Long.MAX_VALUE),
                                true, budget, context);
                        Assert.assertTrue(source.getProjectedTimestampIndex() >= 0);
                        Assert.assertTrue(source.hasPushedFilter());
                        for (int i = 2002; i <= 12000; i += 2) {
                            Assert.assertTrue(source.hasNext());
                            Assert.assertEquals(i * 2.0, source.getRecord().getDouble(projected), 0.0);
                            Assert.assertEquals(i * 30000000L, source.getRecord().getTimestamp(source.getProjectedTimestampIndex()));
                        }
                        Assert.assertFalse(source.hasNext());
                        Assert.assertEquals(budget == Long.MAX_VALUE, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                        source.toTop();
                        source.skipRawRows(3100);
                        Assert.assertTrue(source.hasNext());
                        Assert.assertEquals(6204.0, source.getRecord().getDouble(projected), 0.0);
                    }
                }
            } finally {
                context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
            }
        });
    }

    @Test
    public void testParallelAsofAndSpliceJoins() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x id, (x % 500)::int k, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, (x % 700)::int k, rnd_double() d, timestamp_sequence('2023-12-31T23:00', 1_300_000) ts FROM long_sequence(250_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final int ln = 300_000;
            final int rn = 250_000;
            final long lBase = MicrosTimestampDriver.floor("2024-01-01");
            final long rBase = MicrosTimestampDriver.floor("2023-12-31T23:00");
            final String[] lV = new String[ln];
            final int[] lIdx = {0};
            final StringSink cell = new StringSink();
            scanTable(engine, context, "l", (rec, meta) -> {
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 2, cell);
                lV[lIdx[0]++] = cell.toString();
            });
            final double[] rD = new double[rn];
            final int[] rIdxArr = {0};
            scanTable(engine, context, "r", (rec, meta) -> rD[rIdxArr[0]++] = rec.getDouble(2));

            // Q0: l ASOF JOIN r ON (k), Q4: group by r.k, Q5: LIMIT -20
            final int[] lastRByK = new int[700];
            Arrays.fill(lastRByK, -1);
            final long[] countByRK = new long[500];
            final long[] sumByRK = new long[500];
            long unmatchedCount = 0;
            long unmatchedSum = 0;
            final StringSink q0 = new StringSink();
            q0.put("id\tid1\td\tv\n");
            final StringSink q5 = new StringSink();
            q5.put("id\tid1\n");
            int ri = 0;
            for (int li = 0; li < ln; li++) {
                final long lId = li + 1L;
                final long lTs = lBase + li * 1_000_000L;
                while (ri < rn && rBase + ri * 1_300_000L <= lTs) {
                    lastRByK[(int) ((ri + 1L) % 700L)] = ri;
                    ri++;
                }
                final int lk = (int) (lId % 500L);
                final int m = lastRByK[lk];
                q0.put(lId).put('\t');
                if (m < 0) {
                    q0.put("null\tnull\t");
                    unmatchedCount++;
                    unmatchedSum += lId;
                } else {
                    q0.put(m + 1L).put('\t').put(rD[m]).put('\t');
                    countByRK[lk]++;
                    sumByRK[lk] += lId;
                }
                q0.put(lV[li]).put('\n');
                if (li >= ln - 20) {
                    q5.put(lId).put('\t').put(m < 0 ? "null" : Long.toString(m + 1L)).put('\n');
                }
            }
            final StringSink q4 = new StringSink();
            q4.put("k\tc\ts\n");
            if (unmatchedCount > 0) {
                q4.put("null\t").put(unmatchedCount).put('\t').put(unmatchedSum).put('\n');
            }
            for (int k = 0; k < 500; k++) {
                if (countByRK[k] > 0) {
                    q4.put(k).put('\t').put(countByRK[k]).put('\t').put(sumByRK[k]).put('\n');
                }
            }

            // Q1: l LT JOIN r ON (k) TOLERANCE 10m
            Arrays.fill(lastRByK, -1);
            final StringSink q1 = new StringSink();
            q1.put("id\tid1\n");
            ri = 0;
            for (int li = 0; li < ln; li++) {
                final long lId = li + 1L;
                final long lTs = lBase + li * 1_000_000L;
                while (ri < rn && rBase + ri * 1_300_000L < lTs) {
                    lastRByK[(int) ((ri + 1L) % 700L)] = ri;
                    ri++;
                }
                final int m = lastRByK[(int) (lId % 500L)];
                final boolean within = m >= 0 && lTs - (rBase + m * 1_300_000L) <= 600_000_000L;
                q1.put(lId).put('\t').put(within ? Long.toString(m + 1L) : "null").put('\n');
            }

            // Q2: l ASOF JOIN r WHERE l.id % 3 = 0
            final StringSink q2 = new StringSink();
            q2.put("id\tid1\n");
            ri = 0;
            int lastR = -1;
            for (int li = 0; li < ln; li++) {
                final long lId = li + 1L;
                final long lTs = lBase + li * 1_000_000L;
                while (ri < rn && rBase + ri * 1_300_000L <= lTs) {
                    lastR = ri;
                    ri++;
                }
                if (lId % 3 == 0) {
                    q2.put(lId).put('\t').put(lastR < 0 ? "null" : Long.toString(lastR + 1L)).put('\n');
                }
            }

            // Q3: l LT JOIN (SELECT * FROM r WHERE d > 0.5) r ON (k)
            Arrays.fill(lastRByK, -1);
            final StringSink q3 = new StringSink();
            q3.put("id\tid1\n");
            ri = 0;
            for (int li = 0; li < ln; li++) {
                final long lId = li + 1L;
                final long lTs = lBase + li * 1_000_000L;
                while (ri < rn && rBase + ri * 1_300_000L < lTs) {
                    if (rD[ri] > 0.5) {
                        lastRByK[(int) ((ri + 1L) % 700L)] = ri;
                    }
                    ri++;
                }
                final int m = lastRByK[(int) (lId % 500L)];
                q3.put(lId).put('\t').put(m < 0 ? "null" : Long.toString(m + 1L)).put('\n');
            }

            // Q6: l SPLICE JOIN r (strictly increasing timestamps on both sides)
            final StringSink q6 = new StringSink();
            q6.put("id\tid1\tts\n");
            int li = 0;
            ri = 0;
            int curL = -1;
            int curR = -1;
            while (li < ln || ri < rn) {
                final long lTs = li < ln ? lBase + li * 1_000_000L : Long.MAX_VALUE;
                final long rTs = ri < rn ? rBase + ri * 1_300_000L : Long.MAX_VALUE;
                if (lTs < rTs) {
                    curL = li++;
                } else if (rTs < lTs) {
                    curR = ri++;
                } else {
                    curL = li++;
                    curR = ri++;
                }
                q6.put(curL < 0 ? "null" : Long.toString(curL + 1L)).put('\t');
                if (curR < 0) {
                    q6.put("null\t\n");
                } else {
                    q6.put(curR + 1L).put('\t');
                    appendMicros(q6, rBase + curR * 1_300_000L);
                    q6.put('\n');
                }
            }

            assertBatchParallel(compiler, context, "SELECT l.id, r.id, r.d, l.v FROM l ASOF JOIN r ON (k)", q0.toString(), true);
            assertBatchParallel(compiler, context, "SELECT l.id, r.id FROM l LT JOIN r ON (k) TOLERANCE 10m", q1.toString(), true);
            assertBatchParallel(compiler, context, "SELECT l.id, r.id FROM l ASOF JOIN r WHERE l.id % 3 = 0", q2.toString(), true);
            assertBatchParallel(compiler, context, "SELECT l.id, r.id FROM l LT JOIN (SELECT * FROM r WHERE d > 0.5) r ON (k)", q3.toString(), true);
            assertBatchParallel(compiler, context, "SELECT r.k, count() c, sum(l.id) s FROM l ASOF JOIN r ON (k) ORDER BY r.k", q4.toString(), true);
            assertBatchParallel(compiler, context, "SELECT l.id, r.id FROM l ASOF JOIN r ON (k) LIMIT -20", q5.toString(), true);
            assertBatchParallel(compiler, context, "SELECT l.id, r.id, r.ts FROM l SPLICE JOIN r", q6.toString(), true);
        });
    }

    @Test
    public void testParallelBackwardScan() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY MONTH", context);
            engine.execute("CREATE TABLE d AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink q0 = new StringSink();
            q0.put("x\tts\n");
            final StringSink q1 = new StringSink();
            q1.put("x\tts\n");
            for (long x = 300_000; x >= 1; x--) {
                q0.put(x).put('\t');
                appendMicros(q0, baseTs + (x - 1L) * 1_000_000L);
                q0.put('\n');
                if (x % 7 == 0) {
                    q1.put(x).put('\t');
                    appendMicros(q1, baseTs + (x - 1L) * 1_000_000L);
                    q1.put('\n');
                }
            }
            final StringSink q2 = new StringSink();
            q2.put("x\tts\n");
            for (int i = 0; i < 50_000; i++) {
                final long x = 399_999L - i * 3L;
                q2.put(x).put('\t');
                appendMicros(q2, baseTs + (x - 1L) * 1_000_000L);
                q2.put('\n');
            }
            final StringSink q3 = new StringSink();
            q3.put("x\tts\n");
            for (long x = 5; x >= 1; x--) {
                q3.put(x).put('\t');
                appendMicros(q3, baseTs + (x - 1L) * 1_000_000L);
                q3.put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT x, ts FROM t ORDER BY ts DESC", q0.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, ts FROM t WHERE x % 7 = 0 ORDER BY ts DESC", q1.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, ts FROM d WHERE x % 3 = 0 ORDER BY ts DESC LIMIT 50_000", q2.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, ts FROM d ORDER BY ts DESC LIMIT -5", q3.toString(), true);
        });
    }

    @Test
    public void testParallelBlockJoinCountAndLimitBeforeResidualError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x FROM long_sequence(3000))", context);
            engine.execute("CREATE TABLE r AS (SELECT x FROM long_sequence(3))", context);
            final String sql = "SELECT l.x, r.x FROM l LEFT JOIN r ON "
                    + "(CASE WHEN l.x + r.x > 64 THEN 1000 ELSE l.x END)::DECIMAL(2,0) > 0 LIMIT 4";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, sql, sink);
            TestUtils.assertEquals("x\tx1\n1\t1\n1\t2\n1\t3\n2\t1\n", sink);
            try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM l a CROSS JOIN l b", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(9_000_000, cursor.getRecord().getLong(0));
                Assert.assertFalse(cursor.hasNext());
            }
        });
    }

    @Test
    public void testParallelBlockJoinKeepsOrderWhenFirstProbePauses() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(4096))", context);
            engine.execute("CREATE TABLE r AS (SELECT (10_000 + x)::INT y FROM long_sequence(3))", context);
            final CountDownLatch first = new CountDownLatch(1);
            final CountDownLatch later = new CountDownLatch(1);
            final AtomicReference<Thread> firstDriver = new AtomicReference<>();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record row, int count) {
                    if (row.getInt(0) == 1 && row.getInt(1) == 10001) {
                        firstDriver.set(Thread.currentThread());
                        first.countDown();
                        try {
                            Assert.assertTrue("another driver must probe while the first pair is paused", later.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    } else if (row.getInt(0) > 64) {
                        try {
                            Assert.assertTrue(first.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                        if (firstDriver.get() != Thread.currentThread()) {
                            later.countDown();
                        }
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT l.x, r.y FROM l FULL JOIN r ON "
                    + "CASE WHEN l.x < r.y THEN test_latched_counter() ELSE false END", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final Record row = cursor.getRecord();
                for (int x = 1; x <= 4096; x++) {
                    for (int y = 10001; y <= 10003; y++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, row.getInt(0));
                        Assert.assertEquals(y, row.getInt(1));
                    }
                }
                Assert.assertFalse(cursor.hasNext());
                Assert.assertEquals(3 * 4096, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                first.countDown();
                later.countDown();
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelBlockJoinOrderAndUnmatchedRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("CREATE TABLE r (y INT)", context);
            engine.execute("INSERT INTO l VALUES (1), (3)", context);
            engine.execute("INSERT INTO r VALUES (0), (2), (3)", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink actual = new StringSink();
            for (String kind : new String[]{"CROSS", "LEFT", "RIGHT", "FULL"}) {
                final String sql = "SELECT l.x, r.y FROM l " + kind + " JOIN r" + (kind.equals("CROSS") ? "" : " ON l.x < r.y");
                actual.clear();
                TestUtils.printSql(compiler, context, sql, actual);
                final String rows = switch (kind) {
                    case "CROSS" -> "1\t0\n1\t2\n1\t3\n3\t0\n3\t2\n3\t3\n";
                    case "LEFT" -> "1\t2\n1\t3\n3\tnull\n";
                    case "RIGHT" -> "null\t0\n1\t2\n1\t3\n";
                    default -> "1\t2\n1\t3\n3\tnull\nnull\t0\n";
                };
                TestUtils.assertEquals("x\ty\n" + rows, actual);
                actual.clear();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                final String plan = actual.toString();
                Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Join") && line.endsWith("4 |")));
            }
        });
    }

    @Test
    public void testParallelBlockJoinResumesAcrossNativeAndParquetBlocksAfterCancellation() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (0), (5000)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int id, x::varchar v, ((x - 1) * 30_000_000L)::timestamp ts "
                    + "FROM long_sequence(5000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE r CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT l.x, r.id, r.v FROM l FULL JOIN r ON CASE WHEN l.x < r.id THEN test_latched_counter() ELSE false END";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(breaker);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(1);
                        }
                    });
                    Assert.assertTrue(error.isInterruption());
                } finally {
                    breaker.reset();
                }
                Assert.assertNull(context.getMemoryTracker());
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record row = cursor.getRecord();
                    final BitSet ids = new BitSet();
                    int unmatched = 0;
                    while (cursor.hasNext()) {
                        final int id = row.getInt(1);
                        if (id == Numbers.INT_NULL) {
                            Assert.assertEquals(5000, row.getInt(0));
                            Assert.assertNull(row.getVarcharA(2));
                            unmatched++;
                            continue;
                        }
                        Assert.assertEquals(0, row.getInt(0));
                        Assert.assertEquals(Integer.toString(id), row.getVarcharA(2).toString());
                        Assert.assertFalse(ids.get(id));
                        ids.set(id);
                    }
                    Assert.assertEquals(1, unmatched);
                    Assert.assertEquals(5000, ids.cardinality());
                    Assert.assertEquals(5001, ids.length());
                    Assert.assertFalse(ids.get(0));
                    Assert.assertEquals(5000, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelBlockJoinResumesWalResidual() throws Exception {
        // the first poll must wait at the WAL wait, not at an asynchronous open or read before it
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(3))");
            execute("INSERT INTO waiting VALUES (0)");
            final String sql = "SELECT a.x, b.x FROM seq a LEFT JOIN seq b ON a.x+b.x=4 AND (a.x=1 OR wait_wal_table('waiting'))";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = planCapacityPrepared(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> waiting = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(waiting::set);
                    try {
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        // a consumer of batches reads every row, so the batch keeps the pair of 1 until the wait of the
                        // pair of 2 completes
                        Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                        Assert.assertThrows(QueryPendingException.class, batch::ensureRows);
                        Assert.assertNotNull(waiting.get());
                        drainWalQueue();
                        Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                        Assert.assertEquals(3, batch.remaining());
                        for (long a = 1; a <= 3; a++) {
                            final Record row = batch.nextRow();
                            Assert.assertEquals(a, row.getLong(0));
                            Assert.assertEquals(4 - a, row.getLong(1));
                        }
                        Assert.assertEquals(ResultBatch.Status.END, batch.poll());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test
    public void testParallelBlockJoinSharesOrderedDerivedRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT x::int x FROM long_sequence(129))", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, (x::string)::symbol s FROM long_sequence(8))", context);
            final String sql = "SELECT l.x, d.y, d.s FROM l FULL JOIN (SELECT y*2 y, s FROM r ORDER BY y DESC LIMIT 3) d "
                    + "ON l.x < d.y";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Join") && line.endsWith("4 |")));
            final StringSink exp0 = new StringSink();
            exp0.put("x\ty\ts\n");
            for (int x = 1; x <= 129; x++) {
                boolean matched = false;
                for (int y : new int[]{16, 14, 12}) {
                    if (x < y) {
                        exp0.put(x).put('\t').put(y).put('\t').put(y / 2).put('\n');
                        matched = true;
                    }
                }
                if (!matched) {
                    exp0.put(x).put("\tnull\t\n");
                }
            }
            assertBatchParallel(compiler, context, sql, exp0.toString(), false);
            final StringSink exp1 = new StringSink();
            exp1.put("x\ty\ts\n");
            for (int x = 1; x <= 129; x++) {
                boolean matched = false;
                if (x < 12) {
                    exp1.put(x).put("\t12\t1\n");
                    matched = true;
                }
                if (x < 15) {
                    exp1.put(x).put("\t15\t2\n");
                    matched = true;
                }
                if (!matched) {
                    exp1.put(x).put("\tnull\t\n");
                }
            }
            assertBatchParallel(compiler, context, "SELECT l.x, d.y, d.s FROM l LEFT JOIN "
                    + "(SELECT sum(y) y, cast(y%3 as symbol) s FROM r GROUP BY s ORDER BY s) d ON l.x < d.y AND d.s <> '0'", exp1.toString(), false);
            final StringSink exp2 = new StringSink();
            exp2.put("x\ty\n");
            for (int x = 1; x <= 129; x++) {
                final int dy = 6 - x;
                if (dy >= 1 && dy <= 3) {
                    exp2.put(x).put('\t').put(dy).put('\n');
                } else {
                    exp2.put(x).put("\tnull\n");
                }
            }
            exp2.put("null\t7\nnull\t8\n");
            assertBatchParallel(compiler, context, "SELECT l.x, d.y FROM l FULL JOIN "
                    + "(SELECT y FROM r WHERE y<4 UNION ALL SELECT y FROM r WHERE y>6) d ON l.x + d.y = 6", exp2.toString(), false);
        });
    }

    @Test
    public void testParallelCancellation() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(50_000, "HOUR"), context);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final String scan = "SELECT a_int, a_varchar FROM all_types";
                for (String sql : new String[]{"SELECT a_int + 1 AS b, a_varchar FROM all_types", scan + " UNION ALL " + scan}) {
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        breaker.reset();
                        Assert.assertEquals(sql.contains("UNION ALL") ? 100_000 : 50_000, count(factory, context));
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) context).with(previous);
            }
        });
    }

    @Test
    public void testParallelCleanupMayResumeOnAnotherThread() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-cleanup", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                final QueryParallelOwnerLoop loop = new QueryParallelOwnerLoop();
                final CountDownLatch opened = new CountDownLatch(1);
                Assert.assertEquals(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        loop.of(engine.getMessageBus().getQueryParallelFiberDispatcher(), context.getCircuitBreaker(), new AsyncQueryProgressState());
                        opened.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(opened.await(5, TimeUnit.SECONDS));
                loop.pause();
            }, configuration, LOG);
        });
    }

    @Test
    public void testParallelCloseVisitsEveryDriverAfterFailure() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE quotes AS (SELECT x FROM long_sequence(10000))", context);
            final AtomicBoolean closing = new AtomicBoolean();
            final AtomicInteger closed = new AtomicInteger();
            final RuntimeException failure = new RuntimeException("first driver close");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public void onClose() {
                    if (closing.get() && closed.incrementAndGet() == 1) {
                        throw failure;
                    }
                }
            });
            try {
                final String[] queries = {
                        "SELECT x FROM quotes WHERE test_latched_counter()",
                        "SELECT CASE WHEN test_latched_counter() THEN x END a, CASE WHEN test_latched_counter() THEN x + 1 END b FROM quotes"
                };
                for (int i = 0; i < queries.length; i++) {
                    closing.set(false);
                    closed.set(0);
                    final RecordCursorFactory factory = compiler.compile(queries[i], context).getRecordCursorFactory();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    } finally {
                        closing.set(true);
                        Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, factory::close));
                    }
                    // the drivers of 4 workers and that of the query's thread
                    Assert.assertEquals(queries[i], 5 * (i + 1), closed.get());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelClosedGateLaunchesNothing() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x FROM long_sequence(400_000))", context);
            context.getBindVariableService().clear();
            context.getBindVariableService().setBoolean("flag", false);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT x, x * 2 y FROM big WHERE :flag", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        -------------------------------------------------
                        | Id | Seg | Operation        | Table | Workers |
                        -------------------------------------------------
                        |  0 | S0  | Ordered Gather   |       |       1 |
                        -------------------------------------------------
                        |  1 | S1  | └─Projection     |       |       4 |
                        |* 2 | S1  |   └─Filter       |       |       4 |
                        |  3 | S1  |     └─Table Scan | big   |       4 |
                        -------------------------------------------------
                        
                          1 - columns: [x, x * 2 AS y]
                          2 - filter: :flag
                        
                        Note
                          - operation 0 restores scan order for the result
                        """), plan);
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                Assert.assertEquals(0, count(compiler, context, "SELECT x, x * 2 y FROM big WHERE :flag"));
                Assert.assertEquals(launches, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
            } finally {
                context.setQueryEngine(previousEngine);
            }
            context.getBindVariableService().setBoolean("flag", true);
            final StringSink expected = new StringSink();
            expected.put("x\ty\n");
            for (long x = 1; x <= 400_000; x++) {
                expected.put(x).put('\t').put(x * 2).put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT x, x * 2 y FROM big WHERE :flag", expected.toString(), true);
        });
    }

    @Test
    public void testParallelConsumerAndDeliveryBlockDoNotWaitForRunningDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x FROM long_sequence(1_000_000))", context);
            context.changePageFrameSizes(100, 10_000);
            final Thread tester = Thread.currentThread();
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (Thread.currentThread() != tester && release.getCount() > 0) {
                        try {
                            if (!release.await(10, TimeUnit.SECONDS)) {
                                isGuardFired.set(true);
                                release.countDown();
                            }
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM big WHERE test_latched_counter()", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                long rows = 0;
                try {
                    // the drivers that fibers run block: the consumer returns with a wait instead of waiting for them
                    ResultBatch.Status status;
                    while ((status = result.poll()) == ResultBatch.Status.READY) {
                        while (result.remaining() > 0) {
                            result.nextRow();
                            rows++;
                        }
                    }
                    Assert.assertEquals(ResultBatch.Status.PENDING, status);
                    Assert.assertNotNull(wait.get());
                    cursor.setDeliveryBlocked(true);
                    Assert.assertFalse(isGuardFired.get());
                    cursor.setDeliveryBlocked(false);
                    release.countDown();
                    while ((status = result.poll()) != ResultBatch.Status.END) {
                        while (result.remaining() > 0) {
                            result.nextRow();
                            rows++;
                        }
                    }
                } finally {
                    release.countDown();
                    TaskWait.enter(previous);
                }
                Assert.assertFalse(isGuardFired.get());
                Assert.assertEquals(1_000_000, rows);
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testParallelConsumerOnAFiber() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(400_000))", context);
            final StringSink expected = new StringSink();
            expected.put("x\tv\ty\n");
            for (long x = 3; x <= 400_000; x += 3) {
                expected.put(x).put('\t').put(x).put('\t').put(x * 2).put('\n');
            }
            try (TestWorkerPool consumerPool = new TestWorkerPool("batch-consumer", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)) {
                consumerPool.start(LOG);
                try {
                    runOnFiber(engine, consumerPool.getFiberRuntime(), () -> assertBatchParallel(compiler, context,
                            "SELECT x, v, x * 2 AS y FROM big WHERE x % 3 = 0", expected.toString(), true));
                } finally {
                    consumerPool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    @Test
    public void testParallelConsumerOnTheQueryPoolLaunchesDrivers() throws Exception {
        // A driver that waits for a fiber wakes the consumer, which runs it, so a consumer on the query pool's own
        // runtime launches its drivers like any other consumer.
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(400_000))", context);
            final StringSink expected = new StringSink();
            expected.put("x\tv\ty\n");
            for (long x = 3; x <= 400_000; x += 3) {
                expected.put(x).put('\t').put(x).put('\t').put(x * 2).put('\n');
            }
            runOnFiber(engine, pool.getFiberRuntime(), () -> {
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                assertBatchParallel(compiler, context, "SELECT x, v, x * 2 AS y FROM big WHERE x % 3 = 0", expected.toString(), true);
                Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
            });
        });
    }

    @Test
    public void testParallelCountAddsCompactAndSparseContributionsToTheSameGroups() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4096);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE overlapping_counts AS (
                        SELECT x id, CASE
                            WHEN x > 262144 AND x % 61 = 0 THEN -2147483648
                            WHEN x > 262144 AND x % 31 = 0 THEN 2147483647
                            ELSE x * 7919 % 16000 END::INT k,
                            (x * 10000L)::TIMESTAMP ts
                        FROM long_sequence(524289)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, count(*) FROM overlapping_counts WHERE id <= :hi";
            context.getBindVariableService().setLong("hi", 524289);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory results = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long hi : new long[]{524289, 262144, 262198, 32, 524289}) {
                        final long[] dense = new long[16_000];
                        long nullCnt = 0;
                        long maxIntCnt = 0;
                        for (long x = 1; x <= hi; x++) {
                            if (x > 262_144 && x % 61 == 0) {
                                nullCnt++;
                            } else if (x > 262_144 && x % 31 == 0) {
                                maxIntCnt++;
                            } else {
                                dense[(int) (x * 7919L % 16_000L)]++;
                            }
                        }
                        final StringSink expected = new StringSink();
                        expected.put("k\tcount\n");
                        if (nullCnt > 0) {
                            expected.put("null\t").put(nullCnt).put('\n');
                        }
                        if (maxIntCnt > 0) {
                            expected.put("2147483647\t").put(maxIntCnt).put('\n');
                        }
                        for (int k = 0; k < dense.length; k++) {
                            if (dense[k] > 0) {
                                expected.put(k).put('\t').put(dense[k]).put('\n');
                            }
                        }
                        final String sortedExpected = sortedRows(expected);
                        serial.getBindVariableService().setLong("hi", hi);
                        context.getBindVariableService().setLong("hi", hi);
                        TestUtils.assertEquals(sql, sortedExpected, sortedRows(printRows(compiler, serial, sql, QueryEngine.BATCH)));
                        TestUtils.assertEquals(sql, sortedExpected, sortedRows(printFactoryRows(results, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testParallelCountRegistersLateKeysInsideAndOutsideADenseRange() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4096);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_holes AS (
                        SELECT id, CASE
                            WHEN id <= 65536 AND key = 2411 THEN 0
                            WHEN id > 131072 AND id % 173 = 0 THEN -2147483648
                            WHEN id > 131072 AND id % 13 = 0 THEN 2147483647
                            ELSE key END::INT k, (id * 1000000L)::TIMESTAMP ts
                        FROM (
                            SELECT x id, (x * 7919 % 4096 - 2048 + 1024)::INT key
                            FROM long_sequence(163841)
                        )
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, count(*) FROM count_holes WHERE id BETWEEN :lo AND :hi";
            context.getBindVariableService().setLong("lo", 1);
            context.getBindVariableService().setLong("hi", 163841);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long hi : new long[]{65536, 131072, 163841, 33, 0, 131072}) {
                        final long[] range = new long[4096];
                        long nullCnt = 0;
                        long maxIntCnt = 0;
                        for (long id = 1, maxId = Math.max(1L, hi); id <= maxId; id++) {
                            final int key = (int) (id * 7919L % 4096L - 2048 + 1024);
                            if (id <= 65_536 && key == 2411) {
                                range[1024]++;
                            } else if (id > 131_072 && id % 173 == 0) {
                                nullCnt++;
                            } else if (id > 131_072 && id % 13 == 0) {
                                maxIntCnt++;
                            } else {
                                range[key + 1024]++;
                            }
                        }
                        final StringSink expected = new StringSink();
                        expected.put("k\tcount\n");
                        if (nullCnt > 0) {
                            expected.put("null\t").put(nullCnt).put('\n');
                        }
                        if (maxIntCnt > 0) {
                            expected.put("2147483647\t").put(maxIntCnt).put('\n');
                        }
                        for (int i = 0; i < range.length; i++) {
                            if (range[i] > 0) {
                                expected.put(i - 1024).put('\t').put(range[i]).put('\n');
                            }
                        }
                        final String sortedExpected = sortedRows(expected);
                        serial.getBindVariableService().setLong("lo", 1);
                        serial.getBindVariableService().setLong("hi", hi);
                        context.getBindVariableService().setLong("hi", hi);
                        TestUtils.assertEquals(sql, sortedExpected, sortedRows(printRows(compiler, serial, sql, QueryEngine.BATCH)));
                        TestUtils.assertEquals(sql, sortedExpected, sortedRows(printFactoryRows(counts, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testParallelCursorRewindStopsDriversInFlight() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 2 = 0", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                for (int pass = 0; pass < 3; pass++) {
                    for (int i = 1; i <= 10; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2L * i, cursor.getRecord().getLong(0));
                    }
                    cursor.toTop();
                }
                long expected = 0;
                while (cursor.hasNext()) {
                    expected += 2;
                    Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                }
                Assert.assertEquals(400_000, expected);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelDriverAbandonedWhileWaitingForAFiberCancelsTheQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE abandon_test AS (SELECT x FROM long_sequence(100_000))");
            final FiberRuntime runtime = new FiberRuntime(1, 1, 2, () -> {
            });
            final QueryParallelFiberDispatcher dispatcher = new QueryParallelFiberDispatcher(engine, engine.getMessageBus(), runtime);
            final var previous = engine.getMessageBus().getQueryParallelFiberDispatcher();
            engine.getMessageBus().setQueryParallelFiberDispatcher(dispatcher);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM abandon_test WHERE x > 0")) {
                final var reservation = runtime.tryReserveFiber();
                Assert.assertNotNull(reservation);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the driver waits for the slot the reservation holds, and the consumer runs it meanwhile
                    Assert.assertTrue(cursor.hasNext());
                    runtime.beginQuiesce();
                    runtime.releaseReservedFiber(reservation, reservation.getReservationEpoch());
                    final CairoException cancelled = Assert.assertThrows(CairoException.class, () -> {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                    });
                    Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, cancelled.getInterruptionReason());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
                    runtime.drain(8);
                }
                Misc.free(dispatcher);
                engine.getMessageBus().setQueryParallelFiberDispatcher(previous);
                Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
            }
        });
    }

    @Test(timeout = 15_000)
    public void testParallelDriverControlFailureReachesOwner() throws Exception {
        runParallel(2, (engine, compiler, context) -> {
            engine.execute("create table driver_failure as (select x from long_sequence(2000))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final RuntimeException failure = new IllegalStateException("driver control failure");
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final Thread owner = Thread.currentThread();
            final CountDownLatch failed = new CountDownLatch(1);
            try (RecordCursorFactory factory = compiler.compile("select x from driver_failure where x > 5", context).getRecordCursorFactory()) {
                try {
                    ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public int getState(long millis, long fd) {
                            if (Thread.currentThread() != owner) {
                                failed.countDown();
                                throw failure;
                            }
                            try {
                                Assert.assertTrue(failed.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                            return STATE_OK;
                        }
                    });
                    Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, () -> count(factory, context)));
                } finally {
                    ((SqlExecutionContextImpl) context).with(previous);
                }
                Assert.assertEquals(1995, count(factory, context));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelDriversWaitForTheConsumer() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 200_000);
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE narrow AS (SELECT x FROM long_sequence(100_000))", context);
            engine.execute("CREATE TABLE groups AS (SELECT x, timestamp_sequence('2024-01-01', 345_600) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE groups CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(1, count(compiler, context, "SELECT * FROM table_partitions('groups') WHERE isParquet"));
            } finally {
                context.setQueryEngine(prevEngine);
            }
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            final StringSink allTypesExpected = new StringSink();
            final boolean[] headerPrinted = {false};
            scanTable(engine, context, "all_types", (rec, meta) -> {
                if (!headerPrinted[0]) {
                    CursorPrinter.println(meta, allTypesExpected);
                    headerPrinted[0] = true;
                }
                CursorPrinter.println(rec, meta, allTypesExpected);
            });
            engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            context.changePageFrameSizes(100, 100);
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT x FROM narrow", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                Assert.assertTrue(cursor.hasNext());
                awaitDriversParked(pool);
                long expected = 1;
                do {
                    Assert.assertEquals(expected++, cursor.getRecord().getLong(0));
                } while (cursor.hasNext());
                Assert.assertEquals(100_001, expected);
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
            }
            assertBatchAfterParking(pool, compiler, context, "SELECT * FROM all_types", allTypesExpected.toString(), true);
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink groupsExpected = new StringSink();
            groupsExpected.put("x\tts\n");
            for (long x = 1; x <= 300_000; x++) {
                groupsExpected.put(x).put('\t');
                appendMicros(groupsExpected, baseTs + (x - 1L) * 345_600L);
                groupsExpected.put('\n');
            }
            assertBatchAfterParking(pool, compiler, context, "SELECT x, ts FROM groups", groupsExpected.toString(), true);
            context.changePageFrameSizes(10_000, 10_000);
            final String dots = ".".repeat(2_000);
            final StringSink narrowExpected = new StringSink();
            narrowExpected.put("x\tv\n");
            for (int x = 1; x <= 100_000; x++) {
                final String s = Integer.toString(x);
                narrowExpected.put(s).put('\t').put(s).put(dots, 0, 2_000 - s.length()).put('\n');
            }
            assertBatchAfterParking(pool, compiler, context, "SELECT x, rpad(x::VARCHAR, 2_000, '.') v FROM narrow", narrowExpected.toString(), true);
        });
    }

    @Test
    public void testParallelEarlyCloseStopsDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(400_000))", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT x, v, x * 2 AS y FROM big WHERE x % 2 = 0", context).getRecordCursorFactory()) {
                for (int i = 0; i < 3; i++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int row = 1; row <= 10; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2L * row, cursor.getRecord().getLong(0));
                        }
                    }
                }
                Assert.assertEquals(200_000, count(factory, context));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelExplain() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT ts, a + 1 AS b FROM t WHERE a > 0", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        -----------------------------------------------
                        | Id | Seg | Operation      | Table | Workers |
                        -----------------------------------------------
                        |  0 | S0  | Ordered Gather |       |       1 |
                        -----------------------------------------------
                        |  1 | S1  | └─Projection   |       |       4 |
                        |* 2 | S1  |   └─Table Scan | t     |       4 |
                        -----------------------------------------------
                        
                          1 - columns: [ts, a + 1 AS b]
                          2 - filter: a > 0
                              read after filter: ts
                        
                        Note
                          - operation 0 restores scan order for the result
                          - output ordered by ts
                        """), plan);
                TestUtils.printSql(compiler, context, "EXPLAIN (FORMAT ALL) SELECT ts, a + 1 AS b FROM t WHERE a > 0", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        -----------------------------------------------
                        | Id | Seg | Operation      | Table | Workers |
                        -----------------------------------------------
                        |  0 | S0  | Ordered Gather |       |       1 |
                        -----------------------------------------------
                        |  1 | S1  | └─Projection   |       |       4 |
                        |* 2 | S1  |   └─Table Scan | t     |       4 |
                        -----------------------------------------------
                        
                          0 - output: [ts TIMESTAMP, b INT]
                          1 - columns: [ts, a + 1 AS b]
                              output: [ts TIMESTAMP, b INT]
                          2 - filter: a > 0
                              read after filter: ts
                              output: [ts TIMESTAMP, a INT]
                        
                        Note
                          - operation 0 restores scan order for the result
                          - output ordered by ts
                        """), plan);
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT * FROM t", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        -----------------------------------------------
                        | Id | Seg | Operation      | Table | Workers |
                        -----------------------------------------------
                        |  0 | S0  | Ordered Gather |       |       1 |
                        -----------------------------------------------
                        |  1 | S1  | └─Table Scan   | t     |       4 |
                        -----------------------------------------------
                        
                        Note
                          - operation 0 restores scan order for the result
                          - output ordered by ts
                        """), plan);
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT * FROM t ORDER BY a LIMIT 3", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                        ------------------------------------------------
                        | Id | Seg | Operation       | Table | Workers |
                        ------------------------------------------------
                        |  0 | S0  | Top K           |       |       1 |
                        ------------------------------------------------
                        |  1 | S1  | └─Partial Top K |       |       4 |
                        |  2 | S1  |   └─Table Scan  | t     |       4 |
                        ------------------------------------------------
                        
                          0 - keys: [a]
                              limit: 3
                        """), plan);
                Assert.assertEquals(1, count(compiler, context, "SELECT ts, a + 1 AS b FROM t WHERE a > 0"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelFailuresReleaseEverything() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            engine.execute("CREATE TABLE narrow AS (SELECT x FROM long_sequence(20_000))", context);
            context.changePageFrameSizes(100, 1_000);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT a_int, a_varchar FROM all_types WHERE test_fault()";
            try {
                TestFaultFunctionFactory.armToFailAfterCompiles(2);
                try {
                    compiler.compile(sql, context);
                    Assert.fail("expected compile failure");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected compile failure");
                }
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    TestFaultFunctionFactory.armToFailAfterInits(2);
                    try (RecordCursor ignored = factory.getCursor(context)) {
                        Assert.fail("expected init failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected init failure");
                    }
                    TestFaultFunctionFactory.disarm();
                    Assert.assertEquals(20_000, count(factory, context));
                }
                context.changePageFrameSizes(100, 100);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM narrow WHERE x <> 7_777 OR npe()", context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.assertEquals(++rowCount, cursor.getRecord().getLong(0));
                            }
                            Assert.fail("expected evaluation failure");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "unexpected filter error");
                            // the failing morsel delivers the rows before x = 7_777 first, as a serial execution does
                            Assert.assertEquals(7_776, rowCount);
                        }
                    }
                }
                engine.execute("CREATE TABLE texts AS (SELECT x, CASE WHEN x = 9_001 THEN 'abc' ELSE x::varchar END v FROM long_sequence(20_000))", context);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM texts WHERE v <= x", context).getRecordCursorFactory()) {
                    TestUtils.assertEquals("inconvertible value: `abc` [VARCHAR -> LONG]", assertCastFails(factory, context));
                }
            } finally {
                TestFaultFunctionFactory.disarm();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelGatesAtEveryPlace() throws Exception {
        // a gate has one value in an execution: it ends the rows of the input it filters, and leaves those that a RIGHT or FULL
        // join puts out for its other side
        final String[] queries = {
                "SELECT id, k + 1 v FROM a WHERE :flag ORDER BY id",
                "SELECT id FROM (SELECT id, k FROM a WHERE :flag) WHERE k > 3 AND now() > '2000-01-01' ORDER BY id",
                "SELECT id FROM a WHERE :flag AND k > 3 ORDER BY id",
                "SELECT id FROM a WHERE :flag LIMIT 10",
                "SELECT id FROM a WHERE :flag LIMIT 5, 12",
                "SELECT id FROM a WHERE :flag LIMIT -10",
                "SELECT id FROM a WHERE :flag LIMIT 0",
                "SELECT id FROM a WHERE :flag ORDER BY k, id LIMIT 7",
                "SELECT count() n FROM a WHERE :flag",
                "SELECT count() n, sum(id) s, max(k) m FROM a WHERE :flag",
                "SELECT k, count() n, sum(id) s FROM a WHERE :flag GROUP BY k ORDER BY k",
                "SELECT DISTINCT k FROM a WHERE :flag ORDER BY k",
                "SELECT ts, count() n FROM a WHERE :flag SAMPLE BY 1m ORDER BY ts",
                "SELECT id, sum(id) OVER (PARTITION BY k ORDER BY ts) s FROM a WHERE :flag ORDER BY id",
                "SELECT a.id, b.id b FROM a JOIN b ON a.k = b.k WHERE :flag ORDER BY a.id, b",
                "SELECT a.id, b.id b FROM a LEFT JOIN b ON a.k = b.k AND :flag ORDER BY a.id, b",
                "SELECT a.id, b.id b FROM a LEFT JOIN (SELECT * FROM b WHERE :flag) b ON a.k = b.k ORDER BY a.id, b",
                "SELECT a.id, b.id b FROM (SELECT * FROM a WHERE :flag) a RIGHT JOIN b ON a.k = b.k ORDER BY a.id, b",
                "SELECT a.id, b.id b FROM (SELECT * FROM a WHERE :flag) a FULL JOIN b ON a.k = b.k ORDER BY a.id, b",
                "SELECT count() n FROM (SELECT * FROM a WHERE :flag) a FULL JOIN b ON a.k = b.k",
                "SELECT a.id, b.id b, c.id c FROM a RIGHT JOIN b ON a.k = b.k JOIN c ON b.k = c.k WHERE :flag ORDER BY a.id, b, c",
                "SELECT a.id, b.id b, c.id c FROM a FULL JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k AND :flag ORDER BY a.id, b, c",
                "SELECT a.id, b.id b, c.id c FROM (SELECT * FROM a WHERE :flag) a CROSS JOIN c RIGHT JOIN b ON a.k = b.k ORDER BY a.id, b, c",
                "SELECT a.id, b.id b FROM (SELECT * FROM a WHERE :flag) a ASOF JOIN b ON (k) ORDER BY a.id",
                "SELECT id FROM a WHERE :flag UNION ALL SELECT id FROM b WHERE NOT :flag ORDER BY id"
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT x id, (x % 40)::INT k, timestamp_sequence('2024-01-01', 100_000) ts "
                        + "FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE b AS (SELECT x id, (x % 50 + 5)::INT k, timestamp_sequence('2024-01-01', 5_000_000) ts "
                        + "FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE c AS (SELECT x id, (x * 9)::INT k FROM long_sequence(4))", context);
                context.getBindVariableService().clear();
                context.getBindVariableService().setBoolean("flag", false);
                context.initNow();
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String expectedFalse = expectedParallelGates(q, false);
                    final String expectedTrue = expectedParallelGates(q, true);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (boolean flag : new boolean[]{false, true, true, false}) {
                            context.getBindVariableService().setBoolean("flag", flag);
                            TestUtils.assertEquals(sql + " [flag=" + flag + ", workers=" + workers + ']',
                                    flag ? expectedTrue : expectedFalse, printFactoryRows(factory, context));
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
                for (String table : new String[]{"a", "b", "c"}) {
                    engine.execute("DROP TABLE " + table, context);
                }
            });
        }
    }

    @Test
    public void testParallelGroupByOfLargeSetsAndManyGroups() throws Exception {
        final long[] sumByK = new long[3];
        final long[] cntByG = new long[5_000];
        final long[] maxByG = new long[5_000];
        for (long x = 1; x <= 60_000; x++) {
            final long v = x * 7L;
            sumByK[(int) (x % 3L)] += v;
            final int g = (int) (v % 5_000L);
            cntByG[g]++;
            if (v > maxByG[g]) {
                maxByG[g] = v;
            }
        }
        final StringSink q2 = new StringSink();
        q2.put("g\tc\tm\n");
        for (int g = 0; g < 5_000; g++) {
            if (cntByG[g] > 0) {
                q2.put(g).put('\t').put(cntByG[g]).put('\t').put(maxByG[g]).put('\n');
            }
        }
        final String[][] queries = {
                // three groups with large sets
                {"SELECT k, count_distinct(v) d, count() c FROM shard_sets GROUP BY k ORDER BY k",
                        "k\td\tc\n0\t20000\t20000\n1\t20000\t20000\n2\t20000\t20000\n"},
                {"SELECT k, count_distinct(v) d, sum(v) s FROM shard_sets WHERE v % 3 <> 0 GROUP BY k ORDER BY k",
                        "k\td\ts\n1\t20000\t" + sumByK[1] + "\n2\t20000\t" + sumByK[2] + "\n"},
                // many groups
                {"SELECT v % 5_000 g, count() c, max(v) m FROM shard_sets GROUP BY g ORDER BY g", q2.toString()},
                {"SELECT count() FROM (SELECT DISTINCT v % 7_777 FROM shard_sets)", "count\n1111\n"}
        };
        for (int workers : new int[]{4, 20}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE IF NOT EXISTS shard_sets AS (SELECT (x % 3)::int k, x * 7 v, timestamp_sequence('2024-01-01', 1_000_000) ts "
                        + "FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                for (String[] query : queries) {
                    assertBatchParallel(compiler, context, query[0], query[1], true);
                }
            });
        }
    }

    @Test
    public void testParallelHashBuildConsumesScanDirectly() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table t as (select x::int id, (x % 6)::int k, (x % 4)::int j, x::timestamp ts from long_sequence(200)) timestamp(ts)", context);
            engine.execute("create table u as (select x::int k, x v from long_sequence(5))", context);
            engine.execute("create table w as (select x::int j, (x * 100)::int c from long_sequence(3))", context);
            engine.execute("create table y as (select (x % 401)::int c, x::varchar e, timestamp_sequence(0, 1000000) ts from long_sequence(16000)) timestamp(ts) partition by hour", context);
            engine.execute("alter table y convert partition to parquet where ts < '1970-01-01T02'", context);
            context.changePageFrameSizes(64, 64);
            final String joins = " from t join u on t.k = u.k join w on t.j = w.j join y on w.c = y.c";
            final String sql = "select t.id, u.v, w.c, y.e" + joins;
            final StringSink fullExpected = new StringSink();
            fullExpected.put("id\tv\tc\te\n");
            long totalRows = 0;
            int minV = Integer.MAX_VALUE;
            int maxC = Integer.MIN_VALUE;
            for (int id = 1; id <= 200; id++) {
                final int k = id % 6;
                final int j = id % 4;
                if (k != 0 && j != 0) {
                    final int c = j * 100;
                    for (int yx = c; yx <= 16_000; yx += 401) {
                        fullExpected.put(id).put('\t').put(k).put('\t').put(c).put('\t').put(yx).put('\n');
                        totalRows++;
                        if (k < minV) {
                            minV = k;
                        }
                        if (c > maxC) {
                            maxC = c;
                        }
                    }
                }
            }
            final String fullExpectedStr = fullExpected.toString();
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, sink);
            final String plan = sink.toString();
            Assert.assertEquals(plan, 3, plan.lines().filter(line -> line.contains("Hash Build")).count());
            Assert.assertEquals(plan, 1, plan.lines().filter(line -> line.contains("Ordered Gather")).count());
            for (long threshold : new long[]{1, Long.MAX_VALUE}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, threshold);
                assertBatchParallel(compiler, context, sql, fullExpectedStr, false);
                assertBatchParallelLimited(compiler, context, sql + " limit 13", fullExpectedStr, 13);
                assertBatchParallelLimited(compiler, context, sql + " limit -13", fullExpectedStr, 13);
            }
            final String[][] aggs = {
                    {"select count(*)", "count\n" + totalRows + "\n"},
                    {"select count(*), min(u.v), max(w.c)", "count\tmin\tmax\n" + totalRows + '\t' + minV + '\t' + maxC + '\n'}
            };
            for (String[] agg : aggs) {
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "explain " + agg[0] + joins, sink);
                TestUtils.assertContains(sink, "Partial Group By");
                TestUtils.assertNotContains(sink, "Gather");
                Assert.assertEquals(sink.toString(), 3, sink.toString().lines().filter(line -> line.contains("Hash Build")).count());
                assertBatchParallel(compiler, context, agg[0] + joins, agg[1], true);
            }
            engine.execute("truncate table y", context);
            assertBatchParallel(compiler, context, "select count(*), min(u.v), max(w.c)" + joins, "count\tmin\tmax\n0\tnull\tnull\n", true);
        });
    }

    @Test
    public void testParallelHashBuildFeedsNoBatchesToItsOwner() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 97 = 0 THEN NULL ELSE (x % 50)::int END k, (x % 7)::int j "
                    + "FROM long_sequence(2_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT CASE WHEN x % 89 = 0 THEN NULL ELSE (x % 60)::int END k, x v, ('s' || x)::varchar s "
                    + "FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE e AS (SELECT (x % 7)::int j, x * 10 w FROM long_sequence(70))", context);
            context.changePageFrameSizes(64, 64);
            final Map<Integer, IntList> dAllByK = new HashMap<>();
            final Map<Integer, IntList> dMod3ByK = new HashMap<>();
            final Map<Integer, IntList> dSparseByK = new HashMap<>();
            final Map<Integer, Integer> dMaxVByK = new HashMap<>();
            for (int v = 1; v <= 1_000; v++) {
                final int dk = v % 89 == 0 ? Numbers.INT_NULL : v % 60;
                dAllByK.computeIfAbsent(dk, ignored -> new IntList()).add(v);
                if (v % 3 == 0) {
                    dMod3ByK.computeIfAbsent(dk, ignored -> new IntList()).add(v);
                }
                if (v % 256 < 64) {
                    dSparseByK.computeIfAbsent(dk, ignored -> new IntList()).add(v);
                }
                dMaxVByK.merge(dk, v, Math::max);
            }
            final IntList[] eByJ = new IntList[7];
            for (int j = 0; j < 7; j++) {
                eByJ[j] = new IntList();
            }
            for (int x = 1; x <= 70; x++) {
                eByJ[x % 7].add(x * 10);
            }
            final StringSink expJoin = new StringSink();
            expJoin.put("id\tv\ts\n");
            final StringSink expLeftMod3 = new StringSink();
            expLeftMod3.put("id\tv\ts\n");
            final StringSink expComputed = new StringSink();
            expComputed.put("id\ts\tw\tk\n");
            final StringSink expSparse = new StringSink();
            expSparse.put("id\tv\ts\n");
            final StringSink expThreeWay = new StringSink();
            expThreeWay.put("id\tv\tw\n");
            final StringSink expMaxGroup = new StringSink();
            expMaxGroup.put("id\tm\n");
            final StringSink expLimitJoin = new StringSink();
            expLimitJoin.put("id\tv\n");
            final StringSink expRight = new StringSink();
            expRight.put("id\tv\n");
            final StringSink expFull = new StringSink();
            expFull.put("id\tv\n");
            long joinCount = 0;
            String maxDS = null;
            final BitSet dMatched = new BitSet(1_001);
            for (int id = 1; id <= 2_000; id++) {
                final int tk = id % 97 == 0 ? Numbers.INT_NULL : id % 50;
                final int tj = id % 7;
                final IntList dm = dAllByK.get(tk);
                if (dm != null) {
                    final String tkStr = tk == Numbers.INT_NULL ? "null" : Integer.toString(tk);
                    final IntList em = eByJ[tj];
                    for (int i = 0, n = dm.size(); i < n; i++) {
                        final int dv = dm.getQuick(i);
                        final String ds = "s" + dv;
                        dMatched.set(dv);
                        expJoin.put(id).put('\t').put(dv).put('\t').put(ds).put('\n');
                        expComputed.put(id).put('\t').put(ds).put('\t').put(dv * 2L).put('\t').put(tkStr).put('\n');
                        expLimitJoin.put(id).put('\t').put(dv).put('\n');
                        expRight.put(id).put('\t').put(dv).put('\n');
                        expFull.put(id).put('\t').put(dv).put('\n');
                        joinCount++;
                        if (maxDS == null || ds.compareTo(maxDS) > 0) {
                            maxDS = ds;
                        }
                        for (int ei = 0, en = em.size(); ei < en; ei++) {
                            expThreeWay.put(id).put('\t').put(dv).put('\t').put(em.getQuick(ei)).put('\n');
                        }
                    }
                    expMaxGroup.put(id).put('\t').put(dMaxVByK.get(tk)).put('\n');
                } else {
                    expFull.put(id).put("\tnull\n");
                }
                final IntList dm3 = dMod3ByK.get(tk);
                if (dm3 != null) {
                    for (int i = 0, n = dm3.size(); i < n; i++) {
                        final int dv = dm3.getQuick(i);
                        expLeftMod3.put(id).put('\t').put(dv).put("\ts").put(dv).put('\n');
                    }
                } else {
                    expLeftMod3.put(id).put("\tnull\t\n");
                }
                final IntList dsp = dSparseByK.get(tk);
                if (dsp != null) {
                    for (int i = 0, n = dsp.size(); i < n; i++) {
                        final int dv = dsp.getQuick(i);
                        expSparse.put(id).put('\t').put(dv).put("\ts").put(dv).put('\n');
                    }
                }
            }
            for (int v = 1; v <= 1_000; v++) {
                if (!dMatched.get(v)) {
                    expRight.put("null\t").put(v).put('\n');
                    expFull.put("null\t").put(v).put('\n');
                }
            }
            // counts the batches of a build input that reach the owner of the build, which collects them itself
            final AtomicInteger ownerBatches = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    if (StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()
                            .filter(f -> f.getClassName().equals("io.questdb.griffin.batch.join.JoinBuild") && f.getMethodName().equals("complete"))
                            .isPresent())) {
                        ownerBatches.incrementAndGet();
                    }
                    super.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            });
            try {
                // the scan drivers of every build input feed the build: no build-side batch enters an exchange
                final String[][] direct = {
                        {"SELECT t.id, d.v, d.s FROM t JOIN d ON t.k = d.k", expJoin.toString()},
                        {"SELECT t.id, d.v, d.s FROM t LEFT JOIN (SELECT * FROM d WHERE v % 3 = 0) d ON t.k = d.k", expLeftMod3.toString()},
                        // the drivers compute w, so the build copies k and w and reads s from the scan's pages
                        {"SELECT t.id, d.s, d.w, d.k FROM t JOIN (SELECT k, s, v * 2 w FROM d) d ON t.k = d.k", expComputed.toString()},
                        // the filter empties three of every four morsels of d
                        {"SELECT t.id, d.v, d.s FROM t JOIN (SELECT * FROM d WHERE v % 256 < 64) d ON t.k = d.k", expSparse.toString()},
                        {"SELECT t.id, d.v, e.w FROM t JOIN d ON t.k = d.k JOIN e ON t.j = e.j", expThreeWay.toString()},
                        {"SELECT count(*), max(d.s) FROM t JOIN d ON t.k = d.k", "count\tmax\n" + joinCount + '\t' + maxDS + '\n'},
                        // the drivers that read the groups of an aggregate feed the build as those of a scan do
                        {"SELECT t.id, d.m FROM t JOIN (SELECT k, max(v) m FROM d GROUP BY k) d ON t.k = d.k", expMaxGroup.toString()},
                        // one driver puts the rows out, and the drivers take its batches
                        {"SELECT t.id, d.v FROM t JOIN (d LIMIT 1_000) d ON t.k = d.k", expLimitJoin.toString()}
                };
                for (String[] query : direct) {
                    ownerBatches.set(0);
                    assertBatchParallel(compiler, context, query[0], query[1], query[0].startsWith("SELECT count("));
                    Assert.assertEquals(query[0], 0, ownerBatches.get());
                }
                // a FULL step builds the smaller input, which is the slave when the slave's filter leaves its row count unknown
                final String[][] outer = {
                        {"SELECT t.id, d.v FROM t RIGHT JOIN d ON t.k = d.k", expRight.toString()},
                        {"SELECT t.id, d.v FROM t FULL JOIN (SELECT * FROM d WHERE v > 0) d ON t.k = d.k", expFull.toString()}
                };
                for (String[] query : outer) {
                    ownerBatches.set(0);
                    assertBatchParallelOuterJoin(compiler, context, query[0], query[1], 0);
                    Assert.assertEquals(query[0], 0, ownerBatches.get());
                }
                // the owner collects the rows that one driver puts out when the query has no other
                ownerBatches.set(0);
                assertBatchParallel(compiler, context, "SELECT /*+ parallel(1) */ t.id, d.v FROM t JOIN (d LIMIT 1_000) d ON t.k = d.k",
                        expLimitJoin.toString(), false);
                Assert.assertTrue(ownerBatches.get() > 0);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelHashBuildKeepsEveryRowWhenItsFirstMorselFinishesLast() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT (x % 5)::int k, x id FROM long_sequence(12))", context);
            // 32 morsels of 64 rows, each holding every key
            engine.execute("CREATE TABLE d AS (SELECT (x % 5)::int k, x v FROM long_sequence(2_048))", context);
            context.changePageFrameSizes(64, 64);
            final StringSink fullExpected = new StringSink();
            fullExpected.put("id\tv\n");
            for (int id = 1; id <= 12; id++) {
                final int pk = id % 5;
                for (int v = 1; v <= 2_048; v++) {
                    if (v % 5 == pk) {
                        fullExpected.put(id).put('\t').put(v).put('\n');
                    }
                }
            }
            final String fullExpectedStr = fullExpected.toString();
            final String sortedFull = sortedRows(fullExpectedStr);
            final AtomicReference<CountDownLatch> lastRowSeen = new AtomicReference<>();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            // holds the driver of the first morsel until a driver has filtered the last row of the last morsel
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final CountDownLatch latch = lastRowSeen.get();
                    if (latch != null) {
                        final long v = rec.getLong(1);
                        if (v == 1) {
                            try {
                                if (!latch.await(10, TimeUnit.SECONDS)) {
                                    isGuardFired.set(true);
                                }
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        } else if (v == 2_048) {
                            latch.countDown();
                        }
                    }
                    return true;
                }
            });
            try {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    for (String limit : new String[]{"", " LIMIT 7", " LIMIT -7"}) {
                        // Pin p as probe side so the engine hashes d as the parallel build side.
                        final String sql = "SELECT /*+ leading(p d) */ p.id, d.v FROM (SELECT * FROM p WHERE id > 0) p JOIN (SELECT * FROM d WHERE test_latched_counter()) d ON p.k = d.k" + limit;
                        final StringSink actual = new StringSink();
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                            TestUtils.assertContains(actual, "Hash Build");
                            actual.clear();
                            lastRowSeen.set(new CountDownLatch(1));
                            TestUtils.printSql(compiler, context, sql, actual);
                        } finally {
                            lastRowSeen.set(null);
                            context.setQueryEngine(previousEngine);
                        }
                        Assert.assertFalse(sql, isGuardFired.get());
                        if (limit.isEmpty()) {
                            TestUtils.assertEquals(sql, sortedFull, sortedRows(actual));
                        } else {
                            assertLimitedRowsSubset(sql, fullExpectedStr, 7, actual);
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                compiler.setFullFatJoins(false);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelHashCountEmitsNoRows() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 40)::int END k FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 30)::int END k, x v FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE none (k INT, v LONG)", context);
            final Map<Integer, Long> pCount = new HashMap<>();
            for (int x = 1; x <= 5_000; x++) {
                pCount.merge(x % 11 == 0 ? Numbers.INT_NULL : x % 40, 1L, Long::sum);
            }
            final Map<Integer, Long> dAllCount = new HashMap<>();
            final Map<Integer, Long> dEvenCount = new HashMap<>();
            final Map<Integer, Long> dGtKCount = new HashMap<>();
            final Map<Integer, Long> dGt5Count = new HashMap<>();
            for (int x = 1; x <= 3_000; x++) {
                final int dk = x % 13 == 0 ? Numbers.INT_NULL : x % 30;
                dAllCount.merge(dk, 1L, Long::sum);
                if (x % 2 == 0) {
                    dEvenCount.merge(dk, 1L, Long::sum);
                }
                if (dk != Numbers.INT_NULL && x > dk) {
                    dGtKCount.merge(dk, 1L, Long::sum);
                }
                if (x > 5) {
                    dGt5Count.merge(dk, 1L, Long::sum);
                }
            }
            context.changePageFrameSizes(256, 256);
            try {
                final String[] builds = {"d", "none", "(SELECT * FROM d WHERE v % 2 = 0)"};
                for (String kind : new String[]{"JOIN", "LEFT JOIN"}) {
                    final boolean isLeft = "LEFT JOIN".equals(kind);
                    for (int b = 0; b < builds.length; b++) {
                        final String build = builds[b];
                        final Map<Integer, Long> bMap = b == 0 ? dAllCount : b == 1 ? Collections.emptyMap() : dEvenCount;
                        long expectedCount = 0;
                        for (Map.Entry<Integer, Long> e : pCount.entrySet()) {
                            final long matches = bMap.getOrDefault(e.getKey(), 0L);
                            expectedCount += e.getValue() * (isLeft ? Math.max(1L, matches) : matches);
                        }
                        final String sql = "SELECT count(*) FROM p " + kind + " " + build + " b ON p.k = b.k";
                        final StringSink plan = new StringSink();
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                        TestUtils.assertContains(plan, "counts matches per key");
                        assertBatchParallel(compiler, context, sql, "count\n" + expectedCount + "\n", true);
                    }
                }
                // a residual or a later filter reads the joined rows, so the probe joins them
                long expectedResidual = 0;
                long expectedFilteredLeft = 0;
                for (Map.Entry<Integer, Long> e : pCount.entrySet()) {
                    final int pk = e.getKey();
                    final long pc = e.getValue();
                    expectedResidual += pc * dGtKCount.getOrDefault(pk, 0L);
                    final long totalMatches = dAllCount.getOrDefault(pk, 0L);
                    expectedFilteredLeft += totalMatches == 0 ? pc : pc * dGt5Count.getOrDefault(pk, 0L);
                }
                assertBatchParallel(compiler, context, "SELECT count(*) FROM p JOIN d ON p.k = d.k AND d.v > p.k",
                        "count\n" + expectedResidual + "\n", true);
                assertBatchParallel(compiler, context, "SELECT count(*) FROM p LEFT JOIN d ON p.k = d.k WHERE d.v IS NULL OR d.v > 5",
                        "count\n" + expectedFilteredLeft + "\n", true);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
            // one batch of 2,048 probe rows, each matching 2,048 build rows
            engine.execute("CREATE TABLE p1 AS (SELECT 1 k FROM long_sequence(2_048))", context);
            engine.execute("CREATE TABLE d1 AS (SELECT 1 k, x v FROM long_sequence(2_048))", context);
            context.changePageFrameSizes(2_048, 2_048);
            final AtomicInteger probeCalls = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    if (StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()
                            .filter(f -> f.getClassName().equals("io.questdb.griffin.batch.join.JoinProbe") && f.getMethodName().equals("execute"))
                            .isPresent())) {
                        probeCalls.incrementAndGet();
                    }
                    super.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            });
            try {
                final String expectedCountMax = "count\tmax\n4194304\t2048\n";
                final String expectedCountOnly = "count\n4194304\n";
                // Verify fused JoinProbe -> GroupDriver::push produces exact results too.
                assertBatchParallel(compiler, context, "SELECT count(*), max(d1.v) FROM p1 JOIN d1 ON p1.k = d1.k", expectedCountMax, true);
                // Decline stage-run fusion so JoinProbe.execute() handles both probes directly.
                engine.getBatchTestHooks().setStageRunsDeclined(true);
                // the counting probe takes its input batch in one call, which emits no row
                probeCalls.set(0);
                assertBatchParallel(compiler, context, "SELECT count(*) FROM p1 JOIN d1 ON p1.k = d1.k", expectedCountOnly, true);
                final int countingCalls = probeCalls.get();
                Assert.assertTrue(countingCalls > 0);
                // a probe that joins the same input batch emits its 4,194,304 rows in batches of 2,048, a call each
                probeCalls.set(0);
                assertBatchParallel(compiler, context, "SELECT count(*), max(d1.v) FROM p1 JOIN d1 ON p1.k = d1.k", expectedCountMax, true);
                Assert.assertEquals(2_048L * countingCalls, probeCalls.get());
            } finally {
                engine.getBatchTestHooks().setStageRunsDeclined(false);
                ((SqlExecutionContextImpl) context).with(previous);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelHashCountUsesDuplicateCounts() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table p as (select 1::int k from long_sequence(65536))", context);
            engine.execute("create table d as (select 1::int k from long_sequence(65536))", context);
            context.changePageFrameSizes(128, 128);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "select count(*) n from p join d on p.k = d.k";
            final StringSink result = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, result);
            TestUtils.assertContains(result, "counts matches per key");
            TestUtils.assertNotContains(result, "Gather");
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1L << 32, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                engine.execute("truncate table d", context);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(0, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
            engine.execute("truncate table p", context);
            engine.execute("insert into p values (null), (null), (1), (2)", context);
            engine.execute("insert into d values (null), (null), (1), (1), (1), (9)", context);
            TestUtils.printSql(compiler, context, sql, result);
            TestUtils.assertEquals("n\n7\n", result);
        });
    }

    @Test
    public void testParallelHashJoinEmitsUnmatchedBuildRowsInDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8_192);
        runParallel(4, (engine, compiler, context) -> {
            // 300,000 build rows make three ranges for the scan for unmatched rows
            engine.execute("CREATE TABLE big AS (SELECT CASE WHEN x % 1_001 = 0 THEN NULL ELSE (x % 50_000)::int END k, x w, "
                    + "rnd_symbol('x', 'y', NULL) s FROM long_sequence(300_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, CASE WHEN x % 997 = 0 THEN NULL ELSE (x * 7)::int END k, "
                    + "timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] bigS = new String[300_001];
            final int[] idx = {1};
            scanTable(engine, context, "big", (rec, meta) -> {
                final CharSequence sym = rec.getSymA(2);
                bigS[idx[0]++] = sym == null ? "" : sym.toString();
            });
            final Map<Integer, IntList> pByK = new HashMap<>();
            for (int id = 1; id <= 20_000; id++) {
                final int pk = id % 997 == 0 ? Numbers.INT_NULL : id * 7;
                pByK.computeIfAbsent(pk, ignored -> new IntList()).add(id);
            }
            final StringSink expRight = new StringSink();
            expRight.put("id\tw\n");
            final StringSink expFull = new StringSink();
            expFull.put("id\tw\n");
            final StringSink expSmaller = new StringSink();
            expSmaller.put("w\tid\n");
            final StringSink expRightMod5 = new StringSink();
            expRightMod5.put("id\tw\n");
            final StringSink expRightUnmatched = new StringSink();
            expRightUnmatched.put("id\tw\n");
            final BitSet pMatchedFull = new BitSet(20_001);
            final BitSet pMatchedSmaller = new BitSet(20_001);
            long rightRowCount = 0;
            final List<long[]> topRows = new ArrayList<>();
            for (int w = 1; w <= 300_000; w++) {
                final int bk = w % 1_001 == 0 ? Numbers.INT_NULL : w % 50_000;
                final IntList pIds = pByK.get(bk);
                if (pIds != null) {
                    for (int i = 0, n = pIds.size(); i < n; i++) {
                        final int pid = pIds.getQuick(i);
                        expRight.put(pid).put('\t').put(w).put('\n');
                        rightRowCount++;
                        expSmaller.put(w).put('\t').put(pid).put('\n');
                        pMatchedSmaller.set(pid);
                        if (w % 5 == 0) {
                            expRightMod5.put(pid).put('\t').put(w).put('\n');
                        }
                        if (w > 299_950) {
                            topRows.add(new long[]{pid, w});
                        }
                        if (w % 3 != 0) {
                            expFull.put(pid).put('\t').put(w).put('\n');
                            pMatchedFull.set(pid);
                        }
                    }
                    if (w % 3 == 0) {
                        expFull.put("null\t").put(w).put('\n');
                    }
                } else {
                    expRight.put("null\t").put(w).put('\n');
                    rightRowCount++;
                    expRightUnmatched.put("null\t").put(w).put('\n');
                    expFull.put("null\t").put(w).put('\n');
                    expSmaller.put(w).put("\tnull\n");
                    if (w % 5 == 0) {
                        expRightMod5.put("null\t").put(w).put('\n');
                    }
                    if (w > 299_950) {
                        topRows.add(new long[]{Numbers.LONG_NULL, w});
                    }
                }
            }
            for (int id = 1; id <= 20_000; id++) {
                if (!pMatchedFull.get(id)) {
                    expFull.put(id).put("\tnull\n");
                }
                if (!pMatchedSmaller.get(id)) {
                    expSmaller.put("null\t").put(id).put('\n');
                }
            }
            topRows.sort((a, b) -> Long.compare(b[1], a[1]));
            final StringSink expTop20 = new StringSink();
            expTop20.put("id\tw\ts\n");
            for (int i = 0; i < 20; i++) {
                final long[] r = topRows.get(i);
                expTop20.put(r[0] == Numbers.LONG_NULL ? "null" : Long.toString(r[0])).put('\t')
                        .put(r[1]).put('\t').put(bigS[(int) r[1]]).put('\n');
            }
            final String right = "SELECT p.id, big.w FROM p RIGHT JOIN big ON p.k = big.k";
            // both FULL steps build the smaller p when they execute, the first its master and the second its slave, so
            // their unmatched rows have no w
            final String full = "SELECT p.id, big.w FROM p FULL JOIN big ON p.k = big.k AND big.w % 3 <> 0";
            final String smaller = "SELECT big.w, p.id FROM big FULL JOIN p ON p.k = big.k";
            assertBatchParallelOuterJoin(compiler, context, right, expRight.toString(), 0);
            assertBatchParallelOuterJoin(compiler, context, full, expFull.toString(), 1);
            assertBatchParallelOuterJoin(compiler, context, smaller, expSmaller.toString(), 0);
            assertBatchParallelOuterJoin(compiler, context, "SELECT p.id, big.w FROM p RIGHT JOIN big ON p.k = big.k WHERE big.w % 5 = 0",
                    expRightMod5.toString(), 0);
            // a sort over the join reads the symbol tables of both drivers' outputs
            // note: top 20 by big.w DESC have distinct w (since for w > 299_980, w % 1001 != 0 and w % 50000 in 49981..49999, 0 — check ties)
            assertBatchParallel(compiler, context, "SELECT p.id, big.w, big.s FROM p RIGHT JOIN big ON p.k = big.k ORDER BY big.w DESC LIMIT 20",
                    expTop20.toString(), true);
            assertPlanLine(compiler, context, right, "Hash Right Join", 4);
            assertPlanLine(compiler, context, smaller, "Hash Full Join", 4);
            // a filter over the unmatched rows runs on the drivers that emit them: the query's thread waits for a worker once
            final Thread owner = Thread.currentThread();
            final CountDownLatch workerRun = new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                private boolean hasWaited;

                @Override
                public boolean onGet(Record rec, int count) {
                    if (Thread.currentThread() != owner) {
                        workerRun.countDown();
                    } else if (!hasWaited) {
                        hasWaited = true;
                        try {
                            workerRun.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    return true;
                }
            });
            try {
                assertBatchParallelOuterJoin(compiler, context, right + " WHERE CASE WHEN p.id IS NULL THEN test_latched_counter() ELSE false END",
                        expRightUnmatched.toString(), 0);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertEquals("no worker emitted unmatched build rows", 0, workerRun.getCount());
            // a cancellation while the drivers emit unmatched rows ends the query, and the factory runs again
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);
            try (RecordCursorFactory factory = compiler.compile(right, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            if (cursor.getRecord().getLong(0) == Numbers.LONG_NULL) {
                                breaker.cancel();
                            }
                        }
                    });
                    Assert.assertTrue(e.isInterruption());
                }
                Assert.assertNull(context.getMemoryTracker());
                breaker.reset();
                Assert.assertEquals(rightRowCount, count(factory, context));
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelHashJoinEmptyAndSingleRowInputs() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 10)::int k FROM long_sequence(50_000))", context);
            engine.execute("CREATE TABLE one AS (SELECT 3::int k, 30L w FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE none (k INT, w LONG)", context);
            final StringSink innerOne = new StringSink();
            innerOne.put("id\tw\n");
            final StringSink leftOne = new StringSink();
            leftOne.put("id\tw\n");
            final StringSink leftNone = new StringSink();
            leftNone.put("id\tw\n");
            for (int id = 1; id <= 50_000; id++) {
                leftNone.put(id).put("\tnull\n");
                if (id % 10 == 3) {
                    innerOne.put(id).put("\t30\n");
                    leftOne.put(id).put("\t30\n");
                } else {
                    leftOne.put(id).put("\tnull\n");
                }
            }
            final String empty = "id\tw\n";
            assertBatchParallel(compiler, context, "SELECT t.id, b.w FROM t JOIN one b ON t.k = b.k", innerOne.toString(), false);
            assertBatchParallel(compiler, context, "SELECT t.id, b.w FROM t LEFT JOIN one b ON t.k = b.k", leftOne.toString(), false);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM t RIGHT JOIN one b ON t.k = b.k", innerOne.toString(), 0);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM t FULL JOIN one b ON t.k = b.k", leftOne.toString(), 0);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM (SELECT * FROM t WHERE id < 0) t RIGHT JOIN one b ON t.k = b.k",
                    "id\tw\nnull\t30\n", 0);
            assertBatchParallel(compiler, context, "SELECT t.id, b.w FROM t JOIN none b ON t.k = b.k", empty, false);
            assertBatchParallel(compiler, context, "SELECT t.id, b.w FROM t LEFT JOIN none b ON t.k = b.k", leftNone.toString(), false);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM t RIGHT JOIN none b ON t.k = b.k", empty, 0);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM t FULL JOIN none b ON t.k = b.k", leftNone.toString(), 0);
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, b.w FROM (SELECT * FROM t WHERE id < 0) t RIGHT JOIN none b ON t.k = b.k",
                    empty, 0);
        });
    }

    @Test
    public void testParallelHashJoinExplain() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::int id, (x % 100)::int k, x::timestamp ts FROM long_sequence(50_000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 2)::int v, x::int k FROM long_sequence(300))", context);
            final StringSink expected = new StringSink();
            expected.put("id\tv\n");
            for (int x = 1; x < 100; x++) {
                expected.put(x).put('\t').put(x * 2).put('\n');
            }
            for (int x = 100; x <= 300; x++) {
                expected.put("null\t").put(x * 2).put('\n');
            }
            assertBatchParallelOuterJoin(compiler, context, "SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k AND t.id < u.v",
                    expected.toString(), 0);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k AND t.id < u.v", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + EXPLAIN_RIGHT_JOIN), plan);
                plan.clear();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT x.k, u.v FROM (SELECT k, max(id) m FROM t GROUP BY k) x LEFT JOIN u ON x.k = u.k", plan);
                TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + EXPLAIN_RELAYED_JOIN), plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelHashJoinKeysOfEveryType() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(3_000, "HOUR"), context);
            engine.execute("CREATE TABLE b AS (SELECT * FROM all_types WHERE a_int % 3 = 0)", context);
            final String[] columns = {
                    "a_char", "a_int", "a_ipv4", "a_long", "a_date", "a_double", "a_geoint", "a_decimal8", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                    "a_string", "a_varchar", "a_symbol", "ts"
            };
            final int n = 3_000;
            final int numCols = columns.length;
            final Object nullKey = new Object();
            final String[] tsText = new String[n];
            final String[] longText = new String[n];
            final long[] longVal = new long[n];
            final int[] intVal = new int[n];
            final String[][] colPrint = new String[numCols][n];
            final Object[][] colKey = new Object[numCols][n];
            final int[] colMetaIdx = new int[numCols];
            final int[] colTypes = new int[numCols];
            final int[] rowIdx = {0};
            final StringSink cell = new StringSink();
            scanTable(engine, context, "all_types", (rec, meta) -> {
                final int r = rowIdx[0]++;
                if (r == 0) {
                    for (int c = 0; c < numCols; c++) {
                        colMetaIdx[c] = meta.getColumnIndex(columns[c]);
                        colTypes[c] = meta.getColumnType(colMetaIdx[c]);
                    }
                }
                final int tsIdx = meta.getColumnIndex("ts");
                cell.clear();
                CursorPrinter.printColumn(rec, meta, tsIdx, cell);
                tsText[r] = cell.toString();
                final int lIdx = meta.getColumnIndex("a_long");
                longVal[r] = rec.getLong(lIdx);
                longText[r] = longVal[r] == Numbers.LONG_NULL ? "null" : Long.toString(longVal[r]);
                intVal[r] = rec.getInt(meta.getColumnIndex("a_int"));
                for (int c = 0; c < numCols; c++) {
                    final int idx = colMetaIdx[c];
                    cell.clear();
                    CursorPrinter.printColumn(rec, meta, idx, cell);
                    final String printed = cell.toString();
                    colPrint[c][r] = printed;
                    colKey[c][r] = switch (ColumnType.tagOf(colTypes[c])) {
                        case ColumnType.CHAR -> (int) rec.getChar(idx);
                        case ColumnType.INT -> rec.getInt(idx);
                        case ColumnType.IPv4 -> rec.getIPv4(idx);
                        case ColumnType.GEOINT -> rec.getGeoInt(idx);
                        case ColumnType.LONG -> rec.getLong(idx);
                        case ColumnType.DATE -> rec.getDate(idx);
                        case ColumnType.TIMESTAMP -> rec.getTimestamp(idx);
                        case ColumnType.DOUBLE -> {
                            final double d = rec.getDouble(idx);
                            yield Double.isNaN(d) ? Double.NaN : (d == 0.0 ? 0.0 : d);
                        }
                        case ColumnType.STRING -> {
                            final CharSequence s = rec.getStrA(idx);
                            yield s == null ? nullKey : s.toString();
                        }
                        case ColumnType.VARCHAR -> {
                            final Utf8Sequence v = rec.getVarcharA(idx);
                            yield v == null ? nullKey : v.toString();
                        }
                        case ColumnType.SYMBOL -> {
                            final CharSequence s = rec.getSymA(idx);
                            yield s == null ? nullKey : s.toString();
                        }
                        default -> printed;
                    };
                }
            });
            final IntList bRows = new IntList();
            for (int r = 0; r < n; r++) {
                if (intVal[r] != Numbers.INT_NULL && intVal[r] % 3 == 0) {
                    bRows.add(r);
                }
            }
            for (int c = 0; c < numCols; c++) {
                final String column = columns[c];
                final String on = " ON a." + column + " = b." + column;
                final Map<Object, IntList> bByKey = new HashMap<>();
                for (int i = 0, bn = bRows.size(); i < bn; i++) {
                    final int br = bRows.getQuick(i);
                    bByKey.computeIfAbsent(colKey[c][br], ignored -> new IntList()).add(br);
                }
                final String nullPrinted = switch (ColumnType.tagOf(colTypes[c])) {
                    case ColumnType.INT, ColumnType.LONG, ColumnType.DOUBLE -> "null";
                    default -> "";
                };
                final StringSink expJoin = new StringSink();
                expJoin.put("ts\tts1\n");
                final StringSink expLeft = new StringSink();
                expLeft.put("ts\tts1\t").put("ts".equals(column) ? "ts2" : column).put('\n');
                final StringSink expRight = new StringSink();
                expRight.put("a_long\tts\n");
                final StringSink expFull = new StringSink();
                expFull.put("a_long\tts\n");
                final BitSet bMatchedRight = new BitSet(n);
                final BitSet bMatchedFull = new BitSet(n);
                for (int ar = 0; ar < n; ar++) {
                    final IntList matches = bByKey.get(colKey[c][ar]);
                    boolean leftMatched = false;
                    boolean fullMatched = false;
                    if (matches != null) {
                        for (int i = 0, mn = matches.size(); i < mn; i++) {
                            final int br = matches.getQuick(i);
                            expJoin.put(tsText[ar]).put('\t').put(tsText[br]).put('\n');
                            expRight.put(longText[ar]).put('\t').put(tsText[br]).put('\n');
                            bMatchedRight.set(br);
                            if (longVal[br] != Numbers.LONG_NULL && longVal[br] % 2 == 0) {
                                expLeft.put(tsText[ar]).put('\t').put(tsText[br]).put('\t').put(colPrint[c][br]).put('\n');
                                leftMatched = true;
                            }
                            if (intVal[ar] != Numbers.INT_NULL && intVal[br] != Numbers.INT_NULL && intVal[ar] < intVal[br]) {
                                expFull.put(longText[ar]).put('\t').put(tsText[br]).put('\n');
                                bMatchedFull.set(br);
                                fullMatched = true;
                            }
                        }
                    }
                    if (!leftMatched) {
                        expLeft.put(tsText[ar]).put("\t\t").put(nullPrinted).put('\n');
                    }
                    if (!fullMatched) {
                        expFull.put(longText[ar]).put("\t\n");
                    }
                }
                for (int i = 0, bn = bRows.size(); i < bn; i++) {
                    final int br = bRows.getQuick(i);
                    if (!bMatchedRight.get(br)) {
                        expRight.put("null\t").put(tsText[br]).put('\n');
                    }
                    if (!bMatchedFull.get(br)) {
                        expFull.put("null\t").put(tsText[br]).put('\n');
                    }
                }
                assertBatchParallel(compiler, context, "SELECT a.ts, b.ts FROM all_types a JOIN b" + on, expJoin.toString(), false);
                assertBatchParallel(compiler, context, "SELECT a.ts, b.ts, b." + column + " FROM all_types a LEFT JOIN b" + on
                        + " AND b.a_long % 2 = 0", expLeft.toString(), false);
                assertBatchParallelOuterJoin(compiler, context, "SELECT a.a_long, b.ts FROM all_types a RIGHT JOIN b" + on,
                        expRight.toString(), 0);
                assertBatchParallelOuterJoin(compiler, context, "SELECT a.a_long, b.ts FROM all_types a FULL JOIN b" + on
                        + " AND a.a_int < b.a_int", expFull.toString(), 0);
            }
            // multi-column join 1: a_int(1), a_symbol(18), a_long256(15), a_varchar(17)
            final Map<List<Object>, IntList> bMulti1 = new HashMap<>();
            for (int i = 0, bn = bRows.size(); i < bn; i++) {
                final int br = bRows.getQuick(i);
                bMulti1.computeIfAbsent(List.of(colKey[1][br], colKey[18][br], colKey[15][br], colKey[17][br]), ignored -> new IntList()).add(br);
            }
            final StringSink expMulti1 = new StringSink();
            expMulti1.put("ts\tts1\n");
            for (int ar = 0; ar < n; ar++) {
                final IntList matches = bMulti1.get(List.of(colKey[1][ar], colKey[18][ar], colKey[15][ar], colKey[17][ar]));
                if (matches != null) {
                    for (int i = 0, mn = matches.size(); i < mn; i++) {
                        expMulti1.put(tsText[ar]).put('\t').put(tsText[matches.getQuick(i)]).put('\n');
                    }
                }
            }
            assertBatchParallel(compiler, context, "SELECT a.ts, b.ts FROM all_types a JOIN b "
                            + "ON a.a_int = b.a_int AND a.a_symbol = b.a_symbol AND a.a_long256 = b.a_long256 AND a.a_varchar = b.a_varchar",
                    expMulti1.toString(), false);
            // multi-column join 2: a_uuid(13), a_decimal256(12)
            final Map<List<Object>, IntList> bMulti2 = new HashMap<>();
            for (int i = 0, bn = bRows.size(); i < bn; i++) {
                final int br = bRows.getQuick(i);
                bMulti2.computeIfAbsent(List.of(colKey[13][br], colKey[12][br]), ignored -> new IntList()).add(br);
            }
            final StringSink expMulti2 = new StringSink();
            expMulti2.put("a_long\tts\n");
            final BitSet bMatchedMulti2 = new BitSet(n);
            for (int ar = 0; ar < n; ar++) {
                final IntList matches = bMulti2.get(List.of(colKey[13][ar], colKey[12][ar]));
                if (matches != null) {
                    for (int i = 0, mn = matches.size(); i < mn; i++) {
                        final int br = matches.getQuick(i);
                        expMulti2.put(longText[ar]).put('\t').put(tsText[br]).put('\n');
                        bMatchedMulti2.set(br);
                    }
                }
            }
            for (int i = 0, bn = bRows.size(); i < bn; i++) {
                final int br = bRows.getQuick(i);
                if (!bMatchedMulti2.get(br)) {
                    expMulti2.put("null\t").put(tsText[br]).put('\n');
                }
            }
            assertBatchParallelOuterJoin(compiler, context, "SELECT a.a_long, b.ts FROM all_types a RIGHT JOIN b "
                    + "ON a.a_uuid = b.a_uuid AND a.a_decimal256 = b.a_decimal256", expMulti2.toString(), 0);
        });
    }

    @Test
    public void testParallelHashJoinProbesEveryKindInDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 97 = 0 THEN NULL ELSE (x % 3_000)::int END k, "
                    + "rnd_symbol('a', 'b', 'c') s, ('v' || (x % 500))::varchar v, timestamp_sequence('2024-01-01', 10_000_000) ts "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT CASE WHEN x % 89 = 0 THEN NULL ELSE (x % 2_500)::int END k, x * 3 w, "
                    + "rnd_symbol('a', 'b', 'c') s, ('v' || (x % 700))::varchar v FROM long_sequence(4_000))", context);
            final String[] tS = new String[100_001];
            final int[] tIdx = {1};
            scanTable(engine, context, "t", (rec, meta) -> tS[tIdx[0]++] = rec.getSymA(2).toString());
            final String[] uS = new String[4_001];
            final int[] uIdx = {1};
            scanTable(engine, context, "u", (rec, meta) -> uS[uIdx[0]++] = rec.getSymA(2).toString());
            final Map<Integer, IntList> uByK = new HashMap<>();
            final Map<Integer, IntList> uByKNoB = new HashMap<>();
            final Map<Integer, IntList> uByKGt6 = new HashMap<>();
            final IntList[] uByV = new IntList[700];
            for (int i = 0; i < 700; i++) {
                uByV[i] = new IntList();
            }
            for (int x = 1; x <= 4_000; x++) {
                final int uk = x % 89 == 0 ? Numbers.INT_NULL : x % 2_500;
                uByK.computeIfAbsent(uk, ignored -> new IntList()).add(x);
                if (!"b".equals(uS[x])) {
                    uByKNoB.computeIfAbsent(uk, ignored -> new IntList()).add(x);
                }
                if (x * 3L > 6) {
                    uByKGt6.computeIfAbsent(uk, ignored -> new IntList()).add(x);
                }
                uByV[x % 700].add(x);
            }
            final StringSink exp0 = new StringSink();
            exp0.put("id\tw\n");
            final StringSink exp1 = new StringSink();
            exp1.put("id\tw\ts\n");
            final StringSink exp2 = new StringSink();
            exp2.put("id\tw\n");
            final StringSink exp3 = new StringSink();
            exp3.put("id\tw\n");
            final StringSink exp4 = new StringSink();
            exp4.put("id\tw\tw1\n");
            final StringSink exp6 = new StringSink();
            exp6.put("id\tw\n");
            final TreeMap<Integer, Long> tCountByK = new TreeMap<>();
            for (int id = 1; id <= 100_000; id++) {
                final int tk = id % 97 == 0 ? Numbers.INT_NULL : id % 3_000;
                tCountByK.merge(tk, 1L, Long::sum);
                final int tvMod = id % 500;
                final IntList um = uByK.get(tk);
                if (um != null) {
                    final IntList u2m = uByV[tvMod];
                    for (int i = 0, n = um.size(); i < n; i++) {
                        final int ux = um.getQuick(i);
                        final long uw = ux * 3L;
                        exp0.put(id).put('\t').put(uw).put('\n');
                        if (tS[id].equals(uS[ux])) {
                            exp2.put(id).put('\t').put(uw).put('\n');
                        }
                        if (u2m.size() == 0) {
                            exp4.put(id).put('\t').put(uw).put("\tnull\n");
                        } else {
                            for (int j = 0, m = u2m.size(); j < m; j++) {
                                final long u2w = u2m.getQuick(j) * 3L;
                                if (u2w % 2 == 0) {
                                    exp4.put(id).put('\t').put(uw).put('\t').put(u2w).put('\n');
                                }
                            }
                        }
                    }
                }
                final IntList umNoB = uByKNoB.get(tk);
                if (umNoB != null) {
                    for (int i = 0, n = umNoB.size(); i < n; i++) {
                        final int ux = umNoB.getQuick(i);
                        exp1.put(id).put('\t').put(ux * 3L).put('\t').put(uS[ux]).put('\n');
                    }
                } else {
                    exp1.put(id).put("\tnull\t\n");
                }
                final IntList uvm = uByV[tvMod];
                boolean matched3 = false;
                final long idMod1000 = id % 1_000;
                for (int i = 0, n = uvm.size(); i < n; i++) {
                    final long uw = uvm.getQuick(i) * 3L;
                    if (uw > idMod1000) {
                        exp3.put(id).put('\t').put(uw).put('\n');
                        matched3 = true;
                    }
                }
                if (!matched3) {
                    exp3.put(id).put("\tnull\n");
                }
                if (id % 2 == 0) {
                    final IntList umGt6 = uByKGt6.get(tk);
                    if (umGt6 != null) {
                        for (int i = 0, n = umGt6.size(); i < n; i++) {
                            exp6.put(id).put('\t').put(umGt6.getQuick(i) * 3L).put('\n');
                        }
                    }
                }
            }
            final StringSink exp5 = new StringSink();
            exp5.put("k\tc\tw\n");
            for (Map.Entry<Integer, Long> entry : tCountByK.entrySet()) {
                final int k = entry.getKey();
                final IntList um = uByK.get(k);
                if (um != null) {
                    final String kStr = k == Numbers.INT_NULL ? "null" : Integer.toString(k);
                    final long tc = entry.getValue();
                    for (int i = 0, n = um.size(); i < n; i++) {
                        exp5.put(kStr).put('\t').put(tc).put('\t').put(um.getQuick(i) * 3L).put('\n');
                    }
                }
            }
            final String[][] ordered = {
                    {"SELECT t.id, u.w FROM t JOIN u ON t.k = u.k", exp0.toString()},
                    {"SELECT t.id, u.w, u.s FROM t LEFT JOIN u ON t.k = u.k AND u.s <> 'b'", exp1.toString()},
                    {"SELECT t.id, u.w FROM t JOIN u ON t.k = u.k AND t.s = u.s", exp2.toString()},
                    {"SELECT t.id, u.w FROM t LEFT JOIN u ON t.v = u.v AND u.w > t.id % 1_000", exp3.toString()},
                    {"SELECT t.id, u.w, u2.w FROM t JOIN u ON t.k = u.k LEFT JOIN u u2 ON t.v = u2.v WHERE u2.w % 2 = 0 OR u2.w IS NULL", exp4.toString()},
                    // a probing input that is no table scan, and an INNER step that builds the smaller input at execution
                    {"SELECT x.k, x.c, u.w FROM (SELECT k, count() c FROM t GROUP BY k) x JOIN u ON x.k = u.k ORDER BY x.k, u.w", exp5.toString()},
                    {"SELECT a.id, b.w FROM (SELECT * FROM t WHERE id % 2 = 0) a JOIN (SELECT * FROM u WHERE w > 6) b ON a.k = b.k", exp6.toString()}
            };
            for (String[] query : ordered) {
                assertBatchParallel(compiler, context, query[0], query[1], query[0].contains("ORDER BY"));
                assertPlanLine(compiler, context, query[0], "Join", 4);
            }
            // the drivers run the probe and the projection above it together
            final ProbeWitness witness = new ProbeWitness(engine, "io.questdb.griffin.batch.expr.NativeRun", "execute");
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(witness);
            try {
                assertBatchParallel(compiler, context, ordered[1][0], ordered[1][1], false);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
            }
            Assert.assertTrue("no worker probed", witness.hasWorkerRun());
        });
    }

    @Test
    public void testParallelHashJoinReadsOnlyMatchedWideBuildValues() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            final String payload = "z".repeat(2048);
            engine.execute("create table p as (select case when x % 12000 = 0 then 7 else -1 end::int k from long_sequence(24000))", context);
            engine.execute("create table d as (select (x % 1000)::int k, x id, '" + payload
                    + "'::varchar payload from long_sequence(12000))", context);
            context.changePageFrameSizes(512, 512);
            final String sql = "select d.id, d.payload from p join d on p.k = d.k";
            final StringSink expected = new StringSink();
            expected.put("id\tpayload\n");
            for (int repeat = 0; repeat < 2; repeat++) {
                for (int id = 7; id <= 12_000; id += 1_000) {
                    expected.put(id).put('\t').put(payload).put('\n');
                }
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "d", "payload", 5L << 20, 4));
            try {
                assertBatchParallel(compiler, context, sql, expected.toString(), false);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testParallelHashJoinStreamsProbeInOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table t as (select x::timestamp ts, (x % 13)::int k from long_sequence(40000)) timestamp(ts)", context);
            engine.execute("create table d as (select ((x - 1) % 13)::int k, x w from long_sequence(39))", context);
            context.changePageFrameSizes(32, 32);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "select t.ts, d.w from t join d on t.k = d.k";
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, sink);
            final String plan = sink.toString();
            Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith("4 |")));
            final StringSink fullRows = new StringSink();
            fullRows.put("ts\tw\n");
            for (long x = 1; x <= 40_000; x++) {
                final int k = (int) (x % 13);
                for (int m = 0; m < 3; m++) {
                    appendMicros(fullRows, x);
                    fullRows.put('\t').put(k + 1 + m * 13).put('\n');
                }
            }
            final String fullRowsStr = fullRows.toString();
            final String[] limits = {" limit 37", " limit -2", " limit -41,-4", ""};
            final int[] loIdx = {0, 119_998, 119_959, 0};
            final int[] hiIdx = {37, 120_000, 119_996, 120_000};
            for (int i = 0; i < limits.length; i++) {
                final String limit = limits[i];
                if (limit.isEmpty()) {
                    assertBatchParallel(compiler, context, sql, fullRowsStr, false);
                } else {
                    assertBatchParallelLimited(compiler, context, sql + limit, fullRowsStr, hiIdx[i] - loIdx[i]);
                }
                // the matches of a probing row have no order, the probing rows keep theirs
                final String timestamps = "select ts from (" + sql + limit + ")";
                final StringSink expectedTs = new StringSink();
                expectedTs.put("ts\n");
                for (int r = loIdx[i]; r < hiIdx[i]; r++) {
                    appendMicros(expectedTs, r / 3L + 1L);
                    expectedTs.put('\n');
                }
                TestUtils.assertEquals(timestamps, expectedTs, printRows(compiler, context, timestamps, QueryEngine.BATCH));
            }
            engine.execute("truncate table d", context);
            engine.releaseAllReaders();
            engine.setReaderListener((reader, partition) -> Assert.assertNotEquals("t", reader.getTableToken().getTableName()));
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertFalse(cursor.hasNext());
            } finally {
                engine.setReaderListener(null);
                engine.releaseAllReaders();
            }
        });
    }

    @Test
    public void testParallelHashJoinWithoutScanDrivers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-join", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final String join = " FROM (SELECT x id, x % 2048 k FROM long_sequence(8192)) a "
                    + "LEFT JOIN (SELECT x id, x % 2048 k FROM long_sequence(4096)) b ON a.k = b.k";
            final StringSink expected = new StringSink();
            expected.put("id\tid1\n");
            for (int aId = 1; aId <= 8_192; aId++) {
                final int k = aId % 2_048;
                final int b1 = k == 0 ? 2_048 : k;
                expected.put(aId).put('\t').put(b1).put('\n');
                expected.put(aId).put('\t').put(b1 + 2_048).put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT a.id, b.id" + join, expected.toString(), false);
            context.setQueryEngine(QueryEngine.BATCH);
            final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
            try (RecordCursorFactory factory = compiler.compile("SELECT a.id, b.id" + join, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(16_384, rows);
            }
            Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
        });
    }

    @Test
    public void testParallelHashJoinsFeedGroupedSum() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE trades (instrument_id INT, venue_id INT, price DOUBLE, quantity LONG)", context);
            engine.execute("CREATE TABLE instruments (id INT, asset_class SYMBOL)", context);
            engine.execute("CREATE TABLE venues (id INT, country SYMBOL)", context);
            engine.execute("INSERT INTO trades VALUES (10, 100, 2.0, 3), (10, 200, 4.0, 2), (20, 100, 5.0, 1), (99, 100, 7.0, 2), (10, 200, 9.0, -1)", context);
            engine.execute("INSERT INTO instruments VALUES (10, 'equity'), (20, 'bond')", context);
            engine.execute("INSERT INTO venues VALUES (100, 'GB'), (200, 'US')", context);
            final String query = "SELECT i.asset_class, v.country, sum(t.price * t.quantity) traded_value, sum(t.quantity::DECIMAL(4, 0)) lots FROM trades t "
                    + "JOIN instruments i ON t.instrument_id = i.id JOIN venues v ON t.venue_id = v.id "
                    + "WHERE t.quantity > 0 GROUP BY i.asset_class, v.country";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + query, sink);
            final String plan = sink.toString();
            Assert.assertEquals(plan, 2, plan.lines().filter(line -> line.contains("Hash Join") && line.endsWith("4 |")).count());
            Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Partial Group By") && line.endsWith("4 |")));
            Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("| Group By ") && line.endsWith("4 |")));
            sink.clear();
            TestUtils.printSql(compiler, context, query + " ORDER BY i.asset_class, v.country", sink);
            TestUtils.assertEquals("asset_class\tcountry\ttraded_value\tlots\nbond\tGB\t5.0\t1\nequity\tGB\t6.0\t3\nequity\tUS\t8.0\t2\n", sink);
            engine.execute("TRUNCATE TABLE trades", context);
            // values whose sum is exact in any order, as the kernels add the rows of a group in lanes
            engine.execute("INSERT INTO trades SELECT 10, 100, CASE x % 3 WHEN 1 THEN 1073741824.0 WHEN 2 THEN -1073741824.0 ELSE 1.0 END, 1 "
                    + "FROM long_sequence(300_000)", context);
            sink.clear();
            TestUtils.printSql(compiler, context, query, sink);
            TestUtils.assertEquals("asset_class\tcountry\ttraded_value\tlots\nequity\tGB\t100000.0\t300000\n", sink);
            engine.execute("TRUNCATE TABLE trades", context);
            engine.execute("INSERT INTO trades VALUES (10, 100, 2.0, 1), (null, 100, 3.0, 1)", context);
            engine.execute("INSERT INTO instruments SELECT 10, 'bond' FROM long_sequence(2100)", context);
            engine.execute("INSERT INTO instruments VALUES (null, 'unknown')", context);
            engine.execute("INSERT INTO venues VALUES (100, 'NL')", context);
            assertBatchParallel(compiler, context, query + " ORDER BY i.asset_class, v.country", """
                    asset_class\tcountry\ttraded_value\tlots
                    bond\tGB\t4200.0\t2100
                    bond\tNL\t4200.0\t2100
                    equity\tGB\t2.0\t1
                    equity\tNL\t2.0\t1
                    unknown\tGB\t3.0\t1
                    unknown\tNL\t3.0\t1
                    """, true);
        });
    }

    @Test
    public void testParallelHashJoinsRecoverAfterResourceFailure() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            // the keys of a lie far apart, so that its build is a hash table, which the drivers merge from 65,536 rows on
            engine.execute("CREATE TABLE t AS (SELECT (x % 8192 * 30_011)::int a, (x % 4096)::int b, x::double price, 1L qty FROM long_sequence(131072))", context);
            engine.execute("CREATE TABLE a AS (SELECT ((x - 1) * 30_011)::int id, ((x - 1) % 512)::int k FROM long_sequence(65536))", context);
            engine.execute("CREATE TABLE b AS (SELECT (x - 1)::int id, ((x - 1) / 128)::int k FROM long_sequence(32768))", context);
            final long[][] totalSum = new long[512][32];
            final long[][] lotsSum = new long[512][32];
            for (int x = 1; x <= 131_072; x++) {
                final int ak = x % 512;
                final int bk = (x % 4_096) / 128;
                totalSum[ak][bk] += x;
                lotsSum[ak][bk]++;
            }
            final StringSink expected = new StringSink();
            expected.put("k\tk1\ttotal\tlots\tmax\n");
            for (int ak = 0; ak < 512; ak++) {
                for (int bk = 0; bk < 32; bk++) {
                    if (lotsSum[ak][bk] > 0) {
                        expected.put(ak).put('\t').put(bk).put('\t').put((double) totalSum[ak][bk]).put('\t')
                                .put(lotsSum[ak][bk]).put("\t1970-01-01T00:00:00.000001Z\n");
                    }
                }
            }
            final String sql = "SELECT a.k, b.k, sum(t.price * t.qty) total, sum(t.qty::DECIMAL(4, 0)) lots, max(test_timestamp_counter(t.qty::TIMESTAMP)) FROM t JOIN a ON t.a = a.id "
                    + "JOIN b ON t.b = b.id WHERE t.qty > 0 GROUP BY a.k, b.k ORDER BY a.k, b.k";
            assertBatchParallel(compiler, context, sql, expected.toString(), true);
            final long limit = configuration.getQueryMemoryLimitBytes();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(breaker);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    cursor.hasNext();
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                }
                Assert.assertNull(context.getMemoryTracker());
                // while the drivers merge the build
                final AtomicBoolean isCancelling = new AtomicBoolean(true);
                engine.getBatchTestHooks().setMergeObserver((_, _, _) -> {
                    if (isCancelling.getAndSet(false)) {
                        breaker.cancel();
                    }
                });
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isInterruption());
                    Assert.assertFalse(isCancelling.get());
                } finally {
                    engine.getBatchTestHooks().setMergeObserver(null);
                    breaker.reset();
                }
                new CounterCanceller(engine, 131_072).assertCancels(context, factory);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(4096, count);
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelHashProbeKeepsFixedWidthMatchesInBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table p as (select ((x * 1019) % 8192)::int k from long_sequence(8192))", context);
            engine.execute("create table d as (select (x - 1)::int k, x v, (x % 3)::string::symbol s from long_sequence(8192))", context);
            context.changePageFrameSizes(64, 64);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "select p.k, d.v, d.s from p join d on p.k = d.k";
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                int rows = 0;
                while (batch.ensureRows()) {
                    final int count = batch.remaining();
                    Assert.assertEquals(64, count);
                    for (int i = 0; i < count; i++) {
                        final int key = (++rows * 1019) % 8192;
                        final Record record = batch.nextRow();
                        Assert.assertEquals(key, record.getInt(0));
                        Assert.assertEquals(key + 1, record.getLong(1));
                        TestUtils.assertEquals(Integer.toString((key + 1) % 3), record.getSymA(2));
                    }
                }
                Assert.assertEquals(8192, rows);
            }
        });
    }

    @Test
    public void testParallelJoinProbesAggregateTheirProjectedRows() throws Exception {
        // the drivers of a join project the joined rows ahead of the partial aggregates: a keyed aggregate whose sort
        // reads no layout of its groups, and a global one, also over projections that can fail; the
        // products of DECIMAL(15, 2) values take a DECIMAL256 column of at most 31 digits, whose sums add up the same in
        // any order
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE li AS (SELECT (x % 700)::INT pk, rnd_decimal(15, 2, 5) price, rnd_decimal(3, 2, 5)::DECIMAL(15, 2) disc, "
                    + "x * 1_000_000_000L sd, '1000000000000000000000000000000000000000'::DECIMAL(40, 0) w FROM long_sequence(6_000))", context);
            engine.execute("CREATE TABLE pa AS (SELECT x::INT pk, CASE x % 3 WHEN 0 THEN 'PROMO BRUSHED' WHEN 1 THEN 'STANDARD' END::VARCHAR type "
                    + "FROM long_sequence(500))", context);
            // compute independent BigDecimal reference expectations from raw Cairo storage of li
            final String[] typeNames = {"", "PROMO BRUSHED", "STANDARD"};
            final BigDecimal[][] q0Sum = new BigDecimal[3][3];
            final long[][] q0Cnt = new long[3][3];
            final BigDecimal[] q1 = new BigDecimal[4]; // rev, loss, promo, standard
            final long[] q1Cnt = {0};
            final BigDecimal[] q2Sum = new BigDecimal[3];
            final long[] q2Cnt = new long[3];
            final BigDecimal[] q2Max = new BigDecimal[3];
            final BigDecimal[] layoutFirst = new BigDecimal[3];
            final boolean[] layoutHasFirst = new boolean[3];
            final BigDecimal[] layoutSum = new BigDecimal[3];
            final StringSink cell = new StringSink();
            scanTable(engine, context, "li", (rec, meta) -> {
                final int pk = rec.getInt(0);
                if (pk < 1 || pk > 500) {
                    return;
                }
                final int tIdx = pk % 3 == 0 ? 1 : pk % 3 == 1 ? 2 : 0;
                final int y = (int) (rec.getLong(3) % 3L);
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 1, cell);
                final BigDecimal price = cell.length() == 0 ? null : new BigDecimal(cell.toString());
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 2, cell);
                final BigDecimal disc = cell.length() == 0 ? null : new BigDecimal(cell.toString());
                final BigDecimal rev = (price != null && disc != null) ? price.multiply(BigDecimal.ONE.subtract(disc)) : null;
                q0Cnt[tIdx][y]++;
                q1Cnt[0]++;
                if (!layoutHasFirst[tIdx]) {
                    layoutHasFirst[tIdx] = true;
                    layoutFirst[tIdx] = rev;
                }
                if (rev != null) {
                    q0Sum[tIdx][y] = q0Sum[tIdx][y] == null ? rev : q0Sum[tIdx][y].add(rev);
                    layoutSum[tIdx] = layoutSum[tIdx] == null ? rev : layoutSum[tIdx].add(rev);
                    q1[0] = q1[0] == null ? rev : q1[0].add(rev);
                    final BigDecimal neg = rev.negate();
                    q1[1] = q1[1] == null ? neg : q1[1].add(neg);
                }
                final BigDecimal promo = tIdx == 1 ? rev : BigDecimal.ZERO.setScale(4);
                if (promo != null) {
                    q1[2] = q1[2] == null ? promo : q1[2].add(promo);
                }
                final BigDecimal std = tIdx == 2 ? ((price != null && disc != null) ? price.multiply(disc) : null) : BigDecimal.ZERO.setScale(4);
                if (std != null) {
                    q1[3] = q1[3] == null ? std : q1[3].add(std);
                }
                if (price != null && disc != null) {
                    final BigDecimal pd = price.add(disc);
                    q2Sum[tIdx] = q2Sum[tIdx] == null ? pd : q2Sum[tIdx].add(pd);
                    q2Cnt[tIdx]++;
                    if (q2Max[tIdx] == null || pd.compareTo(q2Max[tIdx]) > 0) {
                        q2Max[tIdx] = pd;
                    }
                }
            });
            final StringSink exp0 = new StringSink();
            exp0.put("t\ty\trevenue\tc\n");
            final StringSink exp2 = new StringSink();
            exp2.put("t\ta\tm\n");
            final StringSink expLayout = new StringSink();
            expLayout.put("t\tf\ts\n");
            for (int tIdx = 0; tIdx < 3; tIdx++) {
                for (int y = 0; y < 3; y++) {
                    if (q0Cnt[tIdx][y] > 0) {
                        exp0.put(typeNames[tIdx]).put('\t').put(y).put('\t')
                                .put(q0Sum[tIdx][y] == null ? "" : q0Sum[tIdx][y].setScale(4).toPlainString()).put('\t')
                                .put(q0Cnt[tIdx][y]).put('\n');
                    }
                }
                final String avgStr = q2Cnt[tIdx] == 0 ? "" : q2Sum[tIdx].divide(BigDecimal.valueOf(q2Cnt[tIdx]), 2, RoundingMode.HALF_EVEN).toPlainString();
                final String maxStr = q2Max[tIdx] == null ? "" : q2Max[tIdx].setScale(2).toPlainString();
                exp2.put(typeNames[tIdx]).put('\t').put(avgStr).put('\t').put(maxStr).put('\n');
                expLayout.put(typeNames[tIdx]).put('\t')
                        .put(layoutFirst[tIdx] == null ? "" : layoutFirst[tIdx].setScale(4).toPlainString()).put('\t')
                        .put(layoutSum[tIdx] == null ? "" : layoutSum[tIdx].setScale(4).toPlainString()).put('\n');
            }
            final String exp1 = "revenue\tloss\tpromo\tstandard\tc\n"
                    + (q1[0] == null ? "" : q1[0].setScale(4).toPlainString()) + '\t'
                    + (q1[1] == null ? "" : q1[1].setScale(4).toPlainString()) + '\t'
                    + (q1[2] == null ? "" : q1[2].setScale(4).toPlainString()) + '\t'
                    + (q1[3] == null ? "" : q1[3].setScale(4).toPlainString()) + '\t'
                    + q1Cnt[0] + '\n';
            final String join = " FROM li l JOIN pa p ON l.pk = p.pk";
            final String[][] queries = {
                    {"SELECT t, y, sum(v) revenue, count() c FROM (SELECT p.type t, l.sd % 3 y, l.price * (1 - l.disc) v" + join + ") ORDER BY t, y", exp0.toString()},
                    {"SELECT sum(v) revenue, sum(-v) loss, sum(d) promo, sum(e) standard, count() c FROM (SELECT l.price * (1 - l.disc) v, "
                            + "CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END d, "
                            + "CASE p.type WHEN 'STANDARD' THEN l.price * l.disc ELSE 0 END e" + join + ")", exp1},
                    {"SELECT t, avg(v) a, max(v) m FROM (SELECT p.type t, l.price + l.disc v" + join + ") ORDER BY t", exp2.toString()},
                    {"SELECT t, max(v) m, count(v) c FROM (SELECT p.type t, l.w * l.w v" + join + ") ORDER BY t", null},
                    {"SELECT max(v) m, count() c FROM (SELECT l.w * l.w v" + join + ")", null}
            };
            for (String[] query : queries) {
                final String sql = query[0];
                final String plan = explainBatch(compiler, context, sql);
                final List<String> lines = plan.lines().toList();
                int partial = -1;
                for (int i = 0; i < lines.size(); i++) {
                    if (lines.get(i).contains("└─Partial Group By")) {
                        partial = i;
                    }
                }
                Assert.assertTrue(plan, partial > 0 && lines.get(partial).endsWith("4 |") && lines.get(partial + 1).contains("└─Projection")
                        && lines.get(partial + 1).endsWith("4 |"));
                TestUtils.assertContains(sql, plan, "merges partial groups");
                // the drivers of the probe aggregate its rows, which reach no other thread before
                Assert.assertFalse(plan, lines.subList(partial, lines.size()).stream().anyMatch(line -> line.contains("Gather")));
                if (sql.contains("l.w")) {
                    // the aggregate raises the first failure to arrive: every row's product overflows alike
                    final String failure = failureOf(compiler, context, sql, QueryEngine.BATCH);
                    Assert.assertNotNull(sql, failure);
                    TestUtils.assertContains(sql, failure, "Overflow in multiplication");
                } else {
                    assertBatchParallel(compiler, context, sql, query[1], true);
                }
            }
            // a first value, which reads the order of the rows of its group, has partial states as well
            final String layout = "SELECT t, first(v) f, sum(v) s FROM (SELECT p.type t, l.price * (1 - l.disc) v" + join + ")";
            final String plan = explainBatch(compiler, context, layout);
            Assert.assertEquals(layout, 1, countPlanLines(plan, "Partial Group By", 4));
            TestUtils.assertContains(layout, plan, "merges partial groups");
            TestUtils.assertEquals(layout, sortedRows(expLayout), sortedRows(printRows(compiler, context, layout, QueryEngine.BATCH)));
        });
    }

    @Test
    public void testParallelJoinProbesMergePartialAggregates() throws Exception {
        // the probe drivers of a join keep partial states of a global aggregate, whether no row can fail its arguments,
        // a column, LONG arithmetic, decimal arithmetic and a CASE of decimals with room for their digits, and a LIKE of a
        // VARCHAR column, or one can, a decimal quotient or a product past 76 digits. The states of a sum whose digits
        // depend on the order of its rows, of a DOUBLE, merge in the order of the morsels, which every run shares
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT (x % 500)::INT pk, rnd_decimal(15, 2, 5) price, rnd_decimal(3, 2, 5)::DECIMAL(15, 2) disc, "
                    + "x q, rnd_decimal(20, 0, 5)::DECIMAL(40, 0) w, rnd_double() f FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x::INT pk, CASE x % 3 WHEN 0 THEN 'PROMO BRUSHED' WHEN 1 THEN 'STANDARD' END::VARCHAR type "
                    + "FROM long_sequence(400))", context);
            final BigDecimal[] revSum = {null};
            final BigDecimal[] promoSum = {null};
            final long[] joinCnt = {0};
            final long[] qPkSum = {0};
            final BigDecimal[] minPrice = {null};
            final String[] maxType = {null};
            final long[] typeCnt = {0};
            final BigDecimal[] pdSum = {null};
            final long[] pdCnt = {0};
            final BigDecimal[] coalSum = {null};
            final BigDecimal[] divSum = {null};
            final BigDecimal[] wwSum = {null};
            final double[] doubleSum = {0.0};
            final StringSink cell = new StringSink();
            scanTable(engine, context, "l", (rec, meta) -> {
                final int pk = rec.getInt(0);
                if (pk < 1 || pk > 400) {
                    return;
                }
                final String pType = pk % 3 == 0 ? "PROMO BRUSHED" : pk % 3 == 1 ? "STANDARD" : null;
                final long q = rec.getLong(3);
                final double f = rec.getDouble(5);
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 1, cell);
                final BigDecimal price = cell.length() == 0 ? null : new BigDecimal(cell.toString());
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 2, cell);
                final BigDecimal disc = cell.length() == 0 ? null : new BigDecimal(cell.toString());
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 4, cell);
                final BigDecimal w = cell.length() == 0 ? null : new BigDecimal(cell.toString());
                joinCnt[0]++;
                qPkSum[0] += q * pk;
                doubleSum[0] += f * pk;
                if (price != null && (minPrice[0] == null || price.compareTo(minPrice[0]) < 0)) {
                    minPrice[0] = price;
                }
                if (pType != null) {
                    typeCnt[0]++;
                    if (maxType[0] == null || pType.compareTo(maxType[0]) > 0) {
                        maxType[0] = pType;
                    }
                }
                final BigDecimal rev = (price != null && disc != null) ? price.multiply(BigDecimal.ONE.subtract(disc)) : null;
                if (rev != null) {
                    revSum[0] = revSum[0] == null ? rev : revSum[0].add(rev);
                }
                final BigDecimal promo = "PROMO BRUSHED".equals(pType) ? rev : BigDecimal.ZERO.setScale(4);
                if (promo != null) {
                    promoSum[0] = promoSum[0] == null ? promo : promoSum[0].add(promo);
                }
                if (price != null && disc != null) {
                    final BigDecimal pd = price.add(disc);
                    pdSum[0] = pdSum[0] == null ? pd : pdSum[0].add(pd);
                    pdCnt[0]++;
                    final BigDecimal quot = price.divide(disc.add(BigDecimal.ONE), 4, RoundingMode.HALF_EVEN);
                    divSum[0] = divSum[0] == null ? quot : divSum[0].add(quot);
                }
                final BigDecimal coal = price != null ? price : disc;
                if (coal != null) {
                    coalSum[0] = coalSum[0] == null ? coal : coalSum[0].add(coal);
                }
                if (w != null) {
                    final BigDecimal ww = w.multiply(w);
                    wwSum[0] = wwSum[0] == null ? ww : wwSum[0].add(ww);
                }
            });
            final String join = " FROM l JOIN p ON l.pk = p.pk";
            final String[][] partial = {
                    {"SELECT sum(l.price * (1 - l.disc)) revenue, sum(CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END) promo, count()" + join,
                            "revenue\tpromo\tcount\n" + revSum[0].setScale(4).toPlainString() + '\t' + promoSum[0].setScale(4).toPlainString() + '\t' + joinCnt[0] + '\n'},
                    {"SELECT sum(l.q * p.pk), min(l.price), max(p.type), count(p.type)" + join,
                            "sum\tmin\tmax\tcount\n" + qPkSum[0] + '\t' + minPrice[0].setScale(2).toPlainString() + '\t' + maxType[0] + '\t' + typeCnt[0] + '\n'},
                    {"SELECT avg(l.price + l.disc), sum(coalesce(l.price, l.disc))" + join,
                            "avg\tsum\n" + pdSum[0].divide(BigDecimal.valueOf(pdCnt[0]), 2, RoundingMode.HALF_EVEN).toPlainString() + '\t' + coalSum[0].setScale(2).toPlainString() + '\n'},
                    {"SELECT sum(l.price / (l.disc + 1))" + join,
                            "sum\n" + divSum[0].setScale(4).toPlainString() + '\n'},
                    {"SELECT sum(l.w * l.w)" + join,
                            "sum\n" + wwSum[0].setScale(0).toPlainString() + '\n'}
            };
            for (String[] query : partial) {
                final String sql = query[0];
                assertBatchParallel(compiler, context, sql, query[1], true);
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(sql, plan, "merges partial groups");
                TestUtils.assertNotContains(sql, plan, "restores probe order");
            }
            final String sum = "SELECT sum(l.f * p.pk)" + join;
            final String plan = explainBatch(compiler, context, sum);
            Assert.assertEquals(plan, 1, countPlanLines(plan, "Partial Group By", 4));
            TestUtils.assertContains(plan, "merges the partial states of the morsels in scan order");
            assertWithinNumericRule("sum\n" + doubleSum[0] + "\n", printRows(compiler, context, sum, QueryEngine.BATCH));
        });
    }

    @Test
    public void testParallelJoins() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 1_000)::int k, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x::int k, x * 3 w, rnd_symbol('a', 'b', 'c') s FROM long_sequence(700))", context);
            final String[] tV = new String[300_001];
            final int[] tIdx = {1};
            final StringSink cell = new StringSink();
            scanTable(engine, context, "t", (rec, meta) -> {
                cell.clear();
                CursorPrinter.printColumn(rec, meta, 2, cell);
                tV[tIdx[0]++] = cell.toString();
            });
            final String[] uS = new String[701];
            final int[] uIdx = {1};
            scanTable(engine, context, "u", (rec, meta) -> uS[uIdx[0]++] = rec.getSymA(2).toString());
            final StringSink exp0 = new StringSink();
            exp0.put("id\tw\tv\n");
            final StringSink exp1 = new StringSink();
            exp1.put("id\tw\ts\n");
            final StringSink exp2Full = new StringSink();
            exp2Full.put("id\tw\n");
            int exp2Count = 0;
            final StringSink exp3Full = new StringSink();
            exp3Full.put("id\tw\n");
            final long[] sCount = new long[3];
            final long[] sSum = new long[3];
            for (int id = 1; id <= 300_000; id++) {
                final int k = id % 1_000;
                final boolean matched = k >= 1 && k <= 700;
                if (matched) {
                    final long w = k * 3L;
                    if (id % 3 == 0) {
                        exp0.put(id).put('\t').put(w).put('\t').put(tV[id]).put('\n');
                    }
                    if (tV[id].startsWith("a")) {
                        exp2Full.put(id).put('\t').put(w).put('\n');
                        exp2Count++;
                    }
                    exp3Full.put(id).put('\t').put(w).put('\n');
                    final int sIdx = uS[k].charAt(0) - 'a';
                    sCount[sIdx]++;
                    sSum[sIdx] += id;
                    if (!"b".equals(uS[k])) {
                        exp1.put(id).put('\t').put(w).put('\t').put(uS[k]).put('\n');
                    } else {
                        exp1.put(id).put("\tnull\t\n");
                    }
                } else {
                    exp1.put(id).put("\tnull\t\n");
                }
            }
            final StringSink exp4 = new StringSink();
            exp4.put("s1\tc\ts\n");
            for (int i = 0; i < 3; i++) {
                if (sCount[i] > 0) {
                    exp4.put((char) ('a' + i)).put('\t').put(sCount[i]).put('\t').put(sSum[i]).put('\n');
                }
            }
            final StringSink exp5 = new StringSink();
            exp5.put("k\tid\n");
            final StringSink exp6Full = new StringSink();
            exp6Full.put("k\tid\n");
            for (int uk = 1; uk <= 700; uk++) {
                for (int id = uk; id <= 300_000; id += 1_000) {
                    exp6Full.put(uk).put('\t').put(id).put('\n');
                    if (id % 7 != 0) {
                        exp5.put(uk).put('\t').put(id).put('\n');
                    }
                }
            }
            assertBatchParallel(compiler, context, "SELECT t.id, u.w, t.v FROM t JOIN u ON t.k = u.k WHERE t.id % 3 = 0", exp0.toString(), false);
            assertBatchParallel(compiler, context, "SELECT t.id, u.w, u.s FROM t LEFT JOIN u ON t.k = u.k AND u.s <> 'b'", exp1.toString(), false);
            assertBatchParallelLimited(compiler, context, "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k WHERE t.v LIKE 'a%' LIMIT 10_000",
                    exp2Full.toString(), Math.min(10_000, exp2Count));
            assertBatchParallelLimited(compiler, context, "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k LIMIT -20", exp3Full.toString(), 20);
            assertBatchParallel(compiler, context, "SELECT u.s, count() c, sum(t.id) s FROM t JOIN u ON t.k = u.k ORDER BY u.s", exp4.toString(), true);
            // parallel drivers scan the build input, and each probe row's 300 matches come out last inserted first
            assertBatchParallel(compiler, context, "SELECT u.k, t.id FROM u LEFT JOIN t ON u.k = t.k AND t.id % 7 <> 0", exp5.toString(), false);
            assertBatchParallelLimited(compiler, context, "SELECT u.k, t.id FROM u LEFT JOIN t ON u.k = t.k LIMIT -500", exp6Full.toString(), 500);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(300_000, count(compiler, context, "SELECT t.id FROM t LEFT JOIN u ON t.k = u.k"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelKeyedGroupMergeCancelsAndReopens() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table g as (select (x % 4001)::varchar k, x v, x::timestamp ts from long_sequence(100_000)) timestamp(ts)", context);
            final long[] minV = new long[4_001];
            final long[] maxV = new long[4_001];
            final long[] sumV = new long[4_001];
            final long[] cntV = new long[4_001];
            Arrays.fill(minV, Long.MAX_VALUE);
            for (long x = 1; x <= 100_000; x++) {
                final int k = (int) (x % 4_001);
                if (x < minV[k]) {
                    minV[k] = x;
                }
                if (x > maxV[k]) {
                    maxV[k] = x;
                }
                sumV[k] += x;
                cntV[k]++;
            }
            final String[] sortedKeys = new String[4_001];
            for (int k = 0; k < 4_001; k++) {
                sortedKeys[k] = Integer.toString(k);
            }
            Arrays.sort(sortedKeys);
            final StringSink exp0 = new StringSink();
            exp0.put("k\tmin\tmax\tsum\tcount\tmax1\n");
            final StringSink exp1 = new StringSink();
            exp1.put("h\tk\tmin\tmax\tsum\tcount\tmax1\n");
            for (String ks : sortedKeys) {
                final int k = Integer.parseInt(ks);
                exp0.put(ks).put('\t').put(minV[k]).put('\t').put(maxV[k]).put('\t').put(sumV[k]).put('\t').put(cntV[k]).put('\t');
                appendMicros(exp0, maxV[k]);
                exp0.put('\n');
                exp1.put("1970-01-01T00:00:00.000000Z\t").put(ks).put('\t').put(minV[k]).put('\t').put(maxV[k]).put('\t').put(sumV[k]).put('\t').put(cntV[k]).put('\t');
                appendMicros(exp1, maxV[k]);
                exp1.put('\n');
            }
            final CounterCanceller canceller = new CounterCanceller(engine, 100_000);
            // groups that hash their keys, and groups in the order of a stream key
            final String[][] shapes = {
                    {"k", exp0.toString()},
                    {"timestamp_floor('1h', ts) h, k", exp1.toString()}
            };
            for (String[] shape : shapes) {
                final String sql = "select " + shape[0] + ", min(v), max(v), sum(v), count(), max(test_timestamp_counter(ts)) from g";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    canceller.assertCancels(context, factory);
                    Assert.assertEquals(4001, count(factory, context));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                assertBatchParallel(compiler, context, sql + " order by k", shape[1], true);
            }
        });
    }

    @Test
    public void testParallelLaunchFailureAndCapacityRecovery() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table launch_test as (select x from long_sequence(2_000))");
            final AtomicReference<Runnable> reservationHook = new AtomicReference<>(() -> {
                throw new IllegalStateException("injected fiber reservation failure");
            });
            final FiberRuntime runtime = new FiberRuntime(2, 2, 2, () -> {
                final Runnable hook = reservationHook.get();
                if (hook != null) {
                    hook.run();
                }
            });
            final QueryParallelFiberDispatcher dispatcher = new QueryParallelFiberDispatcher(engine, engine.getMessageBus(), runtime);
            final var previous = engine.getMessageBus().getQueryParallelFiberDispatcher();
            engine.getMessageBus().setQueryParallelFiberDispatcher(dispatcher);
            // the context of the class offers one worker, whose plans launch no task, as do those of a runtime of one fiber
            final SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 2);
            context.changePageFrameSizes(100, 512);
            context.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler(); RecordCursorFactory factory = select(compiler, "select x from launch_test where x > 5", context)) {
                // a failed reservation is a terminal error of the query, not a saturation to retry
                final IllegalStateException error = Assert.assertThrows(IllegalStateException.class, () -> count(factory, context));
                TestUtils.assertContains(error.getMessage(), "injected fiber reservation failure");
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());

                // a saturated runtime queues the drivers, which the consumer runs once it learns of the wait
                reservationHook.set(null);
                final var reservation = runtime.tryReserveFiber();
                final var secondReservation = runtime.tryReserveFiber();
                Assert.assertNotNull(reservation);
                Assert.assertNotNull(secondReservation);
                try {
                    Assert.assertEquals(1995, count(factory, context));
                    Assert.assertEquals(0, runtime.getLaunchCount(LaunchResult.SATURATED));
                } finally {
                    runtime.releaseReservedFiber(secondReservation, secondReservation.getReservationEpoch());
                    runtime.releaseReservedFiber(reservation, reservation.getReservationEpoch());
                }
                runtime.drain(8);

                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    runtime.drain(8);
                    int expected = 6;
                    do {
                        Assert.assertEquals(expected++, cursor.getRecord().getLong(0));
                    } while (cursor.hasNext());
                    Assert.assertEquals(2001, expected);
                }
                runtime.drain(8);

                final AtomicInteger calls = new AtomicInteger();
                final FiberTask task = new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        calls.incrementAndGet();
                        return true;
                    }
                };
                Assert.assertEquals(LaunchResult.LAUNCHED, dispatcher.launchQueryTask(task, null));
                final long owned = runtime.getLaunchCount(LaunchResult.ALREADY_OWNED);
                Assert.assertEquals(LaunchResult.LAUNCHED, dispatcher.launchQueryTask(task, null));
                Assert.assertEquals(owned + 1, runtime.getLaunchCount(LaunchResult.ALREADY_OWNED));
                runtime.drain(8);
                Assert.assertEquals(1, calls.get());
                Assert.assertEquals(LaunchResult.TERMINAL, dispatcher.launchQueryTask(task, null));

                final AtomicInteger steps = new AtomicInteger();
                final AtomicInteger capacityWaits = new AtomicInteger();
                final FiberTask sibling = new FiberTask() {
                    @Override
                    protected void onCapacityWait() {
                        capacityWaits.incrementAndGet();
                    }

                    @Override
                    protected boolean runStep() {
                        steps.incrementAndGet();
                        return false;
                    }
                };
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(sibling));
                runtime.drain(8);
                final var occupied = runtime.tryReserveFiber();
                final var secondOccupied = runtime.tryReserveFiber();
                Assert.assertNotNull(occupied);
                Assert.assertNotNull(secondOccupied);
                try {
                    Assert.assertEquals(LaunchResult.LAUNCHED, dispatcher.launchQueryTask(sibling, null));
                    Assert.assertEquals(1, capacityWaits.get());
                    runtime.drain(8);
                    Assert.assertEquals(1, steps.get());
                } finally {
                    runtime.releaseReservedFiber(secondOccupied, secondOccupied.getReservationEpoch());
                    runtime.releaseReservedFiber(occupied, occupied.getReservationEpoch());
                }
                runtime.drain(8);
                Assert.assertEquals(2, steps.get());
                Assert.assertTrue(sibling.tryCancel());
                Assert.assertEquals(LaunchResult.TERMINAL, dispatcher.launchQueryTask(sibling, null));
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());

                reservationHook.set(runtime::beginQuiesce);
                final CairoException cancelled = Assert.assertThrows(CairoException.class, () -> count(factory, context));
                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, cancelled.getInterruptionReason());
                dispatcher.beginQuiesce();
                Assert.assertEquals(LaunchResult.QUIESCING, dispatcher.launchQueryTask(sibling, null));
                // a driver the runtime admitted before it began to quiesce still drains
                runtime.drain(8);
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            } finally {
                Misc.free(context);
                runtime.beginQuiesce();
                final long deadline = System.nanoTime() + 5_000_000_000L;
                while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
                    runtime.drain(8);
                }
                Misc.free(dispatcher);
                engine.getMessageBus().setQueryParallelFiberDispatcher(previous);
                Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
            }
        });
    }

    @Test
    public void testParallelLongSequence() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            final StringSink expSeq = new StringSink();
            expSeq.put("x\ty\n");
            for (long x = 2; x <= 20_000; x += 2) {
                expSeq.put(x).put('\t').put(x * 3).put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT x, x * 3 y FROM long_sequence(20_000) WHERE x % 2 = 0", expSeq.toString(), true);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                engine.execute("CREATE TABLE t AS (SELECT x, rnd_double() d FROM long_sequence(300_000, 3, 4))", context);
                final Rnd rnd = new Rnd(3, 4);
                final StringSink expEven = new StringSink();
                expEven.put("x\td\n");
                for (long x = 1; x <= 300_000; x++) {
                    final double d = rnd.nextDouble();
                    if (x % 2 == 0) {
                        expEven.put(x).put('\t').put(d).put('\n');
                    }
                }
                assertBatchParallel(compiler, context, "SELECT x, d FROM t WHERE x % 2 = 0", expEven.toString(), true);
                Assert.assertEquals(300_000, count(compiler, context, "SELECT * FROM t"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelNegativeLimitCountResumesAfterTaskWait() throws Exception {
        // the count before LIMIT -n meets a WAL wait in the filter: the next poll goes on counting from that row. The first
        // poll must wait at the WAL wait, not at an asynchronous open or read before it
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 2);
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5_000))");
            execute("INSERT INTO waiting VALUES (0)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE x <= 3_000 OR wait_wal_table('waiting') LIMIT -3");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                try {
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertNotNull(wait.get());
                    drainWalQueue();
                    final LongList rows = new LongList();
                    ResultBatch.Status status;
                    while ((status = result.poll()) != ResultBatch.Status.END) {
                        Assert.assertEquals(ResultBatch.Status.READY, status);
                        while (result.remaining() > 0) {
                            rows.add(result.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals("[4998,4999,5000]", rows.toString());
                } finally {
                    TaskWait.enter(previous);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelOrderSensitiveFunctionsRunOnOneOwner() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x FROM long_sequence(300_000))", context);
            final String sql = "SELECT x, timestamp_sequence(0, 1_000) s FROM big WHERE x % 3 = 0";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    long expected = 3;
                    long timestamp = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                            Assert.assertEquals(timestamp, cursor.getRecord().getTimestamp(1));
                            expected += 3;
                            timestamp += 1_000;
                        }
                    }
                    Assert.assertEquals(300_003, expected);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelPartialGroupsPreserveValues() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE g AS (
                        SELECT (x % 4099)::INT k,
                               CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 13)::STRING END::SYMBOL s,
                               (x % 17)::VARCHAR name,
                               CASE WHEN x % 17 = 0 THEN NULL ELSE x END v,
                               x::TIMESTAMP ts
                        FROM long_sequence(160000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("CREATE TABLE empty_g (k INT, v LONG)", context);
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : new String[]{
                        "SELECT count(v), min(v), max(v), sum(v) FROM g",
                        "SELECT k, sum(v) FROM g",
                        "SELECT k, sum(k) FROM g",
                        "SELECT k, sum((v % 10)::DECIMAL(4, 0)) FROM g",
                        "SELECT k, first(v), last(v) FROM g",
                        "SELECT k, avg(v) FROM g",
                        "SELECT k, total FROM (SELECT k,sum(v) total FROM g) WHERE total>0",
                        "SELECT k, count(), count(v), min(v), max(v) FROM g WHERE k % 3 != 0",
                        "SELECT s, name, count(v), min(k), max(k) FROM g",
                        "SELECT name, count(v), min(v) FROM g",
                        "SELECT k, count(v), min(v), max(v), sum(v) FROM g WHERE v IS NULL",
                        "SELECT count(v), min(v), max(v), sum(v) FROM empty_g",
                        "SELECT k, count(v), min(v), max(v) FROM empty_g",
                        "SELECT k, count(v) FROM g GROUP BY ROLLUP(k)"
                }) {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                    TestUtils.assertContains(actual, "Partial Group By");
                    TestUtils.printSql(compiler, serial, sql, expected);
                    TestUtils.printSql(compiler, context, sql, actual);
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
                // the table knows its row count
                final String rowCount = "SELECT count() FROM g";
                TestUtils.assertNotContains(explainBatch(compiler, context, rowCount), "Partial Group By");
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, serial, rowCount, expected);
                TestUtils.printSql(compiler, context, rowCount, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelPoolWithoutWorkersLaunchesNothing() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(new WorkerPoolConfiguration() {
            @Override
            public int getWorkerCount() {
                return 0;
            }
        }, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(
                pool,
                (engine, compiler, context) -> {
                    Assert.assertNotNull(engine.getMessageBus().getQueryParallelFiberDispatcher());
                    engine.execute("CREATE TABLE tab AS (SELECT (x % 16)::INT i, x l FROM long_sequence(100_000))", context);
                    final long[] sumByI = new long[16];
                    final StringSink expFilter = new StringSink();
                    expFilter.put("l\ti\n");
                    for (long x = 1; x <= 100_000; x++) {
                        final int i = (int) (x % 16);
                        sumByI[i] += x;
                        if (x % 7 == 0) {
                            expFilter.put(x).put('\t').put(i).put('\n');
                        }
                    }
                    final StringSink expGroup = new StringSink();
                    expGroup.put("i\tsum\n");
                    for (int i = 0; i < 16; i++) {
                        expGroup.put(i).put('\t').put(sumByI[i]).put('\n');
                    }
                    // a context may count the thread that runs it as a worker
                    try (SqlExecutionContextImpl oneWorker = TestUtils.createSqlExecutionCtx(engine, 1)) {
                        for (SqlExecutionContext executionContext : new SqlExecutionContext[]{context, oneWorker}) {
                            assertBatchParallel(compiler, executionContext, "SELECT i, sum(l) FROM tab GROUP BY i ORDER BY i", expGroup.toString(), true);
                            assertBatchParallel(compiler, executionContext, "SELECT l, i FROM tab WHERE l % 7 = 0", expFilter.toString(), true);
                        }
                    }
                    Assert.assertEquals(0, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testParallelQuiescingDispatcherCancelsTheQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x, x::VARCHAR k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts)");
            final FiberRuntime runtime = new FiberRuntime(1);
            final QueryParallelFiberDispatcher dispatcher = new QueryParallelFiberDispatcher(engine, engine.getMessageBus(), runtime);
            try {
                engine.getMessageBus().setQueryParallelFiberDispatcher(dispatcher);
                runtime.beginQuiesce();
                for (String sql : new String[]{"SELECT * FROM tab WHERE x > 0", "SELECT count() FROM tab WHERE x > 0", "SELECT k, count() FROM tab GROUP BY k"}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("a query over a quiescing dispatcher must cancel: " + sql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                // a query that launches no driver completes
                assertBatch("SELECT count() FROM tab", "count\n1000\n", null);
            } finally {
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
    public void testParallelRuntimeIntervals() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final long bound = MicrosTimestampDriver.floor("2024-01-02T10:00:00.000000Z");
            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp(0, bound);
            final StringSink expected = new StringSink();
            expected.put("x\tts\n");
            for (long x = 2; x <= 400_000; x += 2) {
                final long ts = baseTs + (x - 1L) * 1_000_000L;
                if (ts > bound) {
                    expected.put(x).put('\t');
                    appendMicros(expected, ts);
                    expected.put('\n');
                }
            }
            assertBatchParallel(compiler, context, "SELECT x, ts FROM t WHERE ts > $1 AND x % 2 = 0", expected.toString(), true);
        });
    }

    @Test
    public void testParallelScan() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            final String[] caseCols = {
                    "a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date",
                    "a_double", "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                    "a_string", "a_varchar", "a_binary", "a_array", "ts"
            };
            final StringSink allTypesAll = new StringSink();
            final StringSink allTypesFiltered = new StringSink();
            final StringSink allTypesCase = new StringSink();
            for (String col : caseCols) {
                allTypesCase.put("c_").put(col).put('\t');
            }
            allTypesCase.put("a_symbol\n");
            final List<String> positiveIntTs = new ArrayList<>();
            final boolean[] headerPrinted = {false};
            final int[] caseColIndices = new int[caseCols.length];
            final String[] caseColNulls = new String[caseCols.length];
            final StringSink rowBuf = new StringSink();
            scanTable(engine, context, "all_types", (rec, meta) -> {
                if (!headerPrinted[0]) {
                    CursorPrinter.println(meta, allTypesAll);
                    CursorPrinter.println(meta, allTypesFiltered);
                    for (int i = 0; i < caseCols.length; i++) {
                        caseColIndices[i] = meta.getColumnIndex(caseCols[i]);
                        caseColNulls[i] = switch (ColumnType.tagOf(meta.getColumnType(caseColIndices[i]))) {
                            case ColumnType.BOOLEAN -> "false";
                            case ColumnType.BYTE, ColumnType.SHORT -> "0";
                            case ColumnType.INT, ColumnType.FLOAT, ColumnType.LONG, ColumnType.DOUBLE,
                                 ColumnType.ARRAY -> "null";
                            default -> "";
                        };
                    }
                    headerPrinted[0] = true;
                }
                rowBuf.clear();
                CursorPrinter.println(rec, meta, rowBuf);
                allTypesAll.put(rowBuf);
                final int aInt = rec.getInt(meta.getColumnIndex("a_int"));
                final CharSequence aSym = rec.getSymA(meta.getColumnIndex("a_symbol"));
                if (aInt != Numbers.INT_NULL && aInt > 0) {
                    final StringSink tsCell = new StringSink();
                    CursorPrinter.printColumn(rec, meta, meta.getColumnIndex("ts"), tsCell);
                    positiveIntTs.add(tsCell.toString());
                }
                if ((aSym != null && Chars.indexOf(aSym, 'a') >= 0) || (aInt != Numbers.INT_NULL && aInt > 0)) {
                    allTypesFiltered.put(rowBuf);
                }
                final long aLong = rec.getLong(meta.getColumnIndex("a_long"));
                if (aLong != Numbers.LONG_NULL && aLong % 3 == 0) {
                    final boolean aBool = rec.getBool(meta.getColumnIndex("a_boolean"));
                    for (int i = 0; i < caseCols.length; i++) {
                        if (aBool) {
                            CursorPrinter.printColumn(rec, meta, caseColIndices[i], allTypesCase);
                        } else {
                            allTypesCase.put(caseColNulls[i]);
                        }
                        allTypesCase.put('\t');
                    }
                    CursorPrinter.printColumn(rec, meta, meta.getColumnIndex("a_symbol"), allTypesCase);
                    allTypesCase.put('\n');
                }
            });
            engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'", context);
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v, rnd_symbol('a', 'b', NULL) s FROM long_sequence(400_000))", context);
            final StringSink bigAll = new StringSink();
            bigAll.put("x\tv\ts\n");
            final StringSink bigFiltered = new StringSink();
            bigFiltered.put("x\tv\ts\ty\n");
            scanTable(engine, context, "big", (rec, meta) -> {
                final long x = rec.getLong(0);
                final CharSequence sym = rec.getSymA(2);
                final String sStr = sym == null ? "" : sym.toString();
                bigAll.put(x).put('\t').put(x).put('\t').put(sStr).put('\n');
                if ("a".equals(sStr) || x % 1_000 == 0) {
                    bigFiltered.put(x).put('\t').put(x).put('\t').put(sStr).put('\t').put(x * 3).put('\n');
                }
            });
            final StringSink bigLimit = new StringSink();
            bigLimit.put("x\tv\n");
            // x in 1..400_000 with x % 3 == 1: x = 1 + 3*i for i = 0..133_333 (133_334 rows); LIMIT -5_000,-17 takes [total-5000, total-17)
            final int totalMod3 = 133_334;
            for (int i = totalMod3 - 5_000; i < totalMod3 - 17; i++) {
                final long x = 1L + i * 3L;
                bigLimit.put(x).put('\t').put(x).put('\n');
            }
            final StringSink allTypesDescTs = new StringSink();
            allTypesDescTs.put("ts\n");
            // ORDER BY ts DESC LIMIT -3_000 takes the last 3,000 of DESC = first 3,000 of ASC in reverse order
            final int take = Math.min(3_000, positiveIntTs.size());
            for (int i = take - 1; i >= 0; i--) {
                allTypesDescTs.put(positiveIntTs.get(i)).put('\n');
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(10, count(compiler, context, "SELECT * FROM table_partitions('all_types') WHERE isParquet"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertBatchParallel(compiler, context, "SELECT * FROM big", bigAll.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, v FROM big WHERE x % 3 = 1 LIMIT -5_000,-17", bigLimit.toString(), true);
            assertBatchParallel(compiler, context, "SELECT ts FROM all_types WHERE a_int > 0 ORDER BY ts DESC LIMIT -3_000", allTypesDescTs.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, v, s, x * 3 AS y FROM big WHERE s = 'a' OR x % 1_000 = 0", bigFiltered.toString(), true);
            context.changePageFrameSizes(100, 1_000);
            assertBatchParallel(compiler, context, "SELECT * FROM all_types", allTypesAll.toString(), true);
            assertBatchParallel(compiler, context, "SELECT * FROM all_types WHERE a_symbol LIKE '%a%' OR a_int > 0", allTypesFiltered.toString(), true);
            assertBatchParallel(compiler, context, "SELECT " + caseProjection() + " FROM all_types WHERE a_long % 3 = 0", allTypesCase.toString(), true);
        });
    }

    @Test
    public void testParallelScanWithOneWorker() throws Exception {
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(300_000))", context);
            final StringSink expected = new StringSink();
            expected.put("x\tv\ty\n");
            for (long x = 1; x <= 300_000; x++) {
                if (x % 7 != 0) {
                    expected.put(x).put('\t').put(x).put('\t').put(x + 1).put('\n');
                }
            }
            assertBatchParallel(compiler, context, "SELECT x, v, x + 1 AS y FROM big WHERE x % 7 <> 0", expected.toString(), true);
        });
    }

    @Test
    public void testParallelSelectiveFilterDoesNotYieldPerBatch() throws Exception {
        // with the clock still, no checking interval ends, so a driver yields its fiber for no batch the filter empties.
        // Explicit reads run on the driver: a driver that waits for a read of the pool parks and mounts again when the read
        // completes, and whether it waits depends on how fast the pool reads, a mount for each window it reads at most
        setCurrentMicros(0);
        readOnTheDriver();
        runParallel(2, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(409_600))", context);
            final FiberRuntime runtime = Objects.requireNonNull(engine.getMessageBus().getQueryParallelFiberDispatcher()).getRuntime();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final long mounts = runtime.getMountCount();
                Assert.assertEquals(0, count(compiler, context, "SELECT x FROM t WHERE x < 0"));
                Assert.assertTrue(runtime.getMountCount() - mounts < 10);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelSetMembershipWithoutScanDrivers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-set", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String operation : new String[]{"EXCEPT ALL", "INTERSECT", "UNION"}) {
                final String sql = "SELECT x % 37 k FROM long_sequence(20000) " + operation
                        + " SELECT x % 13 k FROM long_sequence(10000)";
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                final StringSink expected = new StringSink();
                expected.put("k\n");
                final int n = operation.equals("EXCEPT ALL") ? 20_000 : 37;
                for (int i = 1; i <= n; i++) {
                    final int k = i % 37;
                    if (!(operation.equals("EXCEPT ALL") && k < 13 || operation.equals("INTERSECT") && k >= 13)) {
                        expected.put(k).put('\n');
                    }
                }
                TestUtils.assertEquals(operation, sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                Assert.assertTrue(operation, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
            }
        });
    }

    @Test
    public void testParallelSetOperations() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x % 50_000 k, rnd_symbol('a', 'b', 'c', NULL) s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 7) % 60_000 k, rnd_symbol('b', 'd') s, timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_500_000) ts FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] tS = new String[200_000];
            final int[] tIdx = {0};
            scanTable(engine, context, "t", (rec, meta) -> {
                final CharSequence sym = rec.getSymA(1);
                tS[tIdx[0]++] = sym == null ? "" : sym.toString();
            });
            final String[] uS = new String[150_000];
            final int[] uIdx = {0};
            scanTable(engine, context, "u", (rec, meta) -> {
                final CharSequence sym = rec.getSymA(1);
                uS[uIdx[0]++] = sym == null ? "" : sym.toString();
            });
            // distinct k sets: t has all 0..49_999, u has all 0..59_999 (gcd(7, 60_000) = 1 and 150_000 > 60_000)
            final StringSink q0 = new StringSink();
            q0.put("k\n");
            for (int k = 0; k < 60_000; k++) {
                q0.put(k).put('\n');
            }
            final StringSink q1 = new StringSink();
            q1.put("k\ts\n");
            for (int i = 0; i < 200_000; i++) {
                final int k = (i + 1) % 50_000;
                if (k % 3 == 0) {
                    q1.put(k).put('\t').put(tS[i]).put('\n');
                }
            }
            for (int i = 0; i < 150_000; i++) {
                final int k = (int) (((i + 1L) * 7L) % 60_000L);
                if (k % 5 == 0) {
                    q1.put(k).put('\t').put(uS[i]).put('\n');
                }
            }
            final String q2 = "k\n";
            final StringSink q4 = new StringSink();
            q4.put("k\n");
            for (int k = 0; k < 50_000; k++) {
                q4.put(k).put('\n');
            }
            // pair set in u for (k, s) membership: pack s code (' '=0, 'a'=1, 'b'=2, 'c'=3, 'd'=4)
            final BitSet uPairs = new BitSet(60_000 * 5);
            for (int i = 0; i < 150_000; i++) {
                final int k = (int) (((i + 1L) * 7L) % 60_000L);
                final int sc = uS[i].isEmpty() ? 0 : uS[i].charAt(0) - 'a' + 1;
                uPairs.set(k * 5 + sc);
            }
            final StringSink q3 = new StringSink();
            q3.put("k\ts\n");
            final StringSink q5 = new StringSink();
            q5.put("k\ts\n");
            final BitSet tMinusU = new BitSet(50_000 * 5);
            for (int i = 0; i < 200_000; i++) {
                final int k = (i + 1) % 50_000;
                final int sc = tS[i].isEmpty() ? 0 : tS[i].charAt(0) - 'a' + 1;
                final int pair = k * 5 + sc;
                if (uPairs.get(pair)) {
                    q5.put(k).put('\t').put(tS[i]).put('\n');
                } else {
                    q3.put(k).put('\t').put(tS[i]).put('\n');
                    tMinusU.set(pair);
                }
            }
            final StringSink q7 = new StringSink();
            q7.put("k\ts\n");
            int q7Count = 0;
            for (int pair = tMinusU.nextSetBit(0); pair >= 0 && q7Count < 7; pair = tMinusU.nextSetBit(pair + 1)) {
                final int k = pair / 5;
                final int sc = pair % 5;
                q7.put(k).put('\t');
                if (sc > 0) {
                    q7.put((char) ('a' + sc - 1));
                }
                q7.put('\n');
                q7Count++;
            }
            // Q6: UNION ALL ORDER BY ts (stable merge: branch t precedes branch u on equal timestamps)
            final long tBase = MicrosTimestampDriver.floor("2024-01-01");
            final long uBase = tBase + 500_000L;
            final StringSink q6 = new StringSink();
            q6.put("k\tts\n");
            int ti = 0;
            int ui = 0;
            while (ti < 200_000 || ui < 150_000) {
                final long tTs = ti < 200_000 ? tBase + ti * 1_000_000L : Long.MAX_VALUE;
                final long uTs = ui < 150_000 ? uBase + ui * 1_500_000L : Long.MAX_VALUE;
                if (tTs <= uTs) {
                    q6.put((ti + 1) % 50_000).put('\t');
                    appendMicros(q6, tTs);
                    q6.put('\n');
                    ti++;
                } else {
                    q6.put(((ui + 1L) * 7L) % 60_000L).put('\t');
                    appendMicros(q6, uTs);
                    q6.put('\n');
                    ui++;
                }
            }
            assertBatchParallel(compiler, context, "SELECT k FROM t UNION SELECT k FROM u", q0.toString(), false);
            assertBatchParallel(compiler, context, "SELECT k, s FROM t WHERE k % 3 = 0 UNION ALL SELECT k, s FROM u WHERE k % 5 = 0", q1.toString(), false);
            assertBatchParallel(compiler, context, "SELECT k FROM t EXCEPT SELECT k FROM u", q2, false);
            assertBatchParallel(compiler, context, "SELECT k, s FROM t EXCEPT ALL SELECT k, s FROM u", q3.toString(), false);
            assertBatchParallel(compiler, context, "SELECT k FROM u INTERSECT SELECT k FROM t", q4.toString(), false);
            assertBatchParallel(compiler, context, "SELECT k, s FROM t INTERSECT ALL SELECT k, s FROM u", q5.toString(), false);
            assertBatchParallel(compiler, context, "SELECT k, ts FROM t UNION ALL SELECT k, ts FROM u ORDER BY ts", q6.toString(), true);
            assertBatchParallel(compiler, context, "SELECT * FROM (SELECT k, s FROM t EXCEPT SELECT k, s FROM u) ORDER BY k, s LIMIT 7", q7.toString(), true);
        });
    }

    @Test
    public void testParallelSetPartitionsStageKeyColumnsAddedAfterData() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT (x % 473)::int k, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(7000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT (x % 257)::int k, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(6000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY", context);
            // z holds no value in the partitions written before it was added, whose batches leave it absent
            for (String table : new String[]{"a", "b"}) {
                engine.execute("ALTER TABLE " + table + " ADD COLUMN z INT", context);
                engine.execute("INSERT INTO " + table + " SELECT (x % 300)::int, timestamp_sequence('2024-01-10', 60_000_000), (x % 3)::int "
                        + "FROM long_sequence(3000)", context);
            }
            final Set<Long> setA = new HashSet<>();
            final Set<Long> setB = new HashSet<>();
            for (int x = 1; x <= 7_000; x++) {
                setA.add((((long) (x % 473)) << 32) | (Numbers.INT_NULL & 0xffffffffL));
            }
            for (int x = 1; x <= 6_000; x++) {
                setB.add((((long) (x % 257)) << 32) | (Numbers.INT_NULL & 0xffffffffL));
            }
            for (int x = 1; x <= 3_000; x++) {
                final long pair = (((long) (x % 300)) << 32) | ((x % 3) & 0xffffffffL);
                setA.add(pair);
                setB.add(pair);
            }
            for (String op : new String[]{"UNION", "INTERSECT", "EXCEPT"}) {
                final Set<Long> result = new HashSet<>(setA);
                switch (op) {
                    case "UNION" -> result.addAll(setB);
                    case "INTERSECT" -> result.retainAll(setB);
                    default -> result.removeAll(setB);
                }
                long sumK = 0;
                long sumZ = 0;
                boolean hasZ = false;
                for (long pair : result) {
                    sumK += (int) (pair >>> 32);
                    final int z = (int) pair;
                    if (z != Numbers.INT_NULL) {
                        sumZ += z;
                        hasZ = true;
                    }
                }
                final String expected = "count\tsum\tsum1\n" + result.size() + '\t'
                        + (result.isEmpty() ? "null" : Long.toString(sumK)) + '\t'
                        + (hasZ ? Long.toString(sumZ) : "null") + '\n';
                final String sql = "SELECT count(), sum(k), sum(z) FROM (SELECT k, z FROM a " + op + " SELECT k, z FROM b)";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                try {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                assertRunsInDrivers(plan.toString(), 4, "|  0 | S0  | Group By");
                assertBatchParallel(compiler, context, sql, expected, true);
            }
        });
    }

    @Test
    public void testParallelSortTiesAcrossFramesAndIndexRows() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table t as (select x id, (x%2)::int k, case when x%2=0 then 'a' else 'b' end::symbol s,"
                    + " x::timestamp ts from long_sequence(12003)), index(s) timestamp(ts) partition by day bypass wal", context);
            engine.execute("insert into t values(15000,0,'a','1970-01-02')", context);
            context.changePageFrameSizes(512, 512);
            // Equal sort keys break ties by ascending (frameSerial, frameLocalRow) from the backward
            // 512-row frames (native cuts from hi down; parquet row groups align from 0 up).
            // Inner ORDER BY ts DESC LIMIT 6000 keeps:
            // - id % 5 <> 0: id in [4504, 12003] skipping multiples of 5 (15000 is excluded since 15000 % 5 == 0)
            // - s = 'b': odd id in [5, 12003]
            final String expFwdTop2 = "id\n2\n4\n";
            try {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.execute("alter table t convert partition to parquet list '1970-01-01'", context);
                    }
                    final String[][] preds = pass == 0
                            ? new String[][]{
                            {"id % 5 <> 0", "id\n11492\n11494\n", "id\n4829\n4831\n4833\n"},
                            {"s = 'b'", "id\n11493\n11495\n", "id\n223\n225\n227\n"}
                    }
                            : new String[][]{
                            {"id % 5 <> 0", "id\n11778\n11782\n", "id\n4601\n4603\n4607\n"},
                            {"s = 'b'", "id\n11777\n11779\n", "id\n507\n509\n511\n"}
                    };
                    for (String[] pred : preds) {
                        String rows = " from (select id, k, ts from t where " + pred[0] + " order by ts desc limit 6000) order by k";
                        assertBatchParallel(compiler, context, "select id" + rows + " limit 2", pred[1], true);
                        assertBatchParallel(compiler, context, "select id" + rows + " limit -3", pred[2], true);
                    }
                    assertBatchParallel(compiler, context, "select id from t where id % 5 <> 0 order by k limit 2", expFwdTop2, true);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParallelSubqueriesInExpressions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x * 1_000 x FROM long_sequence(200))", context);
            final StringSink exp0 = new StringSink();
            exp0.put("x\n");
            for (long x = 1; x <= 300_000; x++) {
                if (x > 199_000 || x < 1_000) {
                    exp0.put(x).put('\n');
                }
            }
            final StringSink exp1 = new StringSink();
            exp1.put("x\tk\n");
            for (long x = 3; x <= 300_000; x += 3) {
                exp1.put(x).put('\t').put(x > 100_500).put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT x FROM t WHERE x > (SELECT max(x) - 1_000 FROM u) OR x < (SELECT min(x) FROM u)", exp0.toString(), true);
            assertBatchParallel(compiler, context, "SELECT x, x > (SELECT avg(x) FROM u) k FROM t WHERE x % 3 = 0", exp1.toString(), true);
        });
    }

    @Test
    public void testParallelTemporalFrameLookupMatchesSweep() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 32);
        final TestWorkerPool pool = new TestWorkerPool("frame-lookup", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE m AS (
                        SELECT x id, (CASE WHEN x % 3 = 0 THEN NULL ELSE x % 257 END)::INT k, (x * 9000)::TIMESTAMP_NS ts
                        FROM long_sequence(12000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("""
                    CREATE TABLE s AS (
                        SELECT x id, (CASE WHEN x % 3 = 0 THEN NULL ELSE x % 257 END)::INT k, (x / 6 * 9 + 90)::TIMESTAMP ts
                        FROM long_sequence(45000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            context.changePageFrameSizes(32, 256);
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.printSql(compiler, context, "SELECT count() FROM m ASOF JOIN s ON (k) TOLERANCE 3U", actual);
                TestUtils.assertEquals("count\n12000\n", actual);
                Assert.assertEquals(launches, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
                for (int storage = 0; storage < 2; storage++) {
                    for (String kind : new String[]{"ASOF", "LT"}) {
                        for (String condition : new String[]{" ON (k) TOLERANCE 3U", " ON (k)", " TOLERANCE 3U", " TOLERANCE 1n", ""}) {
                            final String sql = "SELECT m.id, s.id, s.ts FROM m " + kind + " JOIN s" + condition;
                            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                            TestUtils.assertContains(actual, "Frame Lookup");
                            TestUtils.printSql(compiler, serial, sql.replace(" JOIN s", " JOIN (SELECT * FROM s LIMIT 45000) s"), expected);
                            TestUtils.printSql(compiler, context, sql, actual);
                            TestUtils.assertEquals(sql, expected, actual);
                        }
                    }
                    if (storage == 0) {
                        engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    }
                }
                for (String condition : new String[]{" ON (k) TOLERANCE 3U", " TOLERANCE 3U", " ON (k)", ""}) {
                    for (String master : new String[]{"m", "(SELECT * FROM m WHERE id % 3 = 0) m"}) {
                        final String sql = "SELECT m.id, s.id FROM " + master + " ASOF JOIN (SELECT * FROM s WHERE id % 4 = 0) s" + condition;
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                        TestUtils.assertContains(actual, "Frame Lookup");
                        TestUtils.assertContains(actual, "filter: id % 4 = 0");
                        TestUtils.printSql(compiler, serial, sql.replace("id % 4 = 0)", "id % 4 = 0 LIMIT 45000)"), expected);
                        TestUtils.printSql(compiler, context, sql, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelTemporalFrameLookupPausedAcrossMixedPartitions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 17)::int k, ('g' || (x % 3))::symbol sym, (x * 60000000)::timestamp ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 11)::int k, ('g' || (x % 3))::symbol sym, ('right' || x)::varchar payload, (x / 2 * 60000000)::timestamp ts FROM long_sequence(18000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-02', '1970-01-04'", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            context.changePageFrameSizes(64, 256);
            final StringSink explain = new StringSink();
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                final String[] joins = {"ASOF JOIN s ON (k) TOLERANCE 3m", "LT JOIN s TOLERANCE 2m", "ASOF JOIN s ON (k, sym)", "LT JOIN s ON (sym)"};
                for (int jIdx = 0; jIdx < joins.length; jIdx++) {
                    final String join = joins[jIdx];
                    final long[] expectedMatch = new long[9_000];
                    Arrays.fill(expectedMatch, Numbers.LONG_NULL);
                    final int[] lastByK = new int[11];
                    final int[][] lastByKSym = new int[11][3];
                    final int[] lastBySym = new int[3];
                    int lastAll = 0;
                    int sId = 1;
                    for (int mId = 1; mId <= 9_000; mId++) {
                        final long mTs = mId * 60_000_000L;
                        final boolean isLt = jIdx == 1 || jIdx == 3;
                        while (sId <= 18_000 && (isLt ? (sId / 2) * 60_000_000L < mTs : (sId / 2) * 60_000_000L <= mTs)) {
                            lastAll = sId;
                            lastByK[sId % 11] = sId;
                            lastBySym[sId % 3] = sId;
                            lastByKSym[sId % 11][sId % 3] = sId;
                            sId++;
                        }
                        final int mk = mId % 17;
                        final int ms = mId % 3;
                        final int match = switch (jIdx) {
                            case 0 ->
                                    mk < 11 && lastByK[mk] > 0 && mTs - (lastByK[mk] / 2) * 60_000_000L <= 180_000_000L ? lastByK[mk] : 0;
                            case 1 -> lastAll > 0 && mTs - (lastAll / 2) * 60_000_000L <= 120_000_000L ? lastAll : 0;
                            case 2 -> mk < 11 ? lastByKSym[mk][ms] : 0;
                            default -> lastBySym[ms];
                        };
                        expectedMatch[mId - 1] = match > 0 ? match : Numbers.LONG_NULL;
                    }
                    for (String order : new String[]{"", " ORDER BY m.ts DESC"}) {
                        final boolean isDesc = !order.isEmpty();
                        final String sql = "SELECT m.id, s.id, s.payload FROM m " + join + order;
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, explain);
                        TestUtils.assertContains(explain, "Frame Lookup");
                        try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                             RecordCursorFactory oracle = compiler.compile(sql, serial).getRecordCursorFactory();
                             RecordCursor cursor = plan.getCursor(context);
                             RecordCursor expected = oracle.getCursor(serial)) {
                            int rows = 0;
                            while (expected.hasNext()) {
                                Assert.assertTrue(sql, cursor.hasNext());
                                final int mId = isDesc ? 9_000 - rows : rows + 1;
                                final long expS = expectedMatch[mId - 1];
                                final String expPayload = expS == Numbers.LONG_NULL ? null : "right" + expS;
                                Assert.assertEquals(mId, expected.getRecord().getLong(0));
                                Assert.assertEquals(expS, expected.getRecord().getLong(1));
                                Assert.assertEquals(mId, cursor.getRecord().getLong(0));
                                Assert.assertEquals(expS, cursor.getRecord().getLong(1));
                                if (expPayload == null) {
                                    Assert.assertNull(cursor.getRecord().getVarcharA(2));
                                } else {
                                    TestUtils.assertEquals(expPayload, cursor.getRecord().getVarcharA(2));
                                }
                                TestUtils.assertEquals(expected.getRecord().getVarcharA(2), cursor.getRecord().getVarcharA(2));
                                if (++rows % 1301 == 0) {
                                    cursor.setDeliveryPaused(true);
                                    cursor.setDeliveryPaused(false);
                                }
                            }
                            Assert.assertFalse(sql, cursor.hasNext());
                            Assert.assertEquals(9000, rows);
                        }
                    }
                }
                // the batch engine reads a descending master in time order for ASOF JOIN
                final String descendingMaster = "SELECT l.id, s.id FROM (SELECT * FROM m ORDER BY ts DESC) l ASOF JOIN s";
                final StringSink expectedDescMaster = new StringSink();
                expectedDescMaster.put("id\tid1\n");
                for (int mId = 1; mId <= 9_000; mId++) {
                    final int match = Math.min(18_000, mId * 2 + 1);
                    expectedDescMaster.put(mId).put('\t').put(match).put('\n');
                }
                TestUtils.assertEquals(expectedDescMaster, printRows(compiler, context, "SELECT m.id, s.id FROM m ASOF JOIN s ORDER BY m.id", QueryEngine.BATCH));
                TestUtils.assertEquals(expectedDescMaster, printRows(compiler, context, descendingMaster + " ORDER BY l.id", QueryEngine.BATCH));
                TestUtils.assertEquals(expectedDescMaster, printRows(compiler, serial, descendingMaster + " ORDER BY l.id", QueryEngine.BATCH));
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelTemporalFrameLookupUsesOneSlaveSnapshot() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE s (k LONG, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO m SELECT 1, 10::TIMESTAMP FROM long_sequence(10000)", context);
            engine.execute("INSERT INTO s SELECT 1, 42, 10::TIMESTAMP FROM long_sequence(3000)", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT s.v FROM m ASOF JOIN s ON (k) TOLERANCE 1U LIMIT 1", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    engine.execute("INSERT INTO s VALUES (1, 43, 10)", context);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(42, cursor.getRecord().getInt(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(43, cursor.getRecord().getInt(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                engine.execute("ALTER TABLE s ADD COLUMN changed INT", context);
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> factory.getCursor(context));
                Assert.assertEquals(0, engine.getBusyReaderCount());
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelUnionAll() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x + 1_000_000 x, timestamp_sequence('2024-02-01', 1_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final StringSink exp0 = new StringSink();
            exp0.put("x\n");
            for (long x = 3; x <= 300_000; x += 3) {
                exp0.put(x).put('\n');
            }
            for (long x = 1; x <= 200_000; x++) {
                final long ux = x + 1_000_000L;
                if (ux % 5 == 0) {
                    exp0.put(ux).put('\n');
                }
            }
            final StringSink exp1 = new StringSink();
            exp1.put("x\n");
            for (long x = 299_991; x <= 300_000; x++) {
                exp1.put(x).put('\n');
            }
            for (long x = 1_000_001; x <= 1_000_010; x++) {
                exp1.put(x).put('\n');
            }
            assertBatchParallel(compiler, context, "SELECT x FROM t WHERE x % 3 = 0 UNION ALL SELECT x FROM u WHERE x % 5 = 0", exp0.toString(), true);
            assertBatchParallel(compiler, context, "SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u) LIMIT 299_990, 300_010", exp1.toString(), true);
            assertBatchParallel(compiler, context, "SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u) LIMIT 7", "x\n1\n2\n3\n4\n5\n6\n7\n", true);
        });
    }

    @Test
    public void testParallelUnionAllAggregates() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            for (int i = 0; i < 3; i++) {
                engine.execute("CREATE TABLE u" + i + " AS (SELECT ((x + " + i + ") % 137)::INT k, "
                        + "CASE WHEN x % 11 = 0 THEN NULL ELSE x + " + i + " END v, ((x + " + i + ") % 13)::VARCHAR::SYMBOL s FROM long_sequence(12000))", context);
            }
            final String rows = "(SELECT k,v FROM u0 WHERE v>0 UNION ALL SELECT k,v FROM u1 WHERE v>0 UNION ALL SELECT k,v FROM u2 WHERE v>0)";
            final String groups = "(SELECT k,count() n FROM u0 GROUP BY k UNION ALL SELECT k,count() n FROM u1 GROUP BY k "
                    + "UNION ALL SELECT k,count() n FROM u2 GROUP BY k)";
            final StringSink actual = new StringSink();
            final StringSink expected = new StringSink();
            context.changePageFrameSizes(128, 128);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                serial.setQueryEngine(QueryEngine.BATCH);
                final String byKey = "SELECT k,sum(v),count(v) FROM " + rows + " GROUP BY k";
                TestUtils.printSql(compiler, context, "EXPLAIN " + byKey, actual);
                // the drivers read the branches one after another and aggregate the rows of all of them in one partial state each
                Assert.assertEquals(actual.toString(), 1, occurrences(actual.toString(), "Partial Group By"));
                Assert.assertEquals(actual.toString(), 1, countPlanLines(actual.toString(), "Partial Group By", 4));
                Assert.assertEquals(actual.toString(), 3, countPlanLines(actual.toString(), "Table Scan", 4));
                final String global = "SELECT sum(v),min(v) FROM " + rows;
                TestUtils.printSql(compiler, context, "EXPLAIN " + global, actual);
                TestUtils.assertContains(actual, "Partial Group By");
                TestUtils.assertNotContains(actual, "Gather");
                final String size = "SELECT count() FROM " + rows.replace(" WHERE v>0", "");
                TestUtils.printSql(compiler, context, "EXPLAIN " + size, actual);
                TestUtils.assertNotContains(actual, "Partial Group By");
                final String count = "SELECT count() FROM " + rows;
                TestUtils.printSql(compiler, context, "EXPLAIN " + count, actual);
                TestUtils.assertContains(actual, "Partial Group By");
                TestUtils.assertNotContains(actual, "Gather");
                final String nested = "SELECT k,sum(n) FROM " + groups + " GROUP BY k";
                TestUtils.printSql(compiler, context, "EXPLAIN " + nested, actual);
                // the drivers that read the groups of the branches aggregate them, with no gather in between
                Assert.assertEquals(actual.toString(), 4, countPlanLines(actual.toString(), "Partial Group By", 4));
                TestUtils.assertNotContains(actual, "Gather");
                for (String sql : new String[]{byKey, global, nested, size, count, byKey.replace("FROM u1 WHERE v>0", "FROM u1 WHERE v<0"),
                        "SELECT k,first(v),last(v) FROM " + rows, "SELECT k,avg(v) FROM " + rows,
                        "SELECT s,sum(v) FROM " + rows.replace("k,v", "s,v"),
                        "SELECT k,sum(v) FROM (SELECT k,v::DOUBLE v FROM u0 UNION ALL SELECT k,v FROM u1 UNION ALL SELECT k,v FROM u2)"}) {
                    TestUtils.printSql(compiler, serial, sql, expected);
                    TestUtils.printSql(compiler, context, sql, actual);
                    // the groups of a GROUP BY without ORDER BY have no order
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelWholeWindowAveragesKeepFilteredPhysicalRowsAcrossReopen() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE bucket_avg AS (SELECT x id,
                    CASE WHEN x % 64 < 56 THEN NULL WHEN x % 64 = 56 THEN -1048576 ELSE (x % 7 - 3)::INT END k,
                    (x % 9)::STRING s, CASE WHEN x % 11 = 0 THEN NULL ELSE x::DOUBLE END v,
                    timestamp_sequence(0, 1000000) ts FROM long_sequence(32793)) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            for (String key : new String[]{"k", "s"}) {
                final boolean byK = "k".equals(key);
                for (String filter : new String[]{"", " WHERE id % 5 != 1"}) {
                    final boolean hasFilter = !filter.isEmpty();
                    final Map<Integer, double[]> stats = new HashMap<>();
                    for (int x = 1; x <= 32_793; x++) {
                        if (hasFilter && x % 5 == 1) {
                            continue;
                        }
                        final int partKey = byK ? (x % 64 < 56 ? Numbers.INT_NULL : x % 64 == 56 ? -1_048_576 : x % 7 - 3) : (x % 9);
                        final double[] acc = stats.computeIfAbsent(partKey, ignored -> new double[2]);
                        if (x % 11 != 0) {
                            acc[0] += x;
                            acc[1] += 1.0;
                        }
                    }
                    final StringSink expected = new StringSink();
                    expected.put("id\tavg\n");
                    for (int x = 1; x <= 32_793; x++) {
                        if (hasFilter && x % 5 == 1) {
                            continue;
                        }
                        final int partKey = byK ? (x % 64 < 56 ? Numbers.INT_NULL : x % 64 == 56 ? -1_048_576 : x % 7 - 3) : (x % 9);
                        final double[] acc = stats.get(partKey);
                        expected.put(x).put('\t').put(acc[1] == 0 ? "null" : Double.toString(acc[0] / acc[1])).put('\n');
                    }
                    final String sql = "SELECT id, avg(v) OVER (PARTITION BY " + key + ") FROM bucket_avg" + filter;
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                    assertBatchParallel(compiler, context, sql, expected.toString(), true);
                }
            }
        });
    }

    @Test
    public void testParallelWholeWindowIntegerRoutingKeepsSourceOrder() throws Exception {
        // each driver adds the values that it reads, so no sum here depends on the order of its additions
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ordered_slices AS (
                        SELECT x id, CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 17 - 8)::INT END k,
                            (x % 4 * 4096)::DOUBLE v,
                            timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(32793)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            for (String filter : new String[]{"", " WHERE id % 5 != 1"}) {
                final boolean hasFilter = !filter.isEmpty();
                final Map<Integer, LongList> idsByK = new HashMap<>();
                final Map<Integer, double[]> vSumByK = new HashMap<>();
                for (int x = 1; x <= 32_793; x++) {
                    if (hasFilter && x % 5 == 1) {
                        continue;
                    }
                    final int k = x % 17 == 0 ? Numbers.INT_NULL : x % 17 - 8;
                    idsByK.computeIfAbsent(k, ignored -> new LongList()).add(x);
                    final double[] acc = vSumByK.computeIfAbsent(k, ignored -> new double[3]);
                    final double v = (x % 4) * 4096.0;
                    acc[0] += v;
                    acc[1] += 1.0;
                    acc[2] = v; // last_value(v)
                }
                final StringSink expected = new StringSink();
                expected.put("id\tavg\tfirst_value\tlast_value\tnth_value\n");
                for (int x = 1; x <= 32_793; x++) {
                    if (hasFilter && x % 5 == 1) {
                        continue;
                    }
                    final int k = x % 17 == 0 ? Numbers.INT_NULL : x % 17 - 8;
                    final LongList ids = idsByK.get(k);
                    final double[] acc = vSumByK.get(k);
                    expected.put(x).put('\t')
                            .put(acc[0] / acc[1]).put('\t')
                            .put(ids.getQuick(0)).put('\t')
                            .put(acc[2]).put('\t')
                            .put(ids.size() >= 1_000 ? Long.toString(ids.getQuick(999)) : "null").put('\n');
                }
                final String sql = "SELECT id, avg(v) OVER (PARTITION BY k), first_value(id) OVER (PARTITION BY k),"
                        + " last_value(v) OVER (PARTITION BY k), nth_value(id, 1_000) OVER (PARTITION BY k) FROM ordered_slices" + filter;
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                assertBatchParallel(compiler, context, sql, expected.toString(), true);
            }
        });
    }

    @Test
    public void testParallelismExplainNodeStatesOneNote() {
        // the decision that notes an operation notes it once: a second note would contradict the first or hide it
        final ExplainNode node = new ExplainNode("Sample By").note("merges partial buckets in first-observation order");
        IllegalStateException failure = null;
        try {
            node.note("serial sample by reads the ordered input once");
        } catch (IllegalStateException e) {
            failure = e;
        }
        Assert.assertNotNull(failure);
        Assert.assertEquals("operation Sample By already has the note: merges partial buckets in first-observation order", failure.getMessage());
        Assert.assertEquals("merges partial buckets in first-observation order", node.getNote());
    }

    @Test
    public void testParallelismParallelSampleByFindsItsFirstObservation() throws Exception {
        // the drivers of a SAMPLE BY aligned to its first observation find that one themselves and put out the buckets
        // they find complete; it does not note what a serial SAMPLE BY notes, that it reads the ordered input once
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE par_sample AS (SELECT x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            final String sql = "SELECT ts, count() FROM par_sample SAMPLE BY 1m ALIGN TO FIRST OBSERVATION";
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + """
                    ----------------------------------------------------
                    | Id | Seg | Operation      | Table      | Workers |
                    ----------------------------------------------------
                    |  0 | S0  | Ordered Gather |            |       1 |
                    ----------------------------------------------------
                    |  1 | S1  | └─Sample By    |            |       4 |
                    |  2 | S1  |   └─Table Scan | par_sample |       4 |
                    ----------------------------------------------------
                    
                      1 - stride: 1m
                          keys: [ts]
                          values: [count()]
                          align: first observation
                    
                    Note
                      - operation 0 restores scan order for the result
                      - output ordered by ts
                    """), explainBatch(compiler, context, sql));
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink expected = new StringSink();
            expected.put("ts\tcount\n");
            for (int m = 0; m < 334; m++) {
                appendMicros(expected, baseTs + m * 60_000_000L);
                expected.put('\t').put(m < 333 ? 60 : 20).put('\n');
            }
            assertBatchParallel(compiler, context, sql, expected.toString(), true);
        });
    }

    @Test
    public void testParallelismWalApplicationRunsEachParallelShapeOnOneDriver() throws Exception {
        // the WAL apply job compiles the UPDATE of a WAL table again, in a context that applies the transaction in one
        // thread: each sub-query below runs a stage on four drivers for a context of four workers, a hash join, a
        // GROUP BY whose groups the join's drivers finalize in partitions, a window over partitions of its rows and the
        // scan under a sort, and in the WAL application every stage runs on one driver, a stage that would run on
        // several notes why, and the execution builds the key table of a join in one partition. A WAL UPDATE reads no
        // other table, so its sub-queries read the table itself. The joins' builds have enough rows, whose ids lie far
        // apart, that several tasks merge them
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE par_batch AS (SELECT x * 1_000_003 id, (x % 50)::INT k, ('i' || x)::SYMBOL s, ('k' || (x % 50))::SYMBOL g, 0L v,"
                    + " timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            parallelismApplyWal();
            final List<String> s0List = new ArrayList<>(100_000);
            final List<String> s2List = new ArrayList<>(150);
            final List<String> s3List = new ArrayList<>(184_000);
            final long[] totalByK = new long[50];
            for (int x = 1; x <= 200_000; x++) {
                final int k = x % 50;
                totalByK[k] += x * 1_000_003L;
                if (k < 25) {
                    s0List.add("i" + x);
                }
                if (x > 199_850) {
                    s2List.add("i" + x);
                }
                if (k > 3) {
                    s3List.add("i" + x);
                }
            }
            final List<String> s1List = new ArrayList<>(16);
            for (int k = 0; k < 50; k++) {
                if (totalByK[k] % 3 == 0) {
                    s1List.add("k" + k);
                }
            }
            Collections.sort(s0List);
            Collections.sort(s1List);
            Collections.sort(s2List);
            Collections.sort(s3List);
            final StringSink exp0 = new StringSink();
            exp0.put("s\n");
            for (String s : s0List) {
                exp0.put(s).put('\n');
            }
            final StringSink exp1 = new StringSink();
            exp1.put("g\n");
            for (String g : s1List) {
                exp1.put(g).put('\n');
            }
            final StringSink exp2 = new StringSink();
            exp2.put("s\n");
            for (String s : s2List) {
                exp2.put(s).put('\n');
            }
            final StringSink exp3 = new StringSink();
            exp3.put("s\n");
            for (String s : s3List) {
                exp3.put(s).put('\n');
            }
            // each sub-query, the symbol the UPDATE matches its rows by, the operation that runs on four drivers at four
            // workers, those that run on one in the WAL application and note why, and the sorted expected rows
            final String[][] shapes = {
                    {"SELECT a.s FROM %1$s a JOIN %1$s b ON a.id = b.id WHERE a.k < 25", "s", "Hash Join", "Hash Join", exp0.toString()},
                    {"SELECT g FROM (SELECT a.g, sum(b.id) total, sum(b.k::DECIMAL(4, 0)) ks FROM %1$s a JOIN %1$s b ON a.id = b.id GROUP BY a.g) WHERE total %% 3 = 0 AND ks >= 0", "g",
                            "Partial Group By", "Group By,Hash Join", exp1.toString()},
                    {"SELECT s FROM (SELECT s, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM %1$s) WHERE rn <= 3", "s",
                            "Cached Window", "Table Scan", exp2.toString()},
                    {"SELECT s FROM (SELECT s, k, id FROM %1$s WHERE k > 3 ORDER BY k DESC, id)", "s", "Table Scan", "Table Scan", exp3.toString()}
            };
            final String walNote = "runs on one driver as it applies a WAL transaction in one thread";
            // of the threads that merge the build of a join or the sorted rows of a window
            final AtomicReference<Thread> owner = new AtomicReference<>();
            final AtomicInteger merges = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, _, _) -> {
                merges.incrementAndGet();
                Assert.assertTrue(owner.get() == null || owner.get() == Thread.currentThread());
            });
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl query = TestUtils.createSqlExecutionCtx(engine, 4);
                    SqlExecutionContextImpl walApplication = new SqlExecutionContextImpl(engine, 4) {
                        @Override
                        public boolean isWalApplication() {
                            return true;
                        }
                    }.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext())
            ) {
                for (String[] shape : shapes) {
                    final String sql = String.format(shape[0], "par_batch");
                    try {
                        final String parallel = explainBatch(compiler, query, sql);
                        Assert.assertTrue(parallel, parallel.lines().anyMatch(line -> line.matches("\\|[ *]+\\d+ \\| S\\d+ +\\| [ │├└─]*" + shape[2] + " +\\|.*\\| +4 \\|")));
                        final String serial = explainBatch(compiler, walApplication, sql);
                        Assert.assertEquals(serial, 0, serial.lines().filter(line -> line.startsWith("|") && line.matches(".*\\| +[2-9] \\|$")).count());
                        for (String operation : shape[3].split(",")) {
                            assertJoinChainCoverageNote(serial, operation, walNote);
                        }
                        // the execution for the WAL application runs one driver, builds the table of a join on its thread and
                        // returns the expected rows
                        final String ordered = "SELECT * FROM (" + sql + ") ORDER BY 1";
                        final String expected = shape[4];
                        for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{query, walApplication}) {
                            TestUtils.assertEquals(expected, printRows(compiler, context, ordered, QueryEngine.BATCH));
                            merges.set(0);
                            owner.set(context == query ? null : Thread.currentThread());
                            final QueryEngine previousEngine2 = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (
                                    BatchMetrics metrics = BatchMetrics.open();
                                    RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                while (cursor.hasNext()) {
                                    // the rows compare above
                                }
                                Assert.assertEquals(context == query ? 5 : 1, metrics.get(PlanAnalysis.Metric.DRIVERS));
                            } finally {
                                context.setQueryEngine(previousEngine2);
                                owner.set(null);
                            }
                            Assert.assertEquals(sql, sql.contains(" JOIN ") || sql.contains(" OVER "), merges.get() > 0);
                        }
                    } catch (AssertionError e) {
                        throw new AssertionError(sql, e);
                    }
                }
            }
            // the WAL apply job of four workers applies the UPDATEs, whose sub-queries add to v a bit of their own
            final String[] updates = new String[shapes.length];
            for (int i = 0; i < shapes.length; i++) {
                updates[i] = "UPDATE %1$s SET v = v + " + (1 << i) + " WHERE " + shapes[i][1] + " IN (" + shapes[i][0] + ")";
            }
            final AtomicInteger generations = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    generations.incrementAndGet();
                }
            });
            final QueryEngine previousEngine = configuration.getSqlQueryEngine();
            final QueryEngine previousContextEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String update : updates) {
                    execute(String.format(update, "par_batch"));
                }
                generations.set(0);
                merges.set(0);
                parallelismApplyWal();
                Assert.assertTrue("the batch engine applied no UPDATE", generations.get() >= updates.length);
                Assert.assertTrue("no build merged its rows", merges.get() > 0);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                engine.getBatchTestHooks().setMergeObserver(null);
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, previousEngine.getName());
                sqlExecutionContext.setQueryEngine(previousContextEngine);
            }
            // of the 4,000 ids of each of the 50 keys: k < 25 holds for those of 25 keys; the ids of key k add up to 1,000,003
            // times 4,000 * k + 399,900,000 for k > 0, and 400,100,000 for key 0, a multiple of 3 for the 16 keys 3, 6, ..., 48;
            // three of each key come first by descending id; and k > 3 holds for those of 46 keys
            final StringSink summary = new StringSink();
            printBatchSql("SELECT sum(v & 1) joined, sum((v & 2) / 2) grouped, sum((v & 4) / 4) windowed, sum((v & 8) / 8) sorted FROM par_batch", summary);
            TestUtils.assertEquals("joined\tgrouped\twindowed\tsorted\n100000\t64000\t150\t184000\n", summary);
            // verify every row's updated bitmask directly against storage
            final int[] checkedRows = {0};
            scanTable(engine, sqlExecutionContext, "par_batch", (rec, meta) -> {
                final int x = ++checkedRows[0];
                final int k = x % 50;
                Assert.assertEquals(x * 1_000_003L, rec.getLong(0));
                Assert.assertEquals(k, rec.getInt(1));
                final long expectedV = (k < 25 ? 1L : 0L)
                        + (totalByK[k] % 3 == 0 ? 2L : 0L)
                        + (x > 199_850 ? 4L : 0L)
                        + (k > 3 ? 8L : 0L);
                Assert.assertEquals("row " + x, expectedV, rec.getLong(4));
            });
            Assert.assertEquals(200_000, checkedRows[0]);
        });
    }

    @Test
    public void testPendingAggregateNoStageSuspends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END";
            // the stage ahead of the aggregate computes each argument once per row; a key that is fixed for the
            // execution waits as well
            final String[] queries = {
                    "SELECT k, count_distinct(" + value + ") FROM w GROUP BY GROUPING SETS ((k), ()) ORDER BY k",
                    "SELECT wait_wal_table('waiting') b, count_distinct(" + value + ") FROM w GROUP BY b",
                    // v = 8 starts the second bucket
                    "SELECT ts, first((CASE WHEN test_latched_counter() AND (v <> 8 OR wait_wal_table('waiting')) THEN v END)::VARCHAR) "
                            + "FROM w SAMPLE BY 7U ALIGN TO FIRST OBSERVATION"
            };
            final StringSink sampleExpected = new StringSink();
            sampleExpected.put("ts\tfirst\n");
            for (int v = 1; v <= 100; v += 7) {
                appendMicros(sampleExpected, v);
                sampleExpected.put('\t').put(v).put('\n');
            }
            final String[] expected = {
                    "k\tcount_distinct\nnull\t100\n0\t33\n1\t34\n2\t33\n",
                    "b\tcount_distinct\ntrue\t100\n",
                    sampleExpected.toString()
            };
            assertBatchWaitSuspends(1, -1, queries, expected);
        });
    }

    @Test
    public void testPendingCancellationWhileSuspendedReleasesEverything() throws Exception {
        // the breaker resets before the cursor closes, while a driver waiting for a read would still hold its cancellation
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN w.v <> 4 OR wait_wal_table('waiting') THEN w.v END";
            // the aggregate and the bucketed aggregate, which repeat the interrupted call, a stage ahead of the window, and
            // the window join, suspended
            final String[] queries = {
                    "SELECT k, count_distinct(" + value + ") FROM w GROUP BY k ORDER BY k",
                    "SELECT ts, sum(" + value + ") FROM w SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                    "SELECT v, row_number() OVER (PARTITION BY " + value + " % 3 ORDER BY v DESC) FROM w",
                    "SELECT w.v, sum(CASE WHEN w.v <> 4 OR wait_wal_table('waiting') THEN u.v END) FROM w WINDOW JOIN u ON (k) "
                            + "RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING"
            };
            final StringSink rnExpected = new StringSink();
            rnExpected.put("v\trow_number\n");
            for (int k = 0; k < 3; k++) {
                int rn = 0;
                for (int v = 100; v >= 1; v--) {
                    if (v % 3 == k) {
                        rnExpected.put(v).put('\t').put(++rn).put('\n');
                    }
                }
            }
            final StringSink wjExpected = new StringSink();
            wjExpected.put("v\tsum\n");
            for (int v = 1; v <= 100; v++) {
                wjExpected.put(v).put('\t').put(v <= 3 ? v : 2 * v - 3).put('\n');
            }
            final String[] expected = {
                    "k\tcount_distinct\n0\t33\n1\t34\n2\t33\n",
                    "ts\tsum\n1970-01-01T00:00:00.000001Z\t5050\n",
                    rnExpected.toString(),
                    wjExpected.toString()
            };
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    for (boolean isCancelled : new boolean[]{false, true}) {
                        execute("INSERT INTO waiting VALUES (0)");
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
                                Assert.assertNotNull(sql, wait.get());
                                if (isCancelled) {
                                    breaker.cancel();
                                    final CairoException e = Assert.assertThrows(sql, CairoException.class, cursor::hasNext);
                                    Assert.assertTrue(sql, e.isCancellation());
                                }
                            } finally {
                                TaskWait.enter(previous);
                                breaker.reset();
                            }
                        }
                        // closing the suspended query, cancelled or not, released its readers and its memory
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        drainWalQueue();
                        final StringSink actual = new StringSink();
                        printBatchSql(sql, actual);
                        if (q == 2) {
                            TestUtils.assertEquals(sql, sortedRows(expected[q]), sortedRows(actual));
                        } else {
                            TestUtils.assertEquals(sql, expected[q], actual);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPendingFilterUnderAggregateProjectionSuspends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(5))");
            // the aggregate reads the rows of a projection over a filter that waits
            final String[][] queries = {
                    {"SELECT sum(y) FROM (SELECT x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting'))", "sum\n30\n"},
                    {"SELECT k, first(y), sum(y), count() FROM (SELECT x % 2 k, x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting')) GROUP BY k ORDER BY k",
                            "k\tfirst\tsum\tcount\n0\t4\t12\t2\n1\t2\t18\t3\n"},
                    {"SELECT k, sum(y) FROM (SELECT x % 2 k, x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting') LIMIT 4) GROUP BY k ORDER BY k",
                            "k\tsum\n0\t12\n1\t8\n"}
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String expected = query[1];
                    execute("INSERT INTO waiting VALUES (0)");
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
                        } finally {
                            TaskWait.enter(previous);
                        }
                        Assert.assertNotNull(sql, wait.get());
                        drainWalQueue();
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    final StringSink nonWaiting = new StringSink();
                    printBatchSql(sql, nonWaiting);
                    TestUtils.assertEquals(sql, expected, nonWaiting);
                }
            }
        });
    }

    @Test
    public void testPendingInjectionResumesEveryOperator() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE ot AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, ('k' || (x % 7))::SYMBOL k, x v, (x % 13)::INT i,
                            'z' || (x % 11) s
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE oi AS (
                        SELECT timestamp_sequence('2024-01-01', 1_500_000) ts, ('k' || (x % 5))::SYMBOL k, x w
                        FROM long_sequence(3_000)
                    ), INDEX(k) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            // the stage each query reaches is named after the operator the injected waits pause in front of and inside
            final String[] queries = {
                    // scan, filter and projection
                    "SELECT v, v * 2 d FROM ot WHERE v % 3 = 0 AND test_latched_counter()",
                    // keyed and global aggregates, an INT key the aggregation can partition
                    "SELECT k, count(), sum(v), count_distinct(i), first(v), last(s) FROM ot WHERE test_latched_counter() GROUP BY k ORDER BY k",
                    "SELECT count(), sum(v), max(s), approx_percentile(v::DOUBLE, 0.5) FROM ot",
                    "SELECT i, sum(v), min(s) FROM ot GROUP BY i ORDER BY i",
                    // aggregates that repeat the call a wait interrupts
                    "SELECT k, count_distinct(CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END) "
                            + "FROM ot GROUP BY k ORDER BY k",
                    "SELECT k, sum(CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END) FROM ot GROUP BY k ORDER BY k",
                    // set operations and a shared result
                    "SELECT DISTINCT k FROM ot ORDER BY k",
                    "SELECT i FROM ot WHERE v < 2_000 INTERSECT SELECT i FROM ot WHERE v > 4_000 ORDER BY i",
                    "SELECT i FROM ot WHERE v < 2_000 EXCEPT SELECT i FROM ot WHERE v > 4_990 ORDER BY i",
                    "SELECT v FROM ot WHERE v < 10 UNION ALL SELECT w FROM oi WHERE w < 10 ORDER BY v",
                    "SELECT v FROM ot WHERE v < 10 UNION SELECT w FROM oi WHERE w < 20 ORDER BY v",
                    "WITH c AS (SELECT k, sum(v) s FROM ot GROUP BY k) SELECT a.k, a.s, b.s FROM c a JOIN c b ON (k) ORDER BY a.k",
                    // index reads
                    "SELECT ts, w FROM oi WHERE k = 'k1' AND test_latched_counter()",
                    "SELECT DISTINCT k FROM oi ORDER BY k",
                    // hash joins, probe and unmatched build rows
                    "SELECT a.v, b.w FROM (ot WHERE v < 300) a JOIN (oi WHERE w < 100) b ON (k) ORDER BY a.v, b.w",
                    "SELECT a.v, b.w FROM (ot WHERE v < 300) a LEFT JOIN (oi WHERE w < 100) b ON a.k = b.k AND a.v > b.w ORDER BY a.v, b.w",
                    "SELECT a.v, b.w FROM (ot WHERE v < 30) a RIGHT JOIN (oi WHERE w < 100) b ON (k) ORDER BY b.w, a.v",
                    "SELECT a.v, b.w FROM (ot WHERE v < 30) a FULL JOIN (oi WHERE w < 50) b ON (k) ORDER BY a.v, b.w",
                    // temporal joins
                    "SELECT ot.v, oi.w FROM ot ASOF JOIN oi ON (k)",
                    "SELECT ot.v, oi.w FROM ot LT JOIN oi",
                    "SELECT ot.v, oi.w FROM ot SPLICE JOIN oi ON (k)",
                    "SELECT ot.v, h.offset, oi.w FROM ot HORIZON JOIN oi ON (k) LIST (0s, 1s) AS h",
                    "SELECT ot.v, sum(oi.w), count() FROM ot WINDOW JOIN oi ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING",
                    "SELECT ot.v, sum(CASE WHEN test_latched_counter() AND (oi.w <> 4 OR wait_wal_table('waiting')) THEN oi.w END) "
                            + "FROM ot WINDOW JOIN oi ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING",
                    // windows, streamed and over the retained input, and the stage ahead of a window that cannot resume a call
                    "SELECT v, sum(v) OVER (ORDER BY ts), row_number() OVER (PARTITION BY k ORDER BY v DESC), lag(v) OVER (PARTITION BY k ORDER BY ts) FROM ot",
                    "SELECT v, row_number() OVER (PARTITION BY CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END % 3 "
                            + "ORDER BY v DESC) FROM ot",
                    // sorts, limits and fills
                    "SELECT v, s FROM ot ORDER BY s, v DESC LIMIT 100",
                    "SELECT v FROM ot WHERE test_latched_counter() LIMIT -10",
                    "SELECT v FROM ot WHERE test_latched_counter() LIMIT 2_100, 2_200",
                    "SELECT ts, k, sum(v) FROM ot SAMPLE BY 10m FILL(PREV)",
                    "SELECT ts, sum(v) FROM ot SAMPLE BY 7m FILL(LINEAR)",
                    "SELECT ts, avg(v) FROM ot SAMPLE BY 3m ALIGN TO FIRST OBSERVATION",
                    "SELECT * FROM ot LATEST ON ts PARTITION BY k"
            };
            for (String sql : queries) {
                assertInjectedPendingMatches(sql);
            }
        });
    }

    @Test
    public void testPendingOrderSensitiveChainUnderAggregate() throws Exception {
        // the test counts the suspensions of its WAL waits, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(5))");
            final Rnd rnd = new Rnd(1, 2);
            final int[] r = new int[5];
            long totalSum = 0;
            int maxR = Integer.MIN_VALUE;
            for (int i = 0; i < 5; i++) {
                rnd.nextInt();
                r[i] = 1 + rnd.nextPositiveInt() % 1_000;
                totalSum += r[i];
                maxR = Math.max(maxR, r[i]);
            }
            // the aggregate reads a random projection, through a filter that waits or computing a value that waits, row by
            // row, and returns the deterministic rows for the same random seed
            final String[][] queries = {
                    {"SELECT sum(r), count() FROM (SELECT * FROM (SELECT rnd_int(1, 1_000, 0) r, x FROM seq) WHERE x <> 3 OR wait_wal_table('waiting'))",
                            "sum\tcount\n" + totalSum + "\t5\n"},
                    {"SELECT x % 2 k, sum(r), first(r) FROM (SELECT * FROM (SELECT rnd_int(1, 1_000, 0) r, x FROM seq) WHERE x <> 3 OR wait_wal_table('waiting')) ORDER BY k",
                            "k\tsum\tfirst\n0\t" + (r[1] + r[3]) + "\t" + r[1] + "\n1\t" + (r[0] + r[2] + r[4]) + "\t" + r[0] + "\n"},
                    // the random projection waits, and the aggregate reads its values as it computes them
                    {"SELECT sum(r), count(), max(r) FROM (SELECT CASE WHEN x <> 3 OR wait_wal_table('waiting') THEN rnd_int(1, 1_000, 0) END r FROM seq)",
                            "sum\tcount\tmax\n" + totalSum + "\t5\t" + maxR + "\n"}
            };
            final AtomicInteger polls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    polls.incrementAndGet();
                    drainWalQueue();
                }
            };
            final StringSink waits = new StringSink();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] query : queries) {
                    final String sql = query[0];
                    final String expected = query[1];
                    execute("INSERT INTO waiting VALUES (0)");
                    final int before = polls.get();
                    final StringSink actual = new StringSink();
                    context.setRandom(new Rnd(1, 2));
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            CursorPrinter.println(factory.getMetadata(), actual);
                            while (true) {
                                try {
                                    if (!cursor.hasNext()) {
                                        break;
                                    }
                                } catch (QueryPendingException e) {
                                    Assert.assertNotNull(sql, wait.getAndSet(null));
                                    waits.put("suspends ");
                                    drainWalQueue();
                                    continue;
                                }
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                    if (polls.get() > before) {
                        waits.put("polls ");
                    }
                    waits.put('|');
                    TestUtils.assertEquals(sql, expected, actual);
                    final StringSink nonWaiting = new StringSink();
                    sqlExecutionContext.setRandom(new Rnd(1, 2));
                    printBatchSql(sql, nonWaiting);
                    TestUtils.assertEquals(sql, expected, nonWaiting);
                }
            }
            // the filters resume below the projection, and the aggregate that reads the random values as it computes them
            // repeats the call a wait interrupts, the values the row computed memoized
            Assert.assertEquals("suspends |suspends |suspends |", waits.toString());
        });
    }

    @Test
    public void testPendingStageOfWindowThatFailsToBuildIsFreed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            // the frame of following rows makes the window compute the waiting argument in a stage, and lag then rejects
            // the offset it reads from a column
            final String sql = "SELECT v, lag(CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END, v) OVER (ORDER BY ts), "
                    + "sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM w";
            Assert.assertEquals((sql.indexOf("END, ") + 5) + ": offset must be a constant", compileFailure(sql, QueryEngine.BATCH));
        });
    }

    @Test(timeout = 60_000)
    public void testPendingWaitInOperatorThatCannotRepeatACallSuspends() throws Exception {
        // a consumer without a sink asks the breaker while a driver waits for a read, which this breaker takes for polling
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN test_latched_counter() AND (w.v <> 4 OR wait_wal_table('waiting')) THEN w.v END";
            final String slaveValue = "CASE WHEN test_latched_counter() AND (w.v <> 4 OR wait_wal_table('waiting')) THEN u.v END";
            // a window that cannot repeat a call that waits reads the values a stage ahead of it computed, and an aggregate
            // or a window join repeats only the call the wait interrupted: the wait suspends the query on its task wait
            // rather than polling, the suspended query returns the expected rows once the WAL applies, and it computes
            // what a run without the wait computes
            final String[] queries = {
                    "SELECT k, count_distinct(" + value + "), count_distinct(v::INT) FROM w GROUP BY k ORDER BY k",
                    "SELECT approx_percentile(" + value + "::DOUBLE, 0.5) FROM w",
                    "SELECT ts, count_distinct(" + value + ") FROM w SAMPLE BY 1s FILL(NULL)",
                    "SELECT ts, sum(" + value + ") FROM w SAMPLE BY 1s FILL(LINEAR)",
                    "SELECT ts, sum(" + value + ") FROM w SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                    // aggregates that read their arguments only for some rows repeat the call the wait interrupted
                    "SELECT ts, first(" + value + "), last(" + value + "), string_agg(" + value + "::VARCHAR, ',') FROM w SAMPLE BY 7U ALIGN TO FIRST OBSERVATION",
                    "SELECT w.v, count_distinct(" + slaveValue + ") FROM w HORIZON JOIN u ON (k) "
                            + "LIST (0s, 1s) AS h ORDER BY w.v",
                    "SELECT v, row_number() OVER (PARTITION BY " + value + " % 3 ORDER BY v DESC) FROM w",
                    "SELECT v, sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING), sum(" + value + ") OVER (ORDER BY ts) FROM w",
                    "SELECT v, lag(" + value + ", 1, v) OVER (ORDER BY ts), sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM w",
                    "SELECT v, row_number() OVER win, rank() OVER win FROM w WINDOW win AS (PARTITION BY " + value + " % 3 ORDER BY v DESC)",
                    "SELECT w.v, sum(" + slaveValue + ") FROM w WINDOW JOIN u ON (k) "
                            + "RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING",
                    "SELECT w.v, sum(u.v) FROM w WINDOW JOIN u ON w.k = u.k AND test_latched_counter() AND (u.v <> 4 OR wait_wal_table('waiting')) "
                            + "RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING",
                    // a wait at a later row of a window resumes the aggregate it interrupted, after the filter of the row
                    // and the aggregates before it
                    "SELECT w.v, count(), sum(CASE WHEN test_latched_counter() AND (u.v <> 5 OR wait_wal_table('waiting')) THEN u.v END), "
                            + "max(u.v) FROM w WINDOW JOIN u ON w.k = u.k AND test_latched_counter() "
                            + "RANGE BETWEEN 3 microsecond PRECEDING AND 3 microsecond FOLLOWING",
                    "SELECT w.v, sum(u.v) FROM w WINDOW JOIN u ON (k) RANGE BETWEEN (" + value + ") microsecond PRECEDING "
                            + "AND 1 microsecond FOLLOWING",
                    "SELECT w.v, sum(u.v) FROM w WINDOW JOIN u ON (k) RANGE BETWEEN 1 microsecond PRECEDING "
                            + "AND (" + value + ") microsecond FOLLOWING",
            };
            final DoubleHistogram hist = new DoubleHistogram(1_000, 1);
            hist.setAutoResize(true);
            for (int v = 1; v <= 100; v++) {
                hist.recordValue(v);
            }
            final StringSink q5 = new StringSink();
            q5.put("ts\tfirst\tlast\tstring_agg\n");
            for (int start = 1; start <= 100; start += 7) {
                final int end = Math.min(start + 6, 100);
                appendMicros(q5, start);
                q5.put('\t').put(start).put('\t').put(end).put('\t');
                for (int v = start; v <= end; v++) {
                    if (v > start) {
                        q5.put(',');
                    }
                    q5.put(v);
                }
                q5.put('\n');
            }
            final StringSink q6 = new StringSink();
            q6.put("v\tcount_distinct\n");
            final StringSink q8 = new StringSink();
            q8.put("v\tsum\tsum1\n");
            final StringSink q9 = new StringSink();
            q9.put("v\tlag\tsum\n");
            final StringSink q11 = new StringSink();
            q11.put("v\tsum\n");
            final StringSink q13 = new StringSink();
            q13.put("v\tcount\tsum\tmax\n");
            final StringSink q14 = new StringSink();
            q14.put("v\tsum\n");
            final StringSink q15 = new StringSink();
            q15.put("v\tsum\n");
            for (int v = 1; v <= 100; v++) {
                q6.put(v).put('\t').put(v >= 98 ? 1 : 2).put('\n');
                final long curAndNext = v + (v < 100 ? v + 1 : 0);
                q8.put(v).put('\t').put((double) curAndNext).put('\t').put((double) (v * (v + 1L) / 2)).put('\n');
                q9.put(v).put('\t').put(v == 1 ? 1 : v - 1).put('\t').put((double) curAndNext).put('\n');
                q11.put(v).put('\t').put(v <= 3 ? v : 2 * v - 3).put('\n');
                int cnt = 0;
                long s3 = 0;
                int mx = 0;
                for (int uv = v - 3; uv <= v + 3; uv += 3) {
                    if (uv >= 1 && uv <= 100) {
                        cnt++;
                        s3 += uv;
                        mx = uv;
                    }
                }
                q13.put(v).put('\t').put(cnt).put('\t').put(s3).put('\t').put(mx).put('\n');
                long precSum = 0;
                for (int uv = v; uv >= 1; uv -= 3) {
                    precSum += uv;
                }
                q14.put(v).put('\t').put(precSum).put('\n');
                long follSum = v >= 4 ? v - 3 : 0;
                final int hi = Math.min(100, 2 * v);
                for (int uv = v; uv <= hi; uv += 3) {
                    follSum += uv;
                }
                q15.put(v).put('\t').put(follSum).put('\n');
            }
            final StringSink q7 = new StringSink();
            q7.put("v\trow_number\n");
            final StringSink q10 = new StringSink();
            q10.put("v\trow_number\trank\n");
            for (int k = 0; k < 3; k++) {
                int rn = 0;
                for (int v = 100; v >= 1; v--) {
                    if (v % 3 == k) {
                        rn++;
                        q7.put(v).put('\t').put(rn).put('\n');
                        q10.put(v).put('\t').put(rn).put('\t').put(rn).put('\n');
                    }
                }
            }
            final String[] expectedRows = {
                    "k\tcount_distinct\tcount_distinct1\n0\t33\t33\n1\t34\t34\n2\t33\t33\n",
                    "approx_percentile\n" + hist.getValueAtPercentile(50.0) + "\n",
                    "ts\tcount_distinct\n1970-01-01T00:00:00.000000Z\t100\n",
                    "ts\tsum\n1970-01-01T00:00:00.000000Z\t5050\n",
                    "ts\tsum\n1970-01-01T00:00:00.000001Z\t5050\n",
                    q5.toString(),
                    q6.toString(),
                    q7.toString(),
                    q8.toString(),
                    q9.toString(),
                    q10.toString(),
                    q11.toString(),
                    q11.toString(),
                    q13.toString(),
                    q14.toString(),
                    q15.toString()
            };
            final AtomicInteger polls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    // only a wait that polls asks the breaker whether it may yield, which ends the query
                    polls.incrementAndGet();
                    cancel();
                    super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    execute("INSERT INTO waiting VALUES (0)");
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final StringSink actual = new StringSink();
                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(sql, QueryPendingException.class, () -> {
                                // a join that streams its rows puts out those before the one that waits
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                                }
                            });
                        } finally {
                            TaskWait.enter(previous);
                        }
                        Assert.assertNotNull(sql, wait.get());
                        drainWalQueue();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    Assert.assertEquals(sql, 0, polls.get());
                    // a run without the wait
                    final int calls = TestLatchedCounterFunctionFactory.getCount();
                    final StringSink nonWaiting = new StringSink();
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), nonWaiting);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), nonWaiting);
                        }
                    }
                    TestUtils.assertEquals(sql, nonWaiting, actual);
                    Assert.assertEquals(sql, TestLatchedCounterFunctionFactory.getCount() - calls, calls);
                    if (qi == 7 || qi == 10) {
                        TestUtils.assertEquals(sql, sortedRows(expectedRows[qi]), sortedRows(actual));
                    } else {
                        TestUtils.assertEquals(sql, expectedRows[qi], actual);
                    }
                }
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testPipelineClosesSourceAfterReleaseFailure() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException operatorFailure = new RuntimeException("operator release");
            final RuntimeException releaseFailure = new RuntimeException("source release");
            final RuntimeException closeFailure = new RuntimeException("close");
            final BatchSource source = failingSource(releaseFailure, closeFailure);
            final ObjList<BatchOperator> operators = new ObjList<>();
            operators.add(new RowCountOperator() {
                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    throw operatorFailure;
                }
            });
            final BatchPipeline pipeline = new BatchPipeline(source, operators);
            BatchOpen.openInPlace(pipeline, sqlExecutionContext);
            Assert.assertSame(operatorFailure, Assert.assertThrows(RuntimeException.class, pipeline::close));
            Assert.assertArrayEquals(new Throwable[]{releaseFailure, closeFailure}, operatorFailure.getSuppressed());
        });
    }

    @Test
    public void testPipelineSourceStackDepth() throws Exception {
        assertMemoryLeak(() -> {
            final BatchOperator pass = new RowCountOperator();
            final int[] depth = new int[2];
            for (int i = 0; i < depth.length; i++) {
                final int index = i;
                final ObjList<BatchOperator> stages = new ObjList<>();
                stages.setAll(i == 0 ? 1 : 64, pass);
                final BatchSource source = batchSource(new long[][]{{1, 2}}, () -> depth[index] = Thread.currentThread().getStackTrace().length);
                try (BatchPipeline pipeline = new BatchPipeline(source, stages)) {
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    Assert.assertTrue(pipeline.advance(batch -> Assert.assertEquals(1, batch.getRowCount())));
                }
            }
            Assert.assertTrue(depth[0] > 0);
            Assert.assertEquals(depth[0], depth[1]);
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT ts, a + 1 AS b FROM t WHERE a > 0", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [ts, a + 1 AS b]
                      1 - filter: a > 0
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT a, ts FROM t WHERE ts IN '2024-01'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | t     |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [2024-01-01, 2024-02-01)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM (SELECT a + 1 AS b, ts FROM t) WHERE b > 2", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Projection   |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - columns: [a + 1 AS b, ts]
                      1 - filter: a + 1 > 2
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testPlanCapacityDispatcherWorkersRunTheDriversThePlanDescribes() throws Exception {
        // a context of 4 shared query workers on an engine whose dispatcher has 4 workers plans 4 drivers, builds them and
        // launches them on the workers, with the expected rows
        assertMemoryLeak(() -> {
            planCapacityTables();
            final String[] expected = expectedPlanCapacityQueries(engine, sqlExecutionContext);
            try (
                    PlanCapacityWorkers workers = new PlanCapacityWorkers(4);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl parallel = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (int i = 0; i < PLAN_CAPACITY_QUERIES.length; i++) {
                    final String sql = PLAN_CAPACITY_QUERIES[i];
                    TestUtils.assertContains(sql, planCapacityPlan(compiler, parallel, sql), "|       4 |");
                    final long launches = workers.getLaunches();
                    planCapacityRun(compiler, parallel, sql, expected[i], 5);
                    Assert.assertTrue(sql, workers.getLaunches() > launches);
                }
            }
        });
    }

    @Test
    public void testPlanCapacityPoollessContextPlansTheOneDriverItRuns() throws Exception {
        // without a query dispatcher the owner runs the drivers of a segment in turn: a context of 4 shared query workers
        // plans, builds and runs one driver as a context of one worker does, with the expected rows, and holds the memory a
        // context of one worker holds
        assertMemoryLeak(() -> {
            Assert.assertNull(engine.getMessageBus().getQueryParallelFiberDispatcher());
            planCapacityTables();
            final String[] expected = expectedPlanCapacityQueries(engine, sqlExecutionContext);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = TestUtils.createSqlExecutionCtx(engine, 1);
                    SqlExecutionContextImpl poolless = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (int i = 0; i < PLAN_CAPACITY_QUERIES.length; i++) {
                    final String sql = PLAN_CAPACITY_QUERIES[i];
                    final String plan = planCapacityPlan(compiler, serial, sql);
                    TestUtils.assertEquals(sql, plan, planCapacityPlan(compiler, poolless, sql));
                    final long used = planCapacityRun(compiler, serial, sql, expected[i], 1);
                    Assert.assertEquals(sql, used, planCapacityRun(compiler, poolless, sql, expected[i], 1));
                }
            }
        });
    }

    @Test
    public void testPlanFusionSampleByAnchorsAtAnyAscendingTimestamp() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE samples AS (SELECT x v, timestamp_sequence('2024-01-01', 60_000_000) ts"
                    + " FROM long_sequence(240)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sample = "SELECT time, count() c, sum(v) s FROM (SELECT ";
            final String tail = " time, v FROM samples) TIMESTAMP(time) SAMPLE BY 30m ALIGN TO FIRST OBSERVATION";
            final String projected = sample + "ts" + tail;
            final String computed = sample + "dateadd('u', 1, ts)" + tail;
            // both timestamps ascend, one as the scan has it and one as the drivers compute it
            assertPlanLine(compiler, context, projected, "Sample By", 4);
            assertPlanLine(compiler, context, computed, "Sample By", 4);
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            final StringSink projectedExpected = new StringSink();
            projectedExpected.put("time\tc\ts\n");
            final StringSink computedExpected = new StringSink();
            computedExpected.put("time\tc\ts\n");
            for (int b = 0; b < 8; b++) {
                final long bucketTs = baseTs + b * 30L * 60_000_000L;
                final long sum = 30L * (60L * b + 31L) / 2L;
                appendMicros(projectedExpected, bucketTs);
                projectedExpected.put("\t30\t").put(sum).put('\n');
                appendMicros(computedExpected, bucketTs + 1L);
                computedExpected.put("\t30\t").put(sum).put('\n');
            }
            final String[][] cases = {
                    {projected, projectedExpected.toString()},
                    {computed, computedExpected.toString()}
            };
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String[] c : cases) {
                    TestUtils.assertEquals(c[0], c[1], printRows(compiler, serial, c[0], QueryEngine.BATCH));
                    TestUtils.assertEquals(c[0], c[1], printRows(compiler, context, c[0], QueryEngine.BATCH));
                }
            }
        });
    }

    @Test
    public void testPlansDecideExpressionsWithoutBuildingTheirFunctions() throws Exception {
        // the plan of a node decides what its expressions are from their bound calls and creates none of their functions,
        // which each execution creates as it builds the node: a random function's generator and a symbol pattern's match,
        // whose arguments the creation checks, fail at the same position with the same text under SELECT and
        // under EXPLAIN, at the top of a query and in a sub-query
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sp AS (SELECT x id, CASE WHEN x % 7 != 0 THEN 'v' || (x % 40) END::SYMBOL s, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            final String[] expressions = {
                    "s ~ '^v1'", "s !~ '2$'", "s LIKE 'v1%'", "s NOT LIKE '%3'", "s ILIKE 'V_'",
                    "s ~ '^v1' AND id % 3 = 0", "NOT (s LIKE 'v%' AND s ~ '9')"
            };
            for (int ei = 0; ei < expressions.length; ei++) {
                final String expression = expressions[ei];
                long cnt = 0;
                long sumId = 0;
                final StringSink tailExpected = new StringSink();
                tailExpected.put("id\tm\n");
                for (int id = 1; id <= 5_000; id++) {
                    final String s = id % 7 != 0 ? "v" + (id % 40) : null;
                    final boolean matched = switch (ei) {
                        case 0, 2 -> s != null && s.startsWith("v1");
                        case 1 -> s == null || !s.endsWith("2");
                        case 3 -> s == null || !s.endsWith("3");
                        case 4 -> s != null && s.length() == 2 && (s.charAt(0) == 'v' || s.charAt(0) == 'V');
                        case 5 -> s != null && s.startsWith("v1") && id % 3 == 0;
                        case 6 -> !(s != null && s.startsWith("v") && s.contains("9"));
                        default -> throw new AssertionError(ei);
                    };
                    if (matched) {
                        cnt++;
                        sumId += id;
                    }
                    if (id > 4_900) {
                        tailExpected.put(id).put('\t').put(matched).put('\n');
                    }
                }
                final StringSink subExpected = new StringSink();
                subExpected.put("id\n");
                for (int id = 100; id < cnt; id += 100) {
                    subExpected.put(id).put('\n');
                }
                assertBatchParallel(compiler, context, "SELECT count() c, sum(id) t FROM sp WHERE " + expression,
                        "c\tt\n" + cnt + "\t" + sumId + "\n", true);
                assertBatchParallel(compiler, context, "SELECT id, " + expression + " m FROM sp WHERE id > 4_900",
                        tailExpected.toString(), true);
                assertBatchParallel(compiler, context, "SELECT id FROM sp WHERE id < (SELECT count() FROM sp WHERE " + expression + ") AND id % 100 = 0",
                        subExpected.toString(), true);
            }
            final String[][] invalidExpressions = {
                    {"s ~ '['", expectedRegexError("[")},
                    {"s !~ 'a{'", expectedRegexError("a{")},
                    {"rnd_int(5, 1, 0) > 0", "invalid range"},
                    {"rnd_str(4, 2, 0) != 'a'", "invalid range"},
                    {"rnd_long(0, 3, -1) = 1", "invalid NULL rate"},
                    {"rnd_varchar(5, 1, 0) = 'a'", "invalid range"},
                    {"rnd_double_array(-1) = NULL", "invalid nDims"}
            };
            for (String source : new String[]{"SELECT id FROM sp WHERE %s", "SELECT id, %s v FROM sp", "SELECT id FROM sp WHERE id > (SELECT count() FROM sp WHERE %s)"}) {
                for (String[] invalid : invalidExpressions) {
                    final String expression = invalid[0];
                    final String expectedError = invalid[1];
                    final String sql = source.replace("%s", expression);
                    final int exprStart = sql.indexOf(expression);
                    final int exprEnd = exprStart + expression.length();
                    final ObjList<String> errors = new ObjList<>();
                    for (String prefix : new String[]{"", "EXPLAIN "}) {
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory ignored = compiler.compile(prefix + sql, context).getRecordCursorFactory()) {
                            Assert.fail(prefix + sql);
                        } catch (SqlException e) {
                            final int relPos = e.getPosition() - prefix.length();
                            Assert.assertTrue(prefix + sql + " pos=" + relPos, relPos >= exprStart && relPos <= exprEnd);
                            TestUtils.assertContains(prefix + sql, e.getFlyweightMessage(), expectedError);
                            errors.add(relPos + ": " + e.getFlyweightMessage());
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                    Assert.assertEquals(sql, errors.getQuick(0), errors.getQuick(1));
                }
            }
        });
    }

    @Test
    public void testResumeAggregatesOfWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
            // the wait interrupts the update of the window of w.v = 5 by its first slave row, u.v = 2, or of the window of
            // w.v = 4 by its last, u.v = 7, which first() does not read; the batch engine repeats the call that waits
            final String window = " FROM w WINDOW JOIN u ON (k) RANGE BETWEEN 3 microsecond PRECEDING AND 3 microsecond FOLLOWING";
            final StringSink lastExp = new StringSink();
            lastExp.put("v\tlast\n");
            final StringSink cdExp = new StringSink();
            cdExp.put("v\tcount_distinct\n");
            final StringSink saExp = new StringSink();
            saExp.put("v\tstring_agg\n");
            final StringSink maxExp = new StringSink();
            maxExp.put("v\tmax\n");
            final StringSink firstExp = new StringSink();
            firstExp.put("v\tfirst\n");
            for (int v = 1; v <= 60; v++) {
                int cnt = 0;
                int first = 0;
                int last = 0;
                String lexMax = null;
                saExp.put(v).put('\t');
                for (int uv = v - 3; uv <= v + 3; uv += 3) {
                    if (uv >= 1 && uv <= 60) {
                        if (cnt == 0) {
                            first = uv;
                        } else {
                            saExp.put(',');
                        }
                        cnt++;
                        last = uv;
                        final String s = Integer.toString(uv);
                        saExp.put(s);
                        if (lexMax == null || s.compareTo(lexMax) > 0) {
                            lexMax = s;
                        }
                    }
                }
                saExp.put('\n');
                lastExp.put(v).put('\t').put(last).put('\n');
                cdExp.put(v).put('\t').put(cnt).put('\n');
                maxExp.put(v).put('\t').put(lexMax).put('\n');
                firstExp.put(v).put('\t').put(first).put('\n');
            }
            final String[] callExpected = {
                    lastExp.toString(),
                    cdExp.toString(),
                    saExp.toString(),
                    maxExp.toString()
            };
            final List<String> queries = new ArrayList<>();
            final List<String> expected = new ArrayList<>();
            for (String condition : new String[]{"w.v <> 5 OR u.v <> 2", "w.v <> 4 OR u.v <> 7"}) {
                final String value = "CASE WHEN test_latched_counter() AND (" + condition + " OR wait_wal_table('waiting')) THEN u.v";
                final String[] calls = {
                        "last(" + value + "::VARCHAR END)",
                        "count_distinct(" + value + " END)",
                        "string_agg(" + value + "::VARCHAR END, ',')",
                        "max(" + value + "::STRING END)"
                };
                for (int i = 0; i < calls.length; i++) {
                    queries.add("SELECT w.v, " + calls[i] + window);
                    expected.add(callExpected[i]);
                }
                if (queries.size() == 4) {
                    queries.add("SELECT w.v, first(" + value + "::VARCHAR END)" + window);
                    expected.add(firstExp.toString());
                }
            }
            assertBatchWaitSuspends(1, -1, queries.toArray(new String[0]), expected.toArray(new String[0]));
        });
    }

    @Test
    public void testResumeAggregatesRepeatTheInterruptedCall() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE w AS (
                        SELECT x::TIMESTAMP ts, x v, x % 3 k, ('y' || (x % 4))::SYMBOL sy, rnd_char() ch, rnd_ipv4() ip, rnd_long256() l256,
                            rnd_uuid4() u, rnd_geohash(5) g1, rnd_geohash(15) g2, rnd_geohash(30) g4, rnd_geohash(60) g8
                        FROM long_sequence(60)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String[][] scannedCols = new String[60][12];
            final StringSink tmp = new StringSink();
            scanTable(engine, sqlExecutionContext, "w", (rec, meta) -> {
                final int row = (int) rec.getLong(1) - 1;
                for (int c = 3; c < 12; c++) {
                    tmp.clear();
                    CursorPrinter.printColumn(rec, meta, c, tmp);
                    scannedCols[row][c] = tmp.toString();
                }
            });
            // last row per k (0, 1, 2): v = 60 (idx 59), v = 58 (idx 57), v = 59 (idx 58)
            final int[] lastV = {60, 58, 59};
            // first row per k (0, 1, 2): v = 3 (idx 2), v = 1 (idx 0), v = 2 (idx 1)
            final int[] firstV = {3, 1, 2};
            // the wait interrupts the argument of the last row of group 2, v = 59, or of its first row, v = 2, after which the
            // stage that computes the arguments repeats that call; first() and last() of each type, arg_max() and arg_min()
            // of text and string_distinct_agg() of symbols read the values it computed
            final String[][] calls = {
                    {"last(", "v::VARCHAR", ")"}, {"last(", "v::STRING", ")"}, {"last(", "sy", ")"}, {"last(", "v % 2 = 0", ")"},
                    {"last(", "v::BYTE", ")"}, {"last(", "v::SHORT", ")"}, {"last(", "ch", ")"}, {"last(", "v::DATE", ")"},
                    {"last(", "v::TIMESTAMP", ")"}, {"last(", "ip", ")"}, {"last(", "l256", ")"}, {"last(", "u", ")"},
                    {"last(", "g1", ")"}, {"last(", "g2", ")"}, {"last(", "g4", ")"}, {"last(", "g8", ")"}, {"last(", "ARRAY[v::DOUBLE]", ")"},
                    {"arg_max(", "v::VARCHAR", ", v::DOUBLE)"}, {"arg_min(", "v::VARCHAR", ", -v)"},
                    {"string_distinct_agg(", "('z' || v)::SYMBOL", ", ',')"}, {"count_distinct(", "v::VARCHAR", ")"}
            };
            final String[] callExpected = new String[calls.length];
            for (int ci = 0; ci < calls.length; ci++) {
                final String fnName = calls[ci][0].substring(0, calls[ci][0].length() - 1);
                final StringSink sink = new StringSink();
                sink.put("k\t").put(fnName).put('\n');
                for (int k = 0; k < 3; k++) {
                    final int v = lastV[k];
                    final int idx = v - 1;
                    sink.put(k).put('\t');
                    switch (ci) {
                        case 0, 1, 4, 5, 17, 18 -> sink.put(v);
                        case 2 -> sink.put(scannedCols[idx][3]);
                        case 3 -> sink.put(v % 2 == 0);
                        case 6 -> sink.put(scannedCols[idx][4]);
                        case 7 -> DateFormatUtils.appendDateTime(sink, v);
                        case 8 -> appendMicros(sink, v);
                        case 9 -> sink.put(scannedCols[idx][5]);
                        case 10 -> sink.put(scannedCols[idx][6]);
                        case 11 -> sink.put(scannedCols[idx][7]);
                        case 12 -> sink.put(scannedCols[idx][8]);
                        case 13 -> sink.put(scannedCols[idx][9]);
                        case 14 -> sink.put(scannedCols[idx][10]);
                        case 15 -> sink.put(scannedCols[idx][11]);
                        case 16 -> sink.put('[').put((double) v).put(']');
                        case 19 -> {
                            boolean isFirst = true;
                            for (int vv = 1; vv <= 60; vv++) {
                                if (vv % 3 == k) {
                                    if (!isFirst) {
                                        sink.put(',');
                                    }
                                    sink.put('z').put(vv);
                                    isFirst = false;
                                }
                            }
                        }
                        case 20 -> sink.put(20);
                        default -> throw new AssertionError(ci);
                    }
                    sink.put('\n');
                }
                callExpected[ci] = sink.toString();
            }
            final List<String> queries = new ArrayList<>();
            final List<String> expected = new ArrayList<>();
            for (int ci = 0; ci < calls.length; ci++) {
                final String[] call = calls[ci];
                for (int row : new int[]{2, 59}) {
                    queries.add("SELECT k, " + call[0] + waitingValue(call[1], row) + call[2] + " FROM w GROUP BY k ORDER BY k");
                    expected.add(callExpected[ci]);
                }
            }
            final String[] firstExprs = {"v::VARCHAR", "sy", "u", "ARRAY[v::DOUBLE]"};
            for (int fi = 0; fi < firstExprs.length; fi++) {
                queries.add("SELECT k, first(" + waitingValue(firstExprs[fi], 2) + ") FROM w GROUP BY k ORDER BY k");
                final StringSink sink = new StringSink();
                sink.put("k\tfirst\n");
                for (int k = 0; k < 3; k++) {
                    final int v = firstV[k];
                    final int idx = v - 1;
                    sink.put(k).put('\t');
                    switch (fi) {
                        case 0 -> sink.put(v);
                        case 1 -> sink.put(scannedCols[idx][3]);
                        case 2 -> sink.put(scannedCols[idx][7]);
                        case 3 -> sink.put('[').put((double) v).put(']');
                        default -> throw new AssertionError(fi);
                    }
                    sink.put('\n');
                }
                expected.add(sink.toString());
            }
            // grouping sets, a key fixed for the execution that waits, and the buckets of a SAMPLE BY, the wait at the last
            // row of a group
            final String last = "last(" + waitingValue("v::VARCHAR", 59) + ")";
            queries.add("SELECT k, sy, " + last + ", count() FROM w GROUP BY ROLLUP(k, sy) ORDER BY k, sy");
            final StringSink rollupExp = new StringSink();
            rollupExp.put("k\tsy\tlast\tcount\nnull\t\t60\t60\n");
            for (int k = 0; k < 3; k++) {
                rollupExp.put(k).put("\t\t").put(lastV[k]).put("\t20\n");
                for (int s = 0; s < 4; s++) {
                    int lv = 0;
                    int cnt = 0;
                    for (int vv = 1; vv <= 60; vv++) {
                        if (vv % 3 == k && vv % 4 == s) {
                            lv = vv;
                            cnt++;
                        }
                    }
                    rollupExp.put(k).put("\ty").put(s).put('\t').put(lv).put('\t').put(cnt).put('\n');
                }
            }
            expected.add(rollupExp.toString());

            queries.add("SELECT k, " + last + " FROM w GROUP BY GROUPING SETS ((k), ()) ORDER BY k");
            expected.add("k\tlast\nnull\t60\n0\t60\n1\t58\n2\t59\n");

            queries.add("SELECT wait_wal_table('waiting') b, k, " + last + " FROM w GROUP BY b, k ORDER BY k");
            expected.add("b\tk\tlast\ntrue\t0\t60\ntrue\t1\t58\ntrue\t2\t59\n");

            final String lastOfBucket = "last(" + waitingValue("v::VARCHAR", 60) + ")";
            queries.add("SELECT ts, k, " + lastOfBucket + " FROM w SAMPLE BY 4U ALIGN TO FIRST OBSERVATION");
            final StringSink sbAlignExp = new StringSink();
            sbAlignExp.put("ts\tk\tlast\n");
            for (int b = 0; b < 15; b++) {
                final int start = 1 + 4 * b;
                final int[] bLast = new int[3];
                for (int vv = start; vv < start + 4; vv++) {
                    bLast[vv % 3] = vv;
                }
                for (int k = 0; k < 3; k++) {
                    appendMicros(sbAlignExp, start);
                    sbAlignExp.put('\t').put(k).put('\t').put(bLast[k]).put('\n');
                }
            }
            expected.add(sbAlignExp.toString());

            queries.add("SELECT ts, " + lastOfBucket + " FROM w SAMPLE BY 4U FILL(PREV)");
            final StringSink sbFillExp = new StringSink();
            sbFillExp.put("ts\tlast\n");
            for (int bucket = 0; bucket <= 60; bucket += 4) {
                final int lastRow = Math.min(bucket + 3, 60);
                appendMicros(sbFillExp, bucket);
                sbFillExp.put('\t').put(lastRow).put('\n');
            }
            expected.add(sbFillExp.toString());

            assertBatchWaitSuspends(1, -1, queries.toArray(new String[0]), expected.toArray(new String[0]));
        });
    }

    @Test
    public void testResumeCancellationWhileSuspendedReleasesEverything() throws Exception {
        // the breaker resets once the cursor closed: until then a driver that waits holds its cancellation
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k, (x % 3)::INT ki FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN w.v <> 5 OR wait_wal_table('waiting') THEN w.v::VARCHAR END";
            // grouping sets, a waiting key, a SAMPLE BY, a lazy chain, a window join and the partials of four drivers,
            // suspended in the update an aggregate repeats
            final String[] queries = {
                    "SELECT k, last(" + value + ") FROM w GROUP BY GROUPING SETS ((k), ()) ORDER BY k",
                    "SELECT wait_wal_table('waiting') b, k, count() FROM w GROUP BY b, k ORDER BY k",
                    "SELECT ts, last(" + value + ") FROM w SAMPLE BY 7U ALIGN TO FIRST OBSERVATION",
                    "SELECT k, last(r::VARCHAR) FROM (SELECT k, CASE WHEN v <> 5 OR wait_wal_table('waiting') THEN rnd_int(1, 1_000, 0) END r FROM w) ORDER BY k",
                    "SELECT w.v, last(CASE WHEN w.v <> 5 OR wait_wal_table('waiting') THEN u.v::VARCHAR END) FROM w WINDOW JOIN u ON (k) "
                            + "RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING",
                    "SELECT w.ki, count_distinct(" + value + ") FROM w JOIN (SELECT x::INT ki FROM long_sequence(3)) d ON (ki) GROUP BY w.ki ORDER BY w.ki",
                    "SELECT k, count_distinct(" + value + ") FROM w GROUP BY k ORDER BY k"
            };
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.changePageFrameSizes(10, 10);
                for (String sql : queries) {
                    for (boolean isCancelled : new boolean[]{false, true}) {
                        execute("INSERT INTO waiting VALUES (0)");
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        try (RecordCursorFactory factory = planCapacityPrepared(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                while (wait.get() == null) {
                                    try {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                    } catch (QueryPendingException e) {
                                        Assert.assertNotNull(sql, wait.get());
                                    }
                                }
                                if (isCancelled) {
                                    breaker.cancel();
                                    final CairoException e = Assert.assertThrows(sql, CairoException.class, cursor::hasNext);
                                    Assert.assertTrue(sql, e.isCancellation());
                                }
                            } finally {
                                TaskWait.enter(previous);
                            }
                        } finally {
                            breaker.reset();
                        }
                        // closing the suspended query, cancelled or not, released its readers and its memory
                        Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                        drainWalQueue();
                    }
                }
            }
        });
    }

    @Test
    public void testResumeInjectedWaitsAroundRepeatedCalls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE ot AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, ('k' || (x % 7))::SYMBOL k, x v, (x % 13)::INT i
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE oi AS (
                        SELECT timestamp_sequence('2024-01-01', 1_500_000) ts, ('k' || (x % 5))::SYMBOL k, x w FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final String value = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END";
            // the operators that repeat a call a wait interrupts, paused at every position of their pipelines
            final String[] queries = {
                    "SELECT k, last(" + value + "::VARCHAR), count_distinct(" + value + ") FROM ot GROUP BY ROLLUP(k, i) ORDER BY k, i",
                    "SELECT wait_wal_table('waiting') b, k, first(" + value + "::VARCHAR) FROM ot GROUP BY b, k ORDER BY k",
                    "SELECT ts, k, last(" + value + "::STRING), arg_max(" + value + "::VARCHAR, v) FROM ot SAMPLE BY 10m",
                    "SELECT i, count_distinct(" + value + "), sum(" + value + ") FROM ot GROUP BY i ORDER BY i",
                    "SELECT ot.v, last(CASE WHEN test_latched_counter() AND (oi.w <> 4 OR wait_wal_table('waiting')) THEN oi.w::VARCHAR END) "
                            + "FROM ot WINDOW JOIN oi ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING"
            };
            for (String sql : queries) {
                assertInjectedPendingMatches(sql);
            }
        });
    }

    @Test
    public void testResumeOrderSensitiveChainUnderKeyedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(12))");
            final String random = "SELECT x % 3 k, x, rnd_int(1, 1_000, 0) r FROM seq";
            final Rnd rnd = new Rnd(1, 2);
            final int[] r = new int[12];
            for (int i = 0; i < 12; i++) {
                rnd.nextInt();
                r[i] = 1 + rnd.nextPositiveInt() % 1_000;
            }
            final StringSink q0 = new StringSink();
            q0.put("k\tfirst\tlast\tcount_distinct\tmax\n");
            final StringSink q1 = new StringSink();
            q1.put("k\tsum\tlast\n");
            final StringSink q2 = new StringSink();
            q2.put("g\tmax\tcount\n");
            final StringSink q3 = new StringSink();
            q3.put("k\tlast\tmax\n");
            final IntHashSet allDistinct = new IntHashSet();
            for (int k = 0; k < 3; k++) {
                boolean hasFiltered = false;
                int firstF = 0;
                int lastF = 0;
                final IntHashSet distinctF = new IntHashSet();
                long sum = 0;
                int lastAll = 0;
                int maxAll = Integer.MIN_VALUE;
                int countAll = 0;
                for (int x = 1; x <= 12; x++) {
                    if (x % 3 == k) {
                        final int rv = r[x - 1];
                        allDistinct.add(rv);
                        sum += rv;
                        lastAll = rv;
                        maxAll = Math.max(maxAll, rv);
                        countAll++;
                        if (rv % 3 != 0) {
                            if (!hasFiltered) {
                                firstF = rv;
                                hasFiltered = true;
                            }
                            lastF = rv;
                            distinctF.add(rv);
                        }
                    }
                }
                if (hasFiltered) {
                    q0.put(k).put('\t').put(firstF).put('\t').put(lastF).put('\t').put(distinctF.size()).put("\t7\n");
                }
                q1.put(k).put('\t').put(sum).put('\t').put(lastAll).put('\n');
                q2.put(k).put('\t').put(maxAll).put('\t').put(countAll).put('\n');
                q3.put(k).put('\t').put(lastAll).put('\t').put(maxAll).put('\n');
            }
            final String q4 = "first\tcount_distinct\n" + r[0] + "\t" + allDistinct.size() + "\n";
            // the random values come row by row, and the aggregate reads them; a wait in a filter of the chain,
            // which drops some rows, resumes at that filter, and a wait in a value, a key or an argument resumes the call it
            // interrupted, the values the row computed memoized
            final String[] queries = {
                    "SELECT k, first(r), last(r::VARCHAR), count_distinct(r), max(7) FROM (" + random + ") "
                            + "WHERE (x <> 5 OR r < 0 OR wait_wal_table('waiting')) AND r % 3 <> 0 ORDER BY k",
                    "SELECT k, sum(r), last(s) FROM (SELECT k, r, CASE WHEN x <> 5 OR wait_wal_table('waiting') THEN r::VARCHAR END s FROM (" + random + ")) ORDER BY k",
                    "SELECT CASE WHEN x <> 5 OR wait_wal_table('waiting') THEN k END g, max(r), count() FROM (" + random + ") ORDER BY g",
                    "SELECT k, last(CASE WHEN test_latched_counter() AND (x <> 5 OR wait_wal_table('waiting')) THEN r END), max(r) FROM (" + random + ") ORDER BY k",
                    "SELECT first(r), count_distinct(CASE WHEN x <> 5 OR wait_wal_table('waiting') THEN r END) FROM (" + random + ")"
            };
            final String[] expected = {q0.toString(), q1.toString(), q2.toString(), q3.toString(), q4};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // the first two have an operation between the random values and the aggregate, which reads them as they come
                for (int i = 0; i < queries.length; i++) {
                    final StringSink plan = new StringSink();
                    printSql("EXPLAIN " + queries[i], plan);
                    Assert.assertEquals(plan.toString(), i < 2, plan.toString().contains("computes each value when an operation above it first reads it"));
                    TestUtils.assertNotContains(plan, "filter: x != 5");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchWaitSuspends(1, -1, queries, expected);
        });
    }

    @Test
    public void testResumeParallelAggregatesSuspendTheirDrivers() throws Exception {
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE p AS (
                        SELECT timestamp_sequence(0, 10_000_000) ts, x v, (x % 5)::INT ki, x % 7 k FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            // the wait interrupts the arguments of the driver that reads v = 1_501 and suspends that driver, the states of
            // the other drivers and its own intact
            final String value = waitingValue("v", 1_501);
            final String[][] queries = {
                    // the probe drivers aggregate in partial states, also a sum of a DECIMAL(4, 0), which can overflow
                    {"SELECT p.ki, count_distinct(" + value + "), sum(" + value + ") FROM p JOIN (SELECT x::INT ki FROM long_sequence(3)) d ON (ki) "
                            + "GROUP BY p.ki ORDER BY p.ki", "Partial Group By"},
                    {"SELECT p.ki, count_distinct(" + value + "), sum(" + value + "), sum(p.k::DECIMAL(4, 0)) FROM p JOIN (SELECT x::INT ki FROM long_sequence(3)) d ON (ki) "
                            + "GROUP BY p.ki", "Partial Group By"},
                    {"SELECT k, count_distinct(" + value + "), max(" + value + "::VARCHAR) FROM p GROUP BY k ORDER BY k", "Partial Group By"},
                    {"SELECT count_distinct(" + value + "), sum(" + value + ") FROM p", "Partial Group By"}
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.changePageFrameSizes(100, 100);
                for (String[] query : queries) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(engine, context, "EXPLAIN " + query[0], plan);
                    Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains(query[1]) && line.endsWith("4 |")));
                }
            }
            final long[] kiCnt = new long[5];
            final long[] kiSum = new long[5];
            final long[] kiKSum = new long[5];
            final long[] kCnt = new long[7];
            final String[] kLexMax = new String[7];
            for (int v = 1; v <= 2_000; v++) {
                final int ki = v % 5;
                final int k = v % 7;
                kiCnt[ki]++;
                kiSum[ki] += v;
                kiKSum[ki] += k;
                kCnt[k]++;
                final String vs = Integer.toString(v);
                if (kLexMax[k] == null || vs.compareTo(kLexMax[k]) > 0) {
                    kLexMax[k] = vs;
                }
            }
            final StringSink e0 = new StringSink();
            e0.put("ki\tcount_distinct\tsum\n");
            final StringSink e1 = new StringSink();
            e1.put("ki\tcount_distinct\tsum\tsum1\n");
            for (int ki = 1; ki <= 3; ki++) {
                e0.put(ki).put('\t').put(kiCnt[ki]).put('\t').put(kiSum[ki]).put('\n');
                e1.put(ki).put('\t').put(kiCnt[ki]).put('\t').put(kiSum[ki]).put('\t').put(kiKSum[ki]).put('\n');
            }
            final StringSink e2 = new StringSink();
            e2.put("k\tcount_distinct\tmax\n");
            for (int k = 0; k < 7; k++) {
                e2.put(k).put('\t').put(kCnt[k]).put('\t').put(kLexMax[k]).put('\n');
            }
            final String[] sql = new String[queries.length];
            for (int i = 0; i < queries.length; i++) {
                sql[i] = queries[i][0];
            }
            final String[] expected = {e0.toString(), e1.toString(), e2.toString(), "count_distinct\tsum\n2000\t2001000\n"};
            assertBatchWaitSuspends(4, 100, sql, expected);
        });
    }

    @Test
    public void testResumeWindowThatCannotResumeWithWaitingValueFixedForTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            final StringSink exp0 = new StringSink();
            exp0.put("v\tsum\tmax\n");
            final StringSink exp1 = new StringSink();
            exp1.put("v\tfirst_value\n");
            for (int v = 1; v <= 20; v++) {
                exp0.put(v).put('\t').put(v + (v < 20 ? v + 1 : 0)).put('\t').put(v == 1 ? 1 : 2).put('\n');
                exp1.put(v).put('\t').put(v).put('\n');
            }
            // the frame of following rows keeps the window from resuming a call, and the only value that waits is fixed for
            // the execution, which the window reads as it is: no stage computes anything ahead of the window
            assertBatch("SELECT v, sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING), "
                    + "max(CASE WHEN wait_wal_table('waiting') THEN k END) OVER (ORDER BY ts) FROM w", exp0.toString(), null);
            assertBatch("SELECT v, first_value(v) OVER (PARTITION BY wait_wal_table('waiting') ORDER BY ts "
                    + "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM w", exp1.toString(), null);
        });
    }

    @Test
    public void testReusesFactoryAfterNewDataAndRejectsStaleSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a * 2 AS b FROM t")) {
                assertFactory("b\n2\n", factory);
                execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 2)");
                assertFactory("b\n2\n4\n", factory);
                execute("ALTER TABLE t ADD COLUMN c INT");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "expectedMetadataVersion=0, actualMetadataVersion=1");
                }
            }
            try (RecordCursorFactory factory = select("SELECT a FROM t")) {
                execute("DROP TABLE t");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a dropped table");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                }
            }
        });
    }

    @Test
    public void testSchedDeliveryBlockOfAReadingConsumerStopsItsDrivers() throws Exception {
        // A consumer that holds a batch it cannot send blocks delivery on its transport wait, here after an earlier poll
        // left with a wait: each driver stops at its next batch boundary, well before the gather's window would stop
        // it, and goes on once the block ends.
        // Four drivers, so that each stops on a worker of its own.
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x FROM long_sequence(1_000_000))", context);
            context.changePageFrameSizes(100, 10_000);
            final Thread tester = Thread.currentThread();
            final AtomicInteger blocked = new AtomicInteger();
            final AtomicLong driverRows = new AtomicLong();
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            final AtomicBoolean isInjected = new AtomicBoolean();
            // the first two batches of the head morsel pass, so that the consumer has a batch to hold
            final long freeRows = 2L * BatchRuntime.BATCH_ROW_COUNT;
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (Thread.currentThread() != tester) {
                        driverRows.incrementAndGet();
                        if (rec.getLong(0) > freeRows && release.getCount() > 0) {
                            blocked.incrementAndGet();
                            try {
                                if (!release.await(30, TimeUnit.SECONDS)) {
                                    isGuardFired.set(true);
                                }
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    }
                    return true;
                }
            });
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (Thread.currentThread() == tester && isInjected.compareAndSet(false, true)) {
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
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT /*+ parallel(3) */ x FROM big WHERE test_latched_counter()", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                long rows = 0;
                try {
                    ResultBatch.Status status = result.poll();
                    Assert.assertEquals(ResultBatch.Status.PENDING, status);
                    while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                        final CountDownLatch fired = new CountDownLatch(1);
                        wait.get().arm(fired::countDown);
                        Assert.assertTrue(fired.await(30, TimeUnit.SECONDS));
                    }
                    Assert.assertEquals(ResultBatch.Status.READY, status);
                    // the consumer holds its batch and runs no driver, so every driver stops, as
                    // testSchedDeliveryBlockOfAWaitingConsumerKeepsItsDriversRunning describes
                    awaitDriversStopped(pool, blocked);
                    cursor.setDeliveryBlocked(true);
                    final long rowsAtBlock = driverRows.get();
                    release.countDown();
                    awaitDriversParked(pool);
                    Assert.assertTrue(driverRows.get() - rowsAtBlock + " rows after the block",
                            driverRows.get() - rowsAtBlock <= 4L * BatchRuntime.BATCH_ROW_COUNT);
                    cursor.setDeliveryBlocked(false);
                    for (; status != ResultBatch.Status.END; status = result.poll()) {
                        if (status == ResultBatch.Status.PENDING) {
                            final CountDownLatch fired = new CountDownLatch(1);
                            wait.get().arm(fired::countDown);
                            Assert.assertTrue(fired.await(30, TimeUnit.SECONDS));
                        } else {
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            rows += result.remaining();
                            result.skip(result.remaining());
                        }
                    }
                } finally {
                    release.countDown();
                    TaskWait.enter(previous);
                }
                Assert.assertTrue(isInjected.get());
                Assert.assertFalse(isGuardFired.get());
                Assert.assertEquals(1_000_000, rows);
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testSchedDeliveryBlockOfAWaitingConsumerKeepsItsDriversRunning() throws Exception {
        // A protocol that parks on the consumer's wait blocks delivery as it parks, as HTTP and QWP do on every park: the
        // drivers the consumer waits for must go on, or only the periodic control check would end the wait.
        // Four drivers, so that each stops on a worker of its own.
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x FROM long_sequence(1_000_000))", context);
            context.changePageFrameSizes(100, 10_000);
            final Thread tester = Thread.currentThread();
            final AtomicInteger blocked = new AtomicInteger();
            final CountDownLatch firstBlocked = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    try {
                        if (Thread.currentThread() != tester) {
                            if (release.getCount() > 0) {
                                blocked.incrementAndGet();
                                firstBlocked.countDown();
                                if (!release.await(30, TimeUnit.SECONDS)) {
                                    isGuardFired.set(true);
                                }
                            }
                        } else if (!firstBlocked.await(30, TimeUnit.SECONDS)) {
                            // the consumer runs the drivers whose fibers have not started, so it reads its first row
                            // once a driver has stopped on a fiber: it cannot run the whole scan itself
                            isGuardFired.set(true);
                        }
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT /*+ parallel(3) */ x FROM big WHERE test_latched_counter()", context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                long rows = 0;
                try {
                    // The consumer waits once every driver has stopped: in the middle of a batch on a fiber, or parked
                    // behind the gather's window, as far as the consumer takes a driver whose fiber has not started yet.
                    // Nothing can make progress then until the release, so a wait armed with no progress since its poll
                    // fires only when the drivers go on.
                    ResultBatch.Status status;
                    CountDownLatch armed;
                    do {
                        while ((status = result.poll()) == ResultBatch.Status.READY) {
                            rows += result.remaining();
                            result.skip(result.remaining());
                        }
                        Assert.assertEquals(ResultBatch.Status.PENDING, status);
                        armed = new CountDownLatch(1);
                        wait.get().arm(armed::countDown);
                        awaitDriversStopped(pool, blocked);
                    } while (armed.getCount() == 0);
                    cursor.setDeliveryBlocked(true);
                    release.countDown();
                    Assert.assertTrue(armed.await(30, TimeUnit.SECONDS));
                    int timerWakes = wait.get().getReason() == FiberWaitCoordinator.REASON_TIMER ? 1 : 0;
                    while ((status = result.poll()) == ResultBatch.Status.PENDING) {
                        final CountDownLatch fired = new CountDownLatch(1);
                        wait.get().arm(fired::countDown);
                        Assert.assertTrue(fired.await(30, TimeUnit.SECONDS));
                        if (wait.get().getReason() == FiberWaitCoordinator.REASON_TIMER) {
                            Assert.assertTrue("the drivers stopped while their consumer waited for them", ++timerWakes < 3);
                        }
                    }
                    Assert.assertEquals(ResultBatch.Status.READY, status);
                    cursor.setDeliveryBlocked(false);
                    for (; status != ResultBatch.Status.END; status = result.poll()) {
                        if (status == ResultBatch.Status.PENDING) {
                            final CountDownLatch fired = new CountDownLatch(1);
                            wait.get().arm(fired::countDown);
                            Assert.assertTrue(fired.await(30, TimeUnit.SECONDS));
                        } else {
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            rows += result.remaining();
                            result.skip(result.remaining());
                        }
                    }
                } finally {
                    release.countDown();
                    TaskWait.enter(previous);
                }
                Assert.assertFalse(isGuardFired.get());
                Assert.assertEquals(1_000_000, rows);
            } finally {
                context.setQueryEngine(previousEngine);
                context.restoreToDefaultPageFrameSizes();
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testSegmentFailedMorselReleasesItsPagesInEachDelivery() throws Exception {
        // a morsel that fails while its driver holds the decompressed pages of its decode window lets go of them as the
        // driver leaves the morsel, whatever delivers the segment's output: an ordered gather to the result, and the local
        // sinks of the partial groups over an index scan and a table scan. Each consumer raises the morsel's error, no
        // driver keeps a page while the cursor is open, and the next execution returns the expected rows
        // {query, the plan line of its delivery, expected rows}
        final String[][] deliveries = {
                {"SELECT id, v FROM t", "Ordered Gather", expectedSegmentFailureSelectIdV()},
                {"SELECT count(v) FROM t WHERE s = 'k1'", "Partial Group By |       |       4 |\n|* 2 | S1  |   └─Index Scan", "count\n14287\n"},
                {"SELECT count(v), max(id) FROM t", "Partial Group By", "count\tmax\n100001\t100001\n"}
        };
        runParallel(4, (engine, compiler, context) -> {
            createSegmentFailureTable(engine, context);
            for (String[] delivery : deliveries) {
                TestUtils.assertContains(delivery[0], explainBatch(compiler, context, delivery[0]), delivery[1]);
                // the drivers of four workers, and that of the query's thread
                assertBatchSegmentFailedMorselReleasesItsPages(engine, compiler, context, delivery[0], delivery[2], 5);
            }
        });
    }

    @Test
    public void testSegmentFailedMorselReleasesItsPagesOnTheOwnersThread() throws Exception {
        // the one driver of an execution without workers runs on the owner's thread and hands it one batch at a time, see
        // testSegmentFailedMorselReleasesItsPagesInEachDelivery
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                createSegmentFailureTable(engine, sqlExecutionContext);
                assertBatchSegmentFailedMorselReleasesItsPages(engine, compiler, sqlExecutionContext, "SELECT id, v FROM t", expectedSegmentFailureSelectIdV(), 1);
            }
        });
    }

    @Test
    public void testSegmentFrameLookupsAdmitTheirParquetFrames() throws Exception {
        // the drivers of an ASOF and of a HORIZON JOIN on a 64-byte VARCHAR key over a Parquet slave of 1M rows in
        // 36,000-row row groups admit the decoded frames of their lookups as decode pages, which they hold until they
        // leave their morsels, so under a limit fewer drivers hold whole decoded frames at once: at 16 MiB the head of
        // the ordered gather decodes while the others wait, and at 24 MiB as well. Before, each driver held about two
        // decoded frames, and the ASOF needed 61.6 MB on 4 workers. Without a limit no driver waits for frame pages.
        // Over a Parquet master too, a driver whose lookups hold frames decodes the windows of its morsel as the head does
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final StringSink asofExpected = new StringSink();
            asofExpected.put("id\tid1\n");
            final StringSink horizonExpected = new StringSink();
            horizonExpected.put("id\toffset\tid1\n");
            for (long mId = 1; mId <= 100_000L; mId++) {
                final long mTsRel = 5_000_000L + (mId - 1L) * 1_000_000L;
                final long targetRem = (mId * 7L) % 5_000L;
                final long maxQ0 = Math.min(1_000_000L, 1L + mTsRel / 100_000L);
                final long match0 = maxQ0 - ((maxQ0 % 5_000L - targetRem + 5_000L) % 5_000L);
                asofExpected.put(mId).put('\t');
                if (match0 >= 1L) {
                    asofExpected.put(match0);
                } else {
                    asofExpected.put("null");
                }
                asofExpected.put('\n');
                for (long offset : new long[]{-1_000_000L, 0L}) {
                    final long maxQ = Math.min(1_000_000L, 1L + (mTsRel + offset) / 100_000L);
                    final long match = maxQ - ((maxQ % 5_000L - targetRem + 5_000L) % 5_000L);
                    horizonExpected.put(mId).put('\t').put(offset).put('\t');
                    if (match >= 1L) {
                        horizonExpected.put(match);
                    } else {
                        horizonExpected.put("null");
                    }
                    horizonExpected.put('\n');
                }
            }
            final String[] expectedRows = {asofExpected.toString(), horizonExpected.toString()};
            for (int si = 0; si < SEGMENT_FRAME_LOOKUP_SHAPES.length; si++) {
                final String[] shape = SEGMENT_FRAME_LOOKUP_SHAPES[si];
                final String sql = shape[0];
                assertPlanLine(compiler, context, sql, shape[1], 4);
                for (long limit : new long[]{16L << 20, 24L << 20}) {
                    assertBatchMemoryFloorAt(compiler, context, sql, expectedRows[si], limit);
                }
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    final PlanAnalysis limited = memoryFloorRows(factory, context, 16L << 20, rows);
                    Assert.assertNotNull(sql, limited);
                    Assert.assertTrue(sql, limited.getMetric(PlanAnalysis.Metric.PAGE_WAITS) > 0);
                    final PlanAnalysis unlimited = memoryFloorRows(factory, context, 0, rows);
                    Assert.assertNotNull(sql, unlimited);
                    Assert.assertEquals(sql, 0, unlimited.getMetric(PlanAnalysis.Metric.PAGE_WAITS));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertBatchMemoryFloorAt(compiler, context, SEGMENT_FRAME_LOOKUP_SHAPES[0][0], expectedRows[0], 24L << 20);
        });
    }

    @Test
    public void testSegmentHookCountsAndResumesAfterWaits() throws Exception {
        // under a query memory limit, a LIMIT from the end that reads no tail counts the rows its input passes on: it reads
        // them through the segment's delivery to their end, starts them over and skips to the tail. The segment counts
        // the rows of its drivers' filter for a LIMIT that reads it directly, and the LIMIT's pipeline counts those of
        // the stages before the LIMIT, here a fetch of the rows a key-ordered index read found and the residual after
        // it. A wait before the source read, a stage or the consumer of the count resumes it with the rows it counted
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 2))::SYMBOL s, timestamp_sequence(0, 100_000) ts "
                    + "FROM long_sequence(100_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(1_000, 1_000);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            try {
                // {query, its first id, the step between its ids}: the 33,333 multiples of 3 hold 40,002 at row 13,333;
                // k0 holds the even ids and comes first in key order, so row 80,000 is k1's 30,000th, 60,001
                final Object[][] shapes = {
                        {"SELECT id FROM t WHERE id % 3 = 0 LIMIT -20_000, -19_997", 40_002L, 3L},
                        {"SELECT id FROM t WHERE ts IN '1970-01-01' AND s IN ('k0','k1') AND id > 0 ORDER BY s, ts LIMIT -20_000, -19_997", 60_001L, 2L}
                };
                for (Object[] shape : shapes) {
                    final String sql = (String) shape[0];
                    final StringSink expected = new StringSink();
                    expected.put("id\n");
                    for (int i = 0; i < 3; i++) {
                        expected.put((long) shape[1] + i * (long) shape[2]).put('\n');
                    }
                    final StringSink actual = new StringSink();
                    pollPendingRows(sql, null, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                    assertInjectedPendingMatches(sql);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testSegmentHookRejectsAnOperatorThatEndsEarlyInADriver() throws Exception {
        // a driver runs its stages over each morsel to its end and never finishes them, so a segment rejects, as it builds
        // its drivers, an operator that may end its output early: by an exception, in a production build too, which
        // leaves the source and the operators to the caller. The same stage without an early end runs in a driver
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final long[][] batches = {{1, 10, 2, 20}, {3, 30}};
            final ObjList<BatchOperator> ending = new ObjList<>();
            ending.add(new SegmentHookStage(true));
            try (BatchSource source = batchSource(batches)) {
                try {
                    DriverSegment.ofBatches(configuration, source, metadata, ending).close();
                    Assert.fail("a driver ran an operator that ends early");
                } catch (IllegalArgumentException e) {
                    TestUtils.assertContains(e.getMessage(), "a driver cannot run an operator that ends its output early [operator=SegmentHookStage]");
                }
            } finally {
                Misc.freeObjList(ending);
            }
            final ObjList<BatchOperator> passing = new ObjList<>();
            passing.add(new SegmentHookStage(false));
            final LongList ids = new LongList();
            try (DriverSegment segment = DriverSegment.ofBatches(configuration, batchSource(batches), metadata, passing); BatchRecord record = new BatchRecord()) {
                BatchOpen.openInPlace(segment, sqlExecutionContext);
                BatchView batch;
                while ((batch = segment.next()) != null) {
                    record.of(batch);
                    for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                        record.setRow(row);
                        ids.add(record.getLong(1));
                    }
                }
                CairoException.rethrowCleanupFailure(segment.release(null));
            }
            Assert.assertEquals("[10,20,30]", ids.toString());
        });
    }

    @Test
    public void testSegmentShapeFrameRowIdsReachTheirReaders() throws Exception {
        // the frame row ids of a scan's rows reach the stages that read them, which the plan requests from the scan and
        // checks from the traits of the stages before them as it describes the reader: the partial aggregates of first()
        // and last(), behind a filter and the SAMPLE BY bucket of each row, and a sort over a backward scan, which orders
        // the rows by their ids within its keys, behind the filter and the projection of the drivers and a LIMIT
        final StringSink e0 = new StringSink();
        e0.put("ts\tfirst\tlast\n");
        final StringSink e1 = new StringSink();
        e1.put("ts\tfirst\tlast\n");
        for (int b = 0; b * 600 < 20_000; b++) {
            final int startId = b * 600 + 1;
            final int endId = Math.min(20_000, (b + 1) * 600);
            final long bucketTs = b * 600_000_000L;
            appendMicros(e0, bucketTs);
            e0.put('\t').put((startId * 7L) % 10L).put('\t').put((endId * 7L) % 10L).put('\n');
            long firstF = -1;
            long lastF = -1;
            for (int id = startId; id <= endId; id++) {
                final long v = (id * 7L) % 10L;
                if (v > 2) {
                    if (firstF < 0) {
                        firstF = v;
                    }
                    lastF = v;
                }
            }
            if (firstF >= 0) {
                appendMicros(e1, bucketTs);
                e1.put('\t').put(firstF).put('\t').put(lastF).put('\n');
            }
        }
        final StringSink e2 = new StringSink();
        e2.put("s\tfirst\tlast\n");
        for (int k = 0; k < 7; k++) {
            long firstF = -1;
            long lastF = -1;
            for (int id = 1; id <= 20_000; id++) {
                final long v = (id * 7L) % 10L;
                if (id % 7 == k && v > 2) {
                    if (firstF < 0) {
                        firstF = v;
                    }
                    lastF = v;
                }
            }
            e2.put('k').put(k).put('\t').put(firstF).put('\t').put(lastF).put('\n');
        }
        final List<Integer> q3Ids = new ArrayList<>(5_000);
        for (int id = 20_000; id > 15_000; id--) {
            q3Ids.add(id);
        }
        final Comparator<Integer> byVThenId = Comparator.<Integer>comparingLong(id -> (id * 7L) % 10L).thenComparingInt(id -> id);
        q3Ids.sort(byVThenId);
        final StringSink e3 = new StringSink();
        e3.put("id\ts\tv\tts\n");
        for (int id : q3Ids) {
            e3.put(id).put("\tk").put(id % 7).put('\t').put((id * 7L) % 10L).put('\t');
            appendMicros(e3, (id - 1L) * 1_000_000L);
            e3.put('\n');
        }
        final List<Integer> q4Ids = new ArrayList<>(5_000);
        for (int id = 20_000; id >= 1 && q4Ids.size() < 5_000; id--) {
            if ((id * 7L) % 10L > 3) {
                q4Ids.add(id);
            }
        }
        q4Ids.sort(byVThenId);
        final StringSink e4 = new StringSink();
        e4.put("id\ts\tv\tts\n");
        final StringSink e5 = new StringSink();
        e5.put("id\tw\tts\n");
        for (int i = 0; i < 7; i++) {
            final int id = q4Ids.get(i);
            final long v = (id * 7L) % 10L;
            e4.put(id).put("\tk").put(id % 7).put('\t').put(v).put('\t');
            appendMicros(e4, (id - 1L) * 1_000_000L);
            e4.put('\n');
            e5.put(id).put('\t').put(v + 1L).put('\t');
            appendMicros(e5, (id - 1L) * 1_000_000L);
            e5.put('\n');
        }
        final List<Integer> q6Ids = new ArrayList<>(900);
        for (int id = 20_000; id >= 1 && q6Ids.size() < 900; id--) {
            if (id % 7 == 1) {
                q6Ids.add(id);
            }
        }
        q6Ids.sort(byVThenId);
        final StringSink e6 = new StringSink();
        e6.put("id\ts\tv\tts\n");
        for (int id : q6Ids) {
            e6.put(id).put("\tk1\t").put((id * 7L) % 10L).put('\t');
            appendMicros(e6, (id - 1L) * 1_000_000L);
            e6.put('\n');
        }
        final String[] expected = {e0.toString(), e1.toString(), e2.toString(), e3.toString(), e4.toString(), e5.toString(), e6.toString()};
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(SEGMENT_SHAPE_ROW_ID_TABLE, context);
            for (int i = 0; i < SEGMENT_SHAPE_ROW_ID_SHAPES.length; i++) {
                final String[] shape = SEGMENT_SHAPE_ROW_ID_SHAPES[i];
                final String sql = shape[0];
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(sql, plan, shape[1]);
                TestUtils.assertEquals(sql, expected[i], printRows(compiler, context, sql, QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testSegmentShapeTraitsTakeOneFactPerCall() {
        // a declaration names each fact it adds, one call per fact, so no two facts can trade places: no constructor is
        // reachable, no method takes more than one argument, and the calls make the same traits in any order
        for (Constructor<?> constructor : BatchTraits.class.getDeclaredConstructors()) {
            Assert.assertTrue(constructor.toString(), Modifier.isPrivate(constructor.getModifiers()));
        }
        int declarations = 0;
        for (Method method : BatchTraits.class.getDeclaredMethods()) {
            if (!Modifier.isPrivate(method.getModifiers())) {
                Assert.assertTrue(method.toString(), method.getParameterCount() <= 1);
                declarations += method.getReturnType() == BatchTraits.class ? 1 : 0;
            }
        }
        // the three row relations, and the facts selection, inputColumns, secondInput, evaluation, replay, rowBytes,
        // demandTransparent, earlyEnd, fetch and writingArrays, three of them also without an argument
        Assert.assertEquals(16, declarations);
        final BatchTraits limit = BatchTraits.subsetRows().selection().demandTransparent().earlyEnd();
        Assert.assertEquals(limit, BatchTraits.subsetRows().earlyEnd().selection().demandTransparent());
        Assert.assertEquals(BatchTraits.Rows.SUBSET, limit.rows());
        Assert.assertTrue(limit.isStream() && limit.isSelection() && limit.isDemandTransparent() && limit.hasEarlyEnd());
        Assert.assertFalse(limit.canReadAhead() || limit.canReplay());
        Assert.assertEquals(-1, limit.ownedRowBytes());
        // a fact of another input makes the rows no stream, which a selection keeps
        final BatchTraits probe = BatchTraits.expandingRows().secondInput().evaluation(BatchTraits.Evaluation.AHEAD);
        Assert.assertTrue(probe.canReadAhead() && !probe.isStream() && !probe.isSelection() && !probe.hasEarlyEnd());
        Assert.assertNotEquals(probe, BatchTraits.expandingRows().evaluation(BatchTraits.Evaluation.AHEAD));
        Assert.assertEquals(BatchTraits.COMPUTED, BatchTraits.sameRows().inputColumn(0));
        Assert.assertEquals(3, BatchTraits.sameRows().selection().inputColumn(3));
        Assert.assertEquals(5, BatchTraits.sameRows().selection().inputColumns(IntList.createWithValues(BatchTraits.COMPUTED, 5)).inputColumn(1));
    }

    @Test
    public void testSegmentShapeUnionBranchesAreOneListAtPlanTime() throws Exception {
        // the plan describes consecutive UNION ALL branches, and the branches of merges in the same order, as one list,
        // whichever way the SQL nests them: one concatenation or one merge reads every branch, so a branch's read runs
        // inside one of them
        assertMemoryLeak(() -> {
            for (int i = 0; i < 4; i++) {
                execute("CREATE TABLE u" + i + " AS (SELECT x id, timestamp_sequence(" + i + ", 3) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            }
            final List<long[]> unionRows = new ArrayList<>(20);
            for (int b = 0; b < 4; b++) {
                for (int id = 1; id <= 5; id++) {
                    unionRows.add(new long[]{b, id, b + (id - 1L) * 3L});
                }
            }
            final StringSink unionExpected = new StringSink();
            unionExpected.put("id\tts\n");
            for (long[] row : unionRows) {
                unionExpected.put(row[1]).put('\t');
                appendMicros(unionExpected, row[2]);
                unionExpected.put('\n');
            }
            final List<long[]> ascRows = new ArrayList<>(unionRows);
            ascRows.sort(Comparator.<long[]>comparingLong(r -> r[2]).thenComparingLong(r -> r[0]));
            final StringSink ascExpected = new StringSink();
            ascExpected.put("id\tts\n");
            for (long[] row : ascRows) {
                ascExpected.put(row[1]).put('\t');
                appendMicros(ascExpected, row[2]);
                ascExpected.put('\n');
            }
            final List<long[]> descRows = new ArrayList<>(unionRows);
            descRows.sort(Comparator.<long[]>comparingLong(r -> r[2]).reversed().thenComparingLong(r -> r[0]));
            final StringSink descExpected = new StringSink();
            descExpected.put("id\tts\n");
            for (long[] row : descRows) {
                descExpected.put(row[1]).put('\t');
                appendMicros(descExpected, row[2]);
                descExpected.put('\n');
            }
            final String leftDeep = "SELECT * FROM u0 UNION ALL SELECT * FROM u1 UNION ALL SELECT * FROM u2 UNION ALL SELECT * FROM u3";
            final String bracketed = "(SELECT * FROM u0 UNION ALL SELECT * FROM u1) UNION ALL (SELECT * FROM u2 UNION ALL SELECT * FROM u3)";
            final Object[][] shapes = {
                    {"SELECT * FROM (" + bracketed + ")", BatchUnionAllSource.class, unionExpected.toString()},
                    {"SELECT * FROM (" + leftDeep + ") ORDER BY ts", BatchMerge.class, ascExpected.toString()},
                    {"SELECT * FROM (" + bracketed + ") ORDER BY ts", BatchMerge.class, ascExpected.toString()},
                    {"SELECT * FROM (" + bracketed + ") ORDER BY ts DESC", BatchMerge.class, descExpected.toString()}
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            for (Object[] shape : shapes) {
                final String sql = (String) shape[0];
                final String union = ((Class<?>) shape[1]).getName();
                final String expected = (String) shape[2];
                final int[] depth = {0};
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        int count = 0;
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if (frame.getClassName().equals(union) && frame.getMethodName().equals("next")) {
                                count++;
                            }
                        }
                        depth[0] = Math.max(depth[0], count);
                    }
                });
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink actual = new StringSink();
                    printSql(sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(sql, 1, depth[0]);
            }
        });
    }

    @Test
    public void testWaitPredicateCancelWhilePendingReleasesEverything() throws Exception {
        // the first wait of the join must be the WAL's, not that of a read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String kind : WAIT_PREDICATE_JOINS) {
                    final String sql = "SELECT a.v, b.v FROM w a " + kind + " u b ON a.v < b.v AND (a.v <> 3 OR wait_wal_table('waiting'))";
                    for (boolean isCancelled : new boolean[]{false, true}) {
                        execute("INSERT INTO waiting VALUES (0)");
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        try (RecordCursorFactory factory = planCapacityPrepared(sql, context)) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                                try {
                                    // the wait of the first pair of a.v = 3 suspends the join directly on WAL (an observed
                                    // ON condition is not pushed onto the build input of a RIGHT join)
                                    Assert.assertEquals(sql, ResultBatch.Status.PENDING, batch.poll());
                                    Assert.assertTrue(sql, wait.get() instanceof TaskWalWait);
                                    if (isCancelled) {
                                        breaker.cancel();
                                        final CairoException e = Assert.assertThrows(sql, CairoException.class, batch::ensureRows);
                                        Assert.assertTrue(sql, e.isCancellation());
                                    }
                                } finally {
                                    TaskWait.enter(previous);
                                }
                            } finally {
                                // no driver waits any more
                                breaker.reset();
                            }
                            // closing the suspended join, cancelled or not, released its readers and its memory
                            Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                            drainWalQueue();
                            // the factory runs the join again from its start
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            TestUtils.assertEquals(sql, sortedRows(waitPredicateLessThanPairs(kind, 5, 6)), sortedRows(actual));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWaitPredicateJoinResidualResumesPairsAfterWaits() throws Exception {
        assertMemoryLeak(() -> {
            final int n = 300;
            // the pairs the ON condition reads hold a.v and b.v, in columns 0 and 1
            execute("CREATE TABLE w AS (SELECT x v FROM long_sequence(" + n + "))");
            execute("CREATE TABLE u AS (SELECT x v FROM long_sequence(" + n + "))");
            final TestWorkerPool pool = new TestWorkerPool("wait-predicate-residual", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // four drivers run a block join of each outer kind, and filter an INNER join's cross join by its ON
                // condition; one driver runs each kind as a hash join without keys. The multiples of 7 in w match
                // nothing, so NULL-extended rows precede waits in the output of one call
                for (int workers : new int[]{4, 1}) {
                    try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, workers)) {
                        for (String kind : WAIT_PREDICATE_JOINS) {
                            final String sql = "SELECT a.v, b.v FROM w a " + kind + " u b ON a.v < b.v AND a.v % 7 <> 0 AND test_latched_counter()";
                            assertWaitPredicateJoinWorkers(compiler, context, sql, workers);
                            final String expected = waitPredicateLessThanPairs(kind, n, 7);
                            assertBatchWaitPredicatePausedPairs(compiler, context, sql, pair -> pair % 61 == 0, expected);
                            // the second candidate of the block of b.v = 150 for a RIGHT join, which matched the first,
                            // and the 150th of the block of a.v = 2 for the others, which matched those after the first
                            assertBatchWaitPredicatePausedPairs(compiler, context, sql, pair -> pair == 2_150, expected);
                        }
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testWaitPredicateNullKeyChecksReadKeyColumns() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE em_a (id INT, x INT, w INT)");
            execute("CREATE TABLE em_b (id INT, x INT, k INT)");
            execute("CREATE TABLE em_c (id INT, k INT)");
            execute("INSERT INTO em_a VALUES (1, 1, NULL), (2, 0, NULL), (3, NULL, NULL), (4, 1, 100), (5, 0, 101)");
            execute("INSERT INTO em_b SELECT x::INT + 9, 0, CASE WHEN x = 1 THEN 100 END FROM long_sequence(10)");
            execute("INSERT INTO em_c VALUES (20, NULL), (21, 100)");
            // the later INNER join implies the key a.w = b.k of the outer step, whose ON condition decides the rows it
            // NULL-extends: the step checks that a.w, the key column the projection computes and waits for, is NULL
            final String key = "SELECT id, x, CASE WHEN id <> 1 OR wait_wal_table('waiting') THEN w END w FROM em_a";
            final String header = "aid\tbx\tcid\n";
            final String[][] queries = {
                    {"SELECT a.id aid, b.x bx, c.id cid FROM (" + key + ") a %s JOIN em_b b ON a.x = 1 JOIN em_c c ON a.w = c.k AND b.k = c.k",
                            header + "1\t0\t20\n".repeat(9) + "2\tnull\t20\n3\tnull\t20\n4\t0\t21\n",
                            header + "4\t0\t21\n" + "1\t0\t20\n".repeat(9)},
                    // the ON condition waits as well, at the pairs of a.id = 4
                    {"SELECT a.id aid, b.x bx, c.id cid FROM (" + key + ") a %s JOIN em_b b ON a.x = 1 AND (a.id <> 4 OR wait_wal_table('waiting')) "
                            + "JOIN em_c c ON a.w = c.k AND b.k = c.k",
                            header + "1\t0\t20\n".repeat(9) + "2\tnull\t20\n3\tnull\t20\n4\t0\t21\n",
                            header + "4\t0\t21\n" + "1\t0\t20\n".repeat(9)},
            };
            final IntList batches = new IntList();
            for (String[] query : queries) {
                for (int i = 0; i < 3; i++) {
                    final String sql = String.format(query[0], i == 0 ? "LEFT" : i == 1 ? "FULL" : "RIGHT");
                    final String expected = i < 2 ? query[1] : query[2];
                    // the kernel checks the keys in the drivers, and one driver evaluates an ON condition that waits
                    // (observed ON conditions stay on the join step for LEFT, FULL, and RIGHT joins alike)
                    final StringSink plan = new StringSink();
                    try (PlanCapacityWorkers ignored = new PlanCapacityWorkers(4); SqlCompiler compiler = engine.getSqlCompiler(); SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                    }
                    final String join = i == 0 ? "Hash Left Join" : i == 1 ? "Hash Full Join" : "Hash Right Join";
                    final String step = plan.toString().lines().filter(line -> line.contains(join)).findFirst().orElseThrow();
                    Assert.assertTrue(plan.toString(), step.endsWith(query == queries[1] ? "|       1 |" : "|       4 |"));
                    execute("INSERT INTO waiting VALUES (0)");
                    drainWalQueue();
                    final StringSink baseline = new StringSink();
                    printBatchSql(sql, baseline);
                    // the matches of a hash join have no order
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(baseline));
                    execute("INSERT INTO waiting VALUES (0)");
                    final StringSink actual = new StringSink();
                    batches.clear();
                    Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
            }
        });
    }

    @Test
    public void testWaitPredicateWalResidualFailsAfterWait() throws Exception {
        // the consumer applies the WAL at any wait, so a read wait would let the join find the WAL applied
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String cast = "(CASE WHEN a.v = 3 THEN 1_000 ELSE 1 END)::DECIMAL(2,0)";
            try (SqlCompiler compiler = engine.getSqlCompiler(); SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                for (String kind : WAIT_PREDICATE_JOINS) {
                    // the first pair of a.v = 3 waits, then its cast fails
                    final String sql = "SELECT a.v, b.v FROM w a " + kind + " u b ON a.v < b.v AND (a.v <> 3 OR wait_wal_table('waiting')) AND " + cast + " > 0";
                    execute("INSERT INTO waiting VALUES (0)");
                    drainWalQueue();
                    // the cast reports the position of the value it cannot convert
                    final String expected = "[" + sql.indexOf("CASE") + "] inconvertible value: 1000 [INT -> DECIMAL(2,0)]";
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
                        final ImplicitCastException e = Assert.assertThrows(sql, ImplicitCastException.class,
                                () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false));
                        TestUtils.assertEquals(sql, expected, "[" + e.getPosition() + "] " + e.getFlyweightMessage());
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    execute("INSERT INTO waiting VALUES (0)");
                    context.setQueryEngine(QueryEngine.BATCH);
                    final AtomicInteger walWaits = new AtomicInteger();
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                        if (wait instanceof TaskWalWait) {
                            walWaits.incrementAndGet();
                        }
                    });
                    try (RecordCursorFactory factory = planCapacityPrepared(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        ResultBatch.Status status;
                        while ((status = result.poll()) == ResultBatch.Status.PENDING || status == ResultBatch.Status.READY) {
                            if (status == ResultBatch.Status.PENDING) {
                                drainWalQueue();
                            } else {
                                result.skip(result.remaining());
                            }
                        }
                        Assert.assertEquals(sql, ResultBatch.Status.FAILED, status);
                        // observed ON conditions stay on the join step for all join kinds, including RIGHT JOIN
                        Assert.assertEquals(sql, 1, walWaits.get());
                        final ImplicitCastException e = (ImplicitCastException) result.getFailure();
                        TestUtils.assertEquals(sql, expected, "[" + e.getPosition() + "] " + e.getFlyweightMessage());
                    } finally {
                        TaskWait.enter(previous);
                        context.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
                }
                // the tables and the context still serve the join without the failing cast
                final String sql = "SELECT a.v, b.v FROM w a LEFT JOIN u b ON a.v < b.v AND (a.v <> 3 OR wait_wal_table('waiting'))";
                execute("INSERT INTO waiting VALUES (0)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, pollWalWaits(compiler, context, sql, actual));
                TestUtils.assertEquals(sql, waitPredicateLessThanPairs("LEFT JOIN", 5, 6), actual);
            }
        });
    }

    @Test
    public void testWaitPredicateWalResidualJoinsOnOneDriver() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TestWorkerPool pool = new TestWorkerPool("wait-predicate-wal", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlCompiler compiler = engine.getSqlCompiler(); SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)) {
                for (int n : new int[]{5, 300}) {
                    execute("DROP TABLE IF EXISTS w");
                    execute("DROP TABLE IF EXISTS u");
                    execute("CREATE TABLE w AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(" + n + ")) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("CREATE TABLE u AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(" + n + ")) TIMESTAMP(ts) PARTITION BY DAY");
                    for (String kind : WAIT_PREDICATE_JOINS) {
                        // a join without keys whose ON condition waits, at the first pair of a.v = 3, evaluates the
                        // waiting condition on one driver (in a serial Filter above parallel Cross Join for INNER JOIN,
                        // and on the single-driver outer Join step for LEFT, RIGHT, and FULL joins)
                        final String sql = "SELECT a.v, b.v FROM w a " + kind + " u b ON a.v < b.v AND (a.v <> 3 OR wait_wal_table('waiting'))";
                        if ("JOIN".equals(kind) || "INNER JOIN".equals(kind)) {
                            final StringSink plan = new StringSink();
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try {
                                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                            final String filter = plan.toString().lines().filter(line -> line.contains("Filter")).findFirst().orElseThrow();
                            Assert.assertTrue(plan.toString(), filter.endsWith("|       1 |"));
                        } else {
                            assertWaitPredicateJoinWorkers(compiler, context, sql, 1);
                        }
                        final String expected = waitPredicateLessThanPairs(kind, n, n + 1);
                        execute("INSERT INTO waiting VALUES (0)");
                        drainWalQueue();
                        final StringSink baseline = new StringSink();
                        printBatchSql(compiler, context, sql, baseline);
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(baseline));
                        execute("INSERT INTO waiting VALUES (0)");
                        final StringSink actual = new StringSink();
                        Assert.assertEquals(sql, 1, pollWalWaits(compiler, context, sql, actual, false));
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testWorkerProbeColumnInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table worker_probe (i int)");
            execute("insert into worker_probe values (-1),(1),(2)");
            assertBatch("select test_timestamp_counter(i::string), test_timestamp_drift(i::varchar),"
                            + "test_rt_const_ts_counter(1::timestamp) from worker_probe",
                    """
                            test_timestamp_counter\ttest_timestamp_drift\ttest_rt_const_ts_counter
                            -1\t-1\t1970-01-01T00:00:00.000001Z
                            1\t1\t1970-01-01T00:00:00.000001Z
                            2\t2\t1970-01-01T00:00:00.000001Z
                            """, null);
            assertBatchFails("select test_worker_clone(i>0,i::double) from worker_probe", "test_worker_clone runs in dev mode only");
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            final AtomicInteger cursorCloses = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onCursorClosed() {
                    cursorCloses.incrementAndGet();
                }
            });
            TestWorkerCloneFunctionFactory.arm(0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory owner = select("select test_worker_clone(i>0 and test_latched_counter(),i::double) p from worker_probe");
                 RecordCursorFactory worker = select("select not(test_worker_clone(i>0 and test_latched_counter(),"
                         + "(i+dim_length(rnd_double_array(1,case when (select max(x)>2 from long_sequence(3)) then 1 else 2 end,0,2),1)-2)::double)) p from worker_probe")) {
                final AtomicReference<Throwable> error = new AtomicReference<>();
                final Thread thread = new Thread(() -> {
                    try {
                        assertFactory("p\ntrue\nfalse\nfalse\n", worker);
                    } catch (Throwable th) {
                        error.set(th);
                    }
                });
                thread.start();
                thread.join(30_000);
                Assert.assertFalse(thread.isAlive());
                if (error.get() != null) {
                    throw new AssertionError(error.get());
                }
                assertFactory("p\nfalse\ntrue\ntrue\n", owner);
                Assert.assertEquals(3, TestWorkerCloneFunctionFactory.workerEvaluations());
                Assert.assertEquals(0, TestWorkerCloneFunctionFactory.mismatches());
                Assert.assertEquals(4, TestLatchedCounterFunctionFactory.getCount());
                Assert.assertEquals(2, cursorCloses.get());
            } finally {
                TestWorkerCloneFunctionFactory.disarm();
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void appendMicros(StringSink sink, long micros) {
        MicrosTimestampDriver.INSTANCE.append(sink, micros);
    }

    private static void assertBatchHeld(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            long[] hold,
            boolean isOrdered
    ) throws Exception {
        final MorselHold morselHold = new MorselHold(hold[0], hold[1], hold[2], hold[3]);
        try {
            final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
            if (isOrdered) {
                TestUtils.assertEquals(sql, expected, actual);
            } else {
                TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
            }
            Assert.assertFalse(sql, morselHold.isGuardFired());
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private static void assertBatchAfterParking(
            TestWorkerPool pool,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            boolean isOrdered
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory();
                    RecordCursor batchCursor = batch.getCursor(context)
            ) {
                Assert.assertTrue(batchCursor.hasNext());
                awaitDriversParked(pool);
                final StringSink actual = new StringSink();
                CursorPrinter.println(batch.getMetadata(), actual);
                do {
                    CursorPrinter.println(batchCursor.getRecord(), batch.getMetadata(), actual);
                } while (batchCursor.hasNext());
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

    private static void assertBatchMemoryFloorAt(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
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

    private static void assertBatchParallel(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            boolean isOrdered
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int pass = 0; pass < 2; pass++) {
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

    private static void assertBatchParallelLimited(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String fullMultiset,
            int expectedRowCount
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                assertLimitedRowsSubset(sql, fullMultiset, expectedRowCount, actual);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchParallelOuterJoin(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            int probeColumn
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = batch.getCursor(context)) {
                    CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                }
                if (hasMatchOrder(sql)) {
                    TestUtils.assertEquals(sql, sortedUnmatchedRows(expected, probeColumn), sortedUnmatchedRows(actual, probeColumn));
                } else {
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchSegmentFailedMorselReleasesItsPages(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            int drivers
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            final PlanAnalysis evidence = memoryFloorRows(factory, context, SEGMENT_FAILURE_LIMIT, actual);
            Assert.assertNotNull(sql, evidence);
            TestUtils.assertEquals(sql, expected, actual);
            Assert.assertEquals(sql, drivers, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
            Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.RESERVED_PAGE_BYTES) > 0);
            final AtomicInteger failures = new AtomicInteger();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (pipeline != null && stage == -1) {
                    failures.incrementAndGet();
                    throw CairoException.nonCritical().put("segment morsel fails");
                }
            });
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, SEGMENT_FAILURE_LIMIT);
            try {
                final CairoException failure = Assert.assertThrows(sql, CairoException.class, () -> {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        try {
                            while (cursor.hasNext()) {
                                Assert.fail(sql + ": no row precedes the failure");
                            }
                        } catch (CairoException e) {
                            final QueryBudget budget = context.getMemoryTracker().getBudget();
                            TestUtils.assertEventually(() -> Assert.assertEquals(sql, 0, budget.getDecodePageBytes()), 10);
                            throw e;
                        }
                    }
                });
                TestUtils.assertContains(sql, failure.getFlyweightMessage(), "segment morsel fails");
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            Assert.assertTrue(sql, failures.get() > 0);
            Assert.assertEquals(sql, 0, engine.getBusyReaderCount());
            Assert.assertNotNull(sql, memoryFloorRows(factory, context, SEGMENT_FAILURE_LIMIT, actual));
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchWaitPredicatePausedPairs(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            LongPredicate isPaused,
            String expected
    ) throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        final StringSink baseline = new StringSink();
        printBatchSql(compiler, context, sql, baseline);
        TestUtils.assertEquals(sql, expected, baseline);
        final LongHashSet paused = new LongHashSet();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                final long pair = rec.getLong(0) * 1_000 + rec.getLong(1);
                if (isPaused.test(pair) && TaskWait.current() != null) {
                    synchronized (paused) {
                        if (!paused.add(pair)) {
                            return true;
                        }
                    }
                    throw deferredWait(wakes);
                }
                return true;
            }
        });
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
        });
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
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
            TestUtils.assertEquals(sql, expected, actual);
            synchronized (paused) {
                Assert.assertTrue(sql, paused.size() > 0);
            }
        } finally {
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertLimitedRowsSubset(String sql, String fullMultiset, int expectedRowCount, CharSequence actual) {
        final String[] actualRows = actual.toString().split("\n");
        final String[] fullLines = fullMultiset.split("\n");
        TestUtils.assertEquals(sql, fullLines[0], actualRows[0]);
        Assert.assertEquals(sql, expectedRowCount, actualRows.length - 1);
        if (actualRows.length == 1) {
            return;
        }
        final List<String> rows = new ArrayList<>(fullLines.length - 1);
        for (int i = 1; i < fullLines.length; i++) {
            rows.add(fullLines[i]);
        }
        Collections.sort(rows);
        for (int i = 1; i < actualRows.length; i++) {
            final int index = Collections.binarySearch(rows, actualRows[i]);
            Assert.assertTrue(sql + ": " + actualRows[i], index >= 0);
            rows.remove(index);
        }
    }

    private static void printBatchSql(SqlCompiler compiler, SqlExecutionContext context, String sql, StringSink sink) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, sql, sink);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void scanTable(
            CairoEngine engine,
            SqlExecutionContext context,
            String tableName,
            BiConsumer<Record, RecordMetadata> consumer
    ) throws SqlException {
        final TableReader reader = engine.getReader(tableName);
        final RecordMetadata metadata = reader.getMetadata();
        final int columnCount = metadata.getColumnCount();
        final IntList columnIndexes = new IntList(columnCount);
        final IntList columnSizeShifts = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columnIndexes.add(i);
            columnSizeShifts.add(ColumnType.pow2SizeOf(metadata.getColumnType(i)));
        }
        reader.setActiveColumns(columnIndexes);
        final FullFwdPartitionFrameCursor partitionCursor = new FullFwdPartitionFrameCursor();
        partitionCursor.of(reader);
        boolean isOwned = false;
        try (
                FwdTableReaderPageFrameCursor frameCursor = new FwdTableReaderPageFrameCursor(columnIndexes, columnSizeShifts, null, 1);
                PageFrameAddressCache addressCache = new PageFrameAddressCache();
                PageFrameMemoryPool pool = new PageFrameMemoryPool(engine.getConfiguration());
                PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
        ) {
            frameCursor.of(context, partitionCursor);
            isOwned = true;
            addressCache.of(metadata, frameCursor);
            int frameCount = 0;
            PageFrame frame;
            while ((frame = frameCursor.next()) != null) {
                addressCache.add(frameCount++, frame);
            }
            pool.of(addressCache);
            record.of(frameCursor);
            for (int f = 0; f < frameCount; f++) {
                pool.navigateTo(f, record);
                final long frameSize = addressCache.getFrameSize(f);
                for (long r = 0; r < frameSize; r++) {
                    record.setRowIndex(r);
                    consumer.accept(record, metadata);
                }
            }
        } finally {
            if (!isOwned) {
                Misc.free(partitionCursor);
            }
        }
    }

    private static void assertBatchCairoFailure(String expectedMessage, int expectedPosition, Throwable actual) {
        Assert.assertTrue(String.valueOf(actual), actual instanceof CairoException);
        final CairoException e = (CairoException) actual;
        TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
        Assert.assertEquals(expectedPosition, e.getPosition());
    }

    private static String expectedParallelGates(int queryIndex, boolean flag) throws Exception {
        final IntList[] bByK = new IntList[55];
        for (int k = 0; k < 55; k++) {
            bByK[k] = new IntList();
        }
        for (int bId = 1; bId <= 60; bId++) {
            bByK[bId % 50 + 5].add(bId);
        }
        final StringSink sink = new StringSink();
        switch (queryIndex) {
            case 0 -> {
                sink.put("id\tv\n");
                if (flag) {
                    for (int id = 1; id <= 5_000; id++) {
                        sink.put(id).put('\t').put(id % 40 + 1).put('\n');
                    }
                }
            }
            case 1, 2 -> {
                sink.put("id\n");
                if (flag) {
                    for (int id = 1; id <= 5_000; id++) {
                        if (id % 40 > 3) {
                            sink.put(id).put('\n');
                        }
                    }
                }
            }
            case 3 -> {
                sink.put("id\n");
                if (flag) {
                    for (int id = 1; id <= 10; id++) {
                        sink.put(id).put('\n');
                    }
                }
            }
            case 4 -> {
                sink.put("id\n");
                if (flag) {
                    for (int id = 6; id <= 12; id++) {
                        sink.put(id).put('\n');
                    }
                }
            }
            case 5 -> {
                sink.put("id\n");
                if (flag) {
                    for (int id = 4_991; id <= 5_000; id++) {
                        sink.put(id).put('\n');
                    }
                }
            }
            case 6 -> sink.put("id\n");
            case 7 -> {
                sink.put("id\n");
                if (flag) {
                    for (int i = 1; i <= 7; i++) {
                        sink.put(i * 40).put('\n');
                    }
                }
            }
            case 8 -> sink.put("n\n").put(flag ? 5_000 : 0).put('\n');
            case 9 -> sink.put("n\ts\tm\n").put(flag ? "5000\t12502500\t39\n" : "0\tnull\tnull\n");
            case 10 -> {
                sink.put("k\tn\ts\n");
                if (flag) {
                    final long[] cnt = new long[40];
                    final long[] sum = new long[40];
                    for (int id = 1; id <= 5_000; id++) {
                        final int k = id % 40;
                        cnt[k]++;
                        sum[k] += id;
                    }
                    for (int k = 0; k < 40; k++) {
                        sink.put(k).put('\t').put(cnt[k]).put('\t').put(sum[k]).put('\n');
                    }
                }
            }
            case 11 -> {
                sink.put("k\n");
                if (flag) {
                    for (int k = 0; k < 40; k++) {
                        sink.put(k).put('\n');
                    }
                }
            }
            case 12 -> {
                sink.put("ts\tn\n");
                if (flag) {
                    final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
                    for (int m = 0; m < 9; m++) {
                        appendMicros(sink, baseTs + m * 60_000_000L);
                        sink.put('\t').put(m < 8 ? 600 : 200).put('\n');
                    }
                }
            }
            case 13 -> {
                sink.put("id\ts\n");
                if (flag) {
                    final long[] run = new long[40];
                    for (int id = 1; id <= 5_000; id++) {
                        final int k = id % 40;
                        run[k] += id;
                        sink.put(id).put('\t').put((double) run[k]).put('\n');
                    }
                }
            }
            case 14 -> {
                sink.put("id\tb\n");
                if (flag) {
                    for (int id = 1; id <= 5_000; id++) {
                        final IntList bs = bByK[id % 40];
                        for (int i = 0, n = bs.size(); i < n; i++) {
                            sink.put(id).put('\t').put(bs.getQuick(i)).put('\n');
                        }
                    }
                }
            }
            case 15, 16 -> {
                sink.put("id\tb\n");
                for (int id = 1; id <= 5_000; id++) {
                    final IntList bs = flag ? bByK[id % 40] : null;
                    if (bs == null || bs.size() == 0) {
                        sink.put(id).put("\tnull\n");
                    } else {
                        for (int i = 0, n = bs.size(); i < n; i++) {
                            sink.put(id).put('\t').put(bs.getQuick(i)).put('\n');
                        }
                    }
                }
            }
            case 17 -> {
                sink.put("id\tb\n");
                if (!flag) {
                    for (int bId = 1; bId <= 60; bId++) {
                        sink.put("null\t").put(bId).put('\n');
                    }
                } else {
                    for (int bId = 1; bId <= 60; bId++) {
                        if (bId % 50 + 5 >= 40) {
                            sink.put("null\t").put(bId).put('\n');
                        }
                    }
                    for (int id = 1; id <= 5_000; id++) {
                        final IntList bs = bByK[id % 40];
                        for (int i = 0, n = bs.size(); i < n; i++) {
                            sink.put(id).put('\t').put(bs.getQuick(i)).put('\n');
                        }
                    }
                }
            }
            case 18 -> {
                sink.put("id\tb\n");
                if (!flag) {
                    for (int bId = 1; bId <= 60; bId++) {
                        sink.put("null\t").put(bId).put('\n');
                    }
                } else {
                    for (int bId = 1; bId <= 60; bId++) {
                        if (bId % 50 + 5 >= 40) {
                            sink.put("null\t").put(bId).put('\n');
                        }
                    }
                    for (int id = 1; id <= 5_000; id++) {
                        final IntList bs = bByK[id % 40];
                        if (bs.size() == 0) {
                            sink.put(id).put("\tnull\n");
                        } else {
                            for (int i = 0, n = bs.size(); i < n; i++) {
                                sink.put(id).put('\t').put(bs.getQuick(i)).put('\n');
                            }
                        }
                    }
                }
            }
            case 19 -> {
                long rows = 0;
                if (!flag) {
                    rows = 60;
                } else {
                    for (int bId = 1; bId <= 60; bId++) {
                        if (bId % 50 + 5 >= 40) {
                            rows++;
                        }
                    }
                    for (int id = 1; id <= 5_000; id++) {
                        rows += Math.max(1, bByK[id % 40].size());
                    }
                }
                sink.put("n\n").put(rows).put('\n');
            }
            case 20 -> {
                sink.put("id\tb\tc\n");
                if (flag) {
                    for (int id = 1; id <= 5_000; id++) {
                        final int k = id % 40;
                        if (k == 9 || k == 18 || k == 27 || k == 36) {
                            final int cId = k / 9;
                            final IntList bs = bByK[k];
                            for (int i = 0, n = bs.size(); i < n; i++) {
                                sink.put(id).put('\t').put(bs.getQuick(i)).put('\t').put(cId).put('\n');
                            }
                        }
                    }
                }
            }
            case 21 -> {
                sink.put("id\tb\tc\n");
                for (int bId = 1; bId <= 60; bId++) {
                    if (bId % 50 + 5 >= 40) {
                        sink.put("null\t").put(bId).put("\tnull\n");
                    }
                }
                for (int id = 1; id <= 5_000; id++) {
                    final int k = id % 40;
                    final IntList bs = bByK[k];
                    if (bs.size() == 0) {
                        sink.put(id).put("\tnull\tnull\n");
                    } else {
                        final boolean cMatch = flag && (k == 9 || k == 18 || k == 27 || k == 36);
                        final String cStr = cMatch ? Integer.toString(k / 9) : "null";
                        for (int i = 0, n = bs.size(); i < n; i++) {
                            sink.put(id).put('\t').put(bs.getQuick(i)).put('\t').put(cStr).put('\n');
                        }
                    }
                }
            }
            case 22 -> {
                sink.put("id\tb\tc\n");
                if (!flag) {
                    for (int bId = 1; bId <= 60; bId++) {
                        sink.put("null\t").put(bId).put("\tnull\n");
                    }
                } else {
                    for (int bId = 1; bId <= 60; bId++) {
                        if (bId % 50 + 5 >= 40) {
                            sink.put("null\t").put(bId).put("\tnull\n");
                        }
                    }
                    for (int id = 1; id <= 5_000; id++) {
                        final IntList bs = bByK[id % 40];
                        for (int i = 0, n = bs.size(); i < n; i++) {
                            final int bId = bs.getQuick(i);
                            for (int cId = 1; cId <= 4; cId++) {
                                sink.put(id).put('\t').put(bId).put('\t').put(cId).put('\n');
                            }
                        }
                    }
                }
            }
            case 23 -> {
                sink.put("id\tb\n");
                if (flag) {
                    final int[] lastB = new int[55];
                    int bIdx = 1;
                    for (int id = 1; id <= 5_000; id++) {
                        final long aTs = (id - 1L) * 100_000L;
                        while (bIdx <= 60 && (bIdx - 1L) * 5_000_000L <= aTs) {
                            lastB[bIdx % 50 + 5] = bIdx;
                            bIdx++;
                        }
                        final int m = lastB[id % 40];
                        sink.put(id).put('\t').put(m == 0 ? "null" : Integer.toString(m)).put('\n');
                    }
                }
            }
            case 24 -> {
                sink.put("id\n");
                final int hi = flag ? 5_000 : 60;
                for (int id = 1; id <= hi; id++) {
                    sink.put(id).put('\n');
                }
            }
            default -> throw new AssertionError(queryIndex);
        }
        return sink.toString();
    }

    private static String[] expectedOpenWaitBoundQueries() {
        final StringSink v2To10 = new StringSink();
        v2To10.put("v\n");
        for (int v = 2; v <= 10; v++) {
            v2To10.put(v).put('\n');
        }
        final StringSink v50To2 = new StringSink();
        v50To2.put("v\n");
        for (int v = 50; v >= 2; v--) {
            v50To2.put(v).put('\n');
        }
        final StringSink v4To9 = new StringSink();
        v4To9.put("v\n");
        for (int v = 4; v <= 9; v++) {
            v4To9.put(v).put('\n');
        }
        final StringSink v2To50 = new StringSink();
        v2To50.put("v\n");
        final StringSink join2To50 = new StringSink();
        join2To50.put("v\tv1\n");
        for (int v = 2; v <= 50; v++) {
            v2To50.put(v).put('\n');
            join2To50.put(v).put('\t').put(v).put('\n');
        }
        final StringSink unionAll = new StringSink();
        unionAll.put("v\n1\n2\n");
        for (int v = 2; v <= 50; v++) {
            unionAll.put(v).put('\n');
        }
        return new String[]{
                v2To10.toString(),
                v50To2.toString(),
                v4To9.toString(),
                v2To50.toString(),
                join2To50.toString(),
                """
                ts\tcount
                1970-01-01T00:00:00.000000Z\t8
                1970-01-01T00:00:00.000010Z\t10
                1970-01-01T00:00:00.000020Z\t10
                1970-01-01T00:00:00.000030Z\t10
                1970-01-01T00:00:00.000040Z\t10
                1970-01-01T00:00:00.000050Z\t1
                """,
                unionAll.toString()
        };
    }

    private static String[] expectedOpenWaitKeyQueries() {
        return new String[]{
                "v\n1\n3\n5\n7\n9\n11\n13\n15\n17\n19\n",
                "v\n18\n17\n14\n13\n10\n9\n6\n5\n2\n1\n",
                "ts\tk\tv\n1970-01-01T00:00:00.000017Z\tk1\t17\n1970-01-01T00:00:00.000018Z\tk2\t18\n",
                "ts\tk\tv\n1970-01-01T00:00:00.000017Z\tk1\t17\n1970-01-01T00:00:00.000018Z\tk2\t18\n",
                "k\tcount\nk1\t5\nk2\t5\n",
                "v\n1\n2\n1\n2\n5\n6\n9\n10\n13\n14\n17\n18\n"
        };
    }

    private static String[] expectedPlanCapacityQueries(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final StringSink q0 = new StringSink();
        q0.put("x\tk\n");
        final long[] kCnt = new long[97];
        final long[] kSum = new long[97];
        final Map<String, long[]> sStats = new TreeMap<>();
        final StringSink q4 = new StringSink();
        q4.put("x\tx1\tts\n");
        final long[] lastX = new long[5];
        final long[] lastTs = new long[5];
        scanTable(engine, context, "plan_capacity", (rec, meta) -> {
            final long x = rec.getLong(0);
            final int k = rec.getInt(1);
            final CharSequence sym = rec.getSymA(2);
            final long ts = rec.getTimestamp(3);
            if (x % 7L == 0L) {
                q0.put(x).put('\t').put(k).put('\n');
            }
            kCnt[k]++;
            kSum[k] += x;
            if (k > 10 && sym != null) {
                final String s = sym.toString();
                final long[] st = sStats.get(s);
                if (st == null) {
                    sStats.put(s, new long[]{x, ts});
                } else {
                    st[0] = Math.max(st[0], x);
                    st[1] = Math.min(st[1], ts);
                }
            }
            if (x % 997L == 0L) {
                q4.put(x).put('\t').put(x).put('\t');
                appendMicros(q4, ts);
                q4.put('\n');
            }
            if (x > 99_995L) {
                final int idx = (int) (100_000L - x);
                lastX[idx] = x;
                lastTs[idx] = ts;
            }
        });
        final StringSink q1 = new StringSink();
        q1.put("k\tcount\tsum\n");
        final StringSink q3 = new StringSink();
        q3.put("k\tv\tcount\n");
        final StringSink q6 = new StringSink();
        q6.put("k\n");
        for (int k = 0; k < 97; k++) {
            q1.put(k).put('\t').put(kCnt[k]).put('\t').put(kSum[k]).put('\n');
            if (k >= 1) {
                q3.put(k).put('\t').put(k * 10L).put('\t').put(kCnt[k]).put('\n');
            }
            q6.put(k).put('\n');
        }
        final StringSink q2 = new StringSink();
        q2.put("s\tmax\tmin\n");
        for (Map.Entry<String, long[]> entry : sStats.entrySet()) {
            q2.put(entry.getKey()).put('\t').put(entry.getValue()[0]).put('\t');
            appendMicros(q2, entry.getValue()[1]);
            q2.put('\n');
        }
        final StringSink q5 = new StringSink();
        q5.put("x\tts\n");
        for (int i = 0; i < 5; i++) {
            q5.put(lastX[i]).put('\t');
            appendMicros(q5, lastTs[i]);
            q5.put('\n');
        }
        return new String[]{q0.toString(), q1.toString(), q2.toString(), q3.toString(), q4.toString(), q5.toString(), q6.toString()};
    }

    private static String expectedRegexError(String pattern) {
        try {
            Pattern.compile(pattern);
            throw new AssertionError("expected invalid pattern: " + pattern);
        } catch (PatternSyntaxException e) {
            return e.getMessage();
        }
    }

    private static String expectedSegmentFailureSelectIdV() {
        final StringSink sink = new StringSink();
        sink.put("id\tv\n");
        for (int x = 1; x <= 100_000; x++) {
            final String s = Integer.toString(x);
            sink.put(x).put('\t').put(s);
            for (int pad = s.length(); pad < 64; pad++) {
                sink.put('v');
            }
            sink.put('\n');
        }
        sink.put("100001\tlast\n");
        return sink.toString();
    }

    private int batchOpenFailurePosition(String sql, String expectedMessage) {
        try {
            printBatchSql(sql, new StringSink());
            Assert.fail("expected failure for: " + sql);
            return -1;
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, expectedMessage, e.getFlyweightMessage());
            Assert.assertTrue(sql, e.getPosition() > 0);
            return e.getPosition();
        } catch (CairoException e) {
            TestUtils.assertEquals(sql, expectedMessage, e.getFlyweightMessage());
            Assert.assertTrue(sql, e.getPosition() > 0);
            return e.getPosition();
        }
    }

    private void assertBatchFails(String sql, String message) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(failure(sql), message));
    }

    private void assertBatchWaitSuspends(int workers, int pageFrameRows, String[] queries, String[] expectedRows) throws Exception {
        Assert.assertEquals(queries.length, expectedRows.length);
        final AtomicInteger polls = new AtomicInteger();
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
            @Override
            public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                if (StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(WaitWalFunction.class.getName())))) {
                    polls.incrementAndGet();
                    cancel();
                }
                super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
        };
        try (
                SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, workers)
                        .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)
        ) {
            context.setQueryEngine(QueryEngine.BATCH);
            if (pageFrameRows > 0) {
                context.changePageFrameSizes(pageFrameRows, pageFrameRows);
            }
            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final String expected = expectedRows[i];
                execute("INSERT INTO waiting VALUES (0)");
                TestLatchedCounterFunctionFactory.reset(null);
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final StringSink actual = new StringSink();
                boolean isSuspended = false;
                context.setRandom(new Rnd(1, 2));
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    final TaskWait.Sink previous = TaskWait.enter(wait::set);
                    try {
                        while (true) {
                            try {
                                if (!cursor.hasNext()) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                Assert.assertNotNull(sql, wait.getAndSet(null));
                                isSuspended = true;
                                drainWalQueue();
                                continue;
                            }
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
                Assert.assertTrue(sql, isSuspended);
                Assert.assertEquals(sql, 0, polls.get());
                final int calls = TestLatchedCounterFunctionFactory.getCount();
                // compare with a batch run without a pending wait
                TestLatchedCounterFunctionFactory.reset(null);
                context.setRandom(new Rnd(1, 2));
                final StringSink nonWaiting = new StringSink();
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(factory.getMetadata(), nonWaiting);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), nonWaiting);
                    }
                }
                Assert.assertEquals(sql, TestLatchedCounterFunctionFactory.getCount(), calls);
                if (sql.contains("SAMPLE BY")) {
                    TestUtils.assertEquals(sql, sortedBuckets(expected), sortedBuckets(actual));
                    TestUtils.assertEquals(sql, sortedBuckets(expected), sortedBuckets(nonWaiting));
                } else if (sql.contains("GROUP BY") && !sql.contains("ORDER BY")) {
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(nonWaiting));
                } else {
                    TestUtils.assertEquals(sql, expected, actual);
                    TestUtils.assertEquals(sql, expected, nonWaiting);
                }
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private void printBatchSql(String sql, StringSink sink) throws SqlException {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql(sql, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }
}
