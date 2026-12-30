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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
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
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.functions.test.TestWorkerCloneFunctionFactory;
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
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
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
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                printSql("SELECT a_int + 1 AS b, a_varchar FROM all_types WHERE a_boolean", expected);
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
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
        // morsel first, see CompetingFailures. A consumer that reads the rows in order, as the result does, raises the earliest failing morsel's error after the rows before it; legacy without parallel
        // filters and aggregates, failing at the same two rows, is the oracle. Any other consumer that reads every row,
        // an aggregate or a hash build, takes the first failure to arrive at once, the last row's, while an earlier
        // morsel still holds its driver; the factory then runs again and returns legacy's rows.
        runParallel(4, (engine, compiler, context) -> {
            createDeliveryTable(engine, context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 120)::INT k, x v FROM long_sequence(500))", context);
            context.changePageFrameSizes(64, 64);
            final String filter = " WHERE test_latched_counter() AND id > 0";
            // {query, the operation whose drivers fail}
            final String[][] ordered = {
                    {"SELECT id, v FROM d" + filter, "Table Scan"}
            };
            final String[][] arrivals = {
                    {"SELECT k, sum(v) s FROM d" + filter + " GROUP BY k ORDER BY k", "Partial Group By"},
                    {"SELECT k, sum(v) s FROM d" + filter + " GROUP BY k", "Partial Group By"},
                    {"SELECT k, sum((v % 10)::DECIMAL(4, 0)) s FROM d" + filter + " GROUP BY k", "Partial Group By"},
                    {"SELECT count(), sum(v) FROM d" + filter, "Partial Group By"},
                    {"SELECT u.v, d.id FROM (SELECT * FROM u WHERE v > 0) u JOIN (SELECT * FROM d" + filter + ") d ON u.k = d.k", "Hash Build"}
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
                    TestUtils.assertContains(sql, actual, "error: fails at " + held + "\n");
                    TestUtils.assertEquals(sql, printSerialLegacyRows(compiler, context, sql, held, 800), actual);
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
                            final String expected = printRows(compiler, context, arrival, QueryEngine.LEGACY);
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
    public void testDeliveryDirectStateMergeMatchesLegacy() throws Exception {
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
                    for (String predicate : new String[]{"id < 0", "id > 0 AND keep AND v IS NULL", "id > 0", "id % 997 = 0", "id > 0 AND keep"}) {
                        final String sql = "SELECT count(v), min(v), max(v), sum(v), count() FROM d WHERE test_latched_counter() AND " + predicate;
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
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
            assertParallelMatchesLegacy(compiler, context, sql);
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
                final String[] queries = {
                        "SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k ORDER BY k",
                        "SELECT count(), sum(s) FROM (SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k)",
                        "SELECT k, first(v) fv, last(v) lv FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k ORDER BY k",
                        "SELECT d.id, g.s FROM d JOIN (SELECT k, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 GROUP BY k) g ON d.k = g.k",
                        // the probe drivers aggregate their rows in partial states, which merge with no gather
                        "SELECT d.k, sum(u.v) s, count() c FROM d JOIN u ON d.k = u.k GROUP BY d.k ORDER BY d.k",
                };
                engine.execute("CREATE TABLE u AS (SELECT (x % 120)::int k, x v FROM long_sequence(500))", context);
                for (String sql : queries) {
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
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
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
                // tail of a backward one
                final long[][] holds = {{0, 64, 300, Long.MAX_VALUE}, {19_937, Long.MAX_VALUE, 0, 19_000}};
                final String[] suffixes = {"", " LIMIT 7", " LIMIT -7", " LIMIT 3, 9"};
                for (int direction = 0; direction < 2; direction++) {
                    for (String suffix : suffixes) {
                        for (String predicate : new String[]{"id > 0", "(id < 100 OR id > 19_000)"}) {
                            final String sql = "SELECT id, v FROM d WHERE test_latched_counter() AND " + predicate
                                    + (direction == 0 ? "" : " ORDER BY ts DESC") + suffix;
                            assertHeldMatchesLegacy(compiler, context, sql, holds[direction]);
                        }
                    }
                }
                // the first observation anchors the buckets: one thread reads the morsel that has it before the drivers,
                // which form the buckets, start, so the morsel after it waits
                final String sample = "SELECT ts, count() c, sum(v) s FROM d WHERE test_latched_counter() AND id > 0 "
                        + "SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
                assertPlanLine(compiler, context, sample, "Sample By", 4);
                assertHeldMatchesLegacy(compiler, context, sample, new long[]{65, 129, 300, Long.MAX_VALUE});
                // a random stream, which the consumer calls once per row in scan order
                final String random = "SELECT id, rnd_long() r FROM d WHERE test_latched_counter() AND id % 3 = 0 LIMIT 40";
                context.setRandom(new Rnd(17, 7));
                final String expected = printRows(compiler, context, random, QueryEngine.LEGACY);
                context.setRandom(new Rnd(17, 7));
                final MorselHold hold = new MorselHold(0, 64, 300, Long.MAX_VALUE);
                try {
                    TestUtils.assertEquals(expected, printRows(compiler, context, random, QueryEngine.BATCH));
                    Assert.assertFalse(hold.isGuardFired());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                // a row that fails after a valid prefix, while later morsels have rows ready: the prefix, then the error
                final StringSink prefix = new StringSink();
                prefix.put(printRows(compiler, context, "SELECT id, v FROM d WHERE id < 5_000", QueryEngine.LEGACY));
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
    public void testDeliveryRelayedJoinOverGroupsMatchesLegacyAsMultiset() throws Exception {
        // the probe input is a keyed aggregate whose groups have no order through the join: the result is a multiset
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::int id, (x % 100)::int k, x::timestamp ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 2)::int v, x::int k FROM long_sequence(300))", context);
            final String sql = "SELECT x.k, u.v FROM (SELECT k, max(id) m FROM t GROUP BY k) x LEFT JOIN u ON x.k = u.k";
            TestUtils.assertEquals(explicitReads("QUERY PLAN\n" + EXPLAIN_RELAYED_JOIN), explainBatch(compiler, context, sql));
            TestUtils.assertEquals(sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY)),
                    sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
        });
    }

    @Test
    public void testDeliveryScanThatFailsToOpenReleasesDriversItNeverOpened() throws Exception {
        // a plan compiled before its table changed fails to open its scan with the out-of-date signal, so its driver
        // segment releases drivers that never opened, in the first execution and again: the failure carries nothing
        // suppressed, nothing leaks, and the query compiled again returns legacy's rows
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
                TestUtils.assertEquals(printRows(compiler, context, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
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
                // {query, the note of its Group By}
                final String[][] serial = {
                        {"SELECT k, isOrdered(id) m FROM d GROUP BY k", "accumulates values in input order"},
                        {"SELECT serial_id(k) m, sum(v) s FROM d GROUP BY m", "groups by a key that cannot run in parallel"},
                        {"SELECT k, sum(serial_id(v)) s FROM d GROUP BY k", "evaluates an aggregate that cannot run in parallel"}
                };
                for (String[] query : serial) {
                    final String plan = explainBatch(compiler, context, query[0]);
                    Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.startsWith("|  0 | S0  | Group By ") && line.endsWith(" 1 |")));
                    TestUtils.assertContains(plan, "operation 0 runs on one driver as it " + query[1]);
                    // legacy's layout of the groups depends on its workers
                    TestUtils.assertEquals(query[0], sortedRows(printRows(compiler, context, query[0], QueryEngine.LEGACY)),
                            sortedRows(printRows(compiler, context, query[0], QueryEngine.BATCH)));
                }
                final String ordered = "SELECT k, sum((v % 10)::DECIMAL(4, 0)) s FROM d GROUP BY k";
                TestUtils.assertContains(explainBatch(compiler, context, ordered), "Partial Group By");
                TestUtils.assertEquals(sortedRows(printRows(compiler, context, ordered, QueryEngine.LEGACY)),
                        sortedRows(printRows(compiler, context, ordered, QueryEngine.BATCH)));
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
                TestUtils.assertEquals(sortedRows(printRows(compiler, context, symbol, QueryEngine.LEGACY)),
                        sortedRows(printRows(compiler, context, symbol, QueryEngine.BATCH)));
                // a computed key that the merge computes again keeps partial groups, as first() of a computed value does,
                // whose kernel merges by the tokens of its rows, and so do keys without an aggregate
                final String[][] distributed = {
                        {"SELECT k FROM d GROUP BY k", "merges partial groups"},
                        {"SELECT k % 7 m, sum(v) s FROM d GROUP BY m", "merges partial groups"},
                        {"SELECT k, first(v + 1) f FROM d GROUP BY k", "merges partial groups"},
                        {"SELECT k, mode(k::LONG) m FROM d GROUP BY k", "merges partial groups"},
                        {"SELECT k, keep, sum(v) s FROM d GROUP BY GROUPING SETS ((k), (keep))", "merges partial groups"},
                        {"SELECT k, sum(v) s FROM (d LIMIT 5_000) GROUP BY k", "merges partial groups"}
                };
                for (String[] query : distributed) {
                    final String plan = explainBatch(compiler, context, query[0]);
                    TestUtils.assertContains(query[0], plan, query[1]);
                    TestUtils.assertNotContains(query[0], plan, "runs on one driver");
                    TestUtils.assertEquals(query[0], sortedRows(printRows(compiler, context, query[0], QueryEngine.LEGACY)),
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
                // legacy opens its cursor for EXPLAIN, which defers the key sub-query to the first row
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                TestTimestampCounterFactory.COUNTER.set(0);
                TestUtils.assertContains(explain(sql), "LatestBySubQuery");
                Assert.assertEquals(0, TestTimestampCounterFactory.COUNTER.get());
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
            assertException("EXPLAIN (FORMAT XML) " + sql, 16, "unexpected explain format found");
            assertException("EXPLAIN (FORMAT BASIC " + sql, 22, "unexpected explain option found");
            for (String format : new String[]{"BASIC", "ALL"}) {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN (FORMAT " + format + ") " + sql, plan);
                final StringSink legacyPlan = new StringSink();
                printSql("EXPLAIN " + sql, legacyPlan);
                TestUtils.assertEquals(legacyPlan, plan);
            }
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
            assertBatchMatchesLegacy("SELECT t.ts, l.c FROM t LEFT JOIN LATERAL (SELECT count() c FROM d WHERE d.n < t.a) l ON true WHERE t.ts IN '2024-01-01'");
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
            for (String sql : new String[]{both, filled, from, to, nested}) {
                assertBatchMatchesLegacy(sql);
            }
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
            for (String sql : new String[]{less, greater, between, fixed, direct, unread, union, disjoint, secondUnion}) {
                assertBatchMatchesLegacy(sql);
            }
            // legacy, which opens the scan for EXPLAIN, shows the intervals the inversion yields: ts + 3s < lo
            TestUtils.assertContains(explain(less), "intervals: [(\"MIN\",\"2024-01-01T00:59:56.999999Z\")]");
            TestUtils.assertContains(explain(between), "intervals: [(\"2024-01-01T00:59:57.000000Z\",\"2024-01-01T01:59:57.000000Z\")]");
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
                    final String plan = sql.contains("'a'") ? "Frame Scan" : "Index Scan";
                    for (String order : new String[]{"", " ORDER BY ts DESC"}) {
                        final String query = sql + order;
                        TestUtils.assertContains(query, explainBatch(compiler, context, query), plan);
                        final String expected = printRows(compiler, context, query, QueryEngine.LEGACY);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, query, expected);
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
            // open fails with legacy's error, and the cursor reports it again
            final String[] queries = {
                    "SELECT v FROM w WHERE ts > (SELECT ts FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3))",
                    "SELECT v FROM sx WHERE k IN (SELECT k FROM sx LIMIT " + waits + "-3 END, 5)"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final SqlException expected = Assert.assertThrows(SqlException.class, () -> printSql(sql, new StringSink()));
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
                            assertFailure(expected, result.getFailure());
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
            // sub-query reads its rows once, as legacy does, and a commit while the open waits adds no second wait, as
            // the sub-query keeps the WAL target its open bound
            final String[] queries = {
                    "SELECT v FROM w WHERE ts <= (SELECT max(ts) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN ("
                            + waits + "10 ELSE 2 END, 3))",
                    "SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v <= (SELECT max(v) FROM sx WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3))",
                    "SELECT * FROM sy WHERE k IN (SELECT k FROM sy WHERE v <= (SELECT max(v) FROM sy WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)) LATEST ON ts PARTITION BY k"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final int legacyCount = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(sql, legacyCount > 0);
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
                Assert.assertEquals(sql, legacyCount, TestLatchedCounterFunctionFactory.getCount());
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
            for (String sql : new String[]{
                    "SELECT v FROM w WHERE ts > (SELECT min(ts) FROM (SELECT ts FROM w LIMIT " + waits + "4 END))",
                    "SELECT v FROM sx WHERE k IN (SELECT k FROM sx LIMIT " + waits + "2 END)"
            }) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
    public void testOpenWaitFailureAfterTheWaitMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createOpenWaitTables();
            // the bounds that the wait yields are invalid: the open fails where it resumes, with legacy's error
            final String sql = "SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN -3 END, 5";
            execute("INSERT INTO waiting VALUES (1)");
            drainWalQueue();
            final SqlException expected = Assert.assertThrows(SqlException.class, () -> printSql(sql, new StringSink()));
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
                    assertFailure(expected, result.getFailure());
                    // the failure is the cursor's: a later poll reports it again
                    Assert.assertEquals(ResultBatch.Status.FAILED, result.poll());
                }
                // a consumer that reads row by row completes the open in place, and fails the same way
                execute("INSERT INTO waiting VALUES (1)");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    drainWalQueue();
                    assertFailure(expected, Assert.assertThrows(CairoException.class, cursor::hasNext));
                    assertFailure(expected, Assert.assertThrows(CairoException.class, cursor::hasNext));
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
            final String[] queries = {
                    "SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN 3 ELSE 4 END",
                    "SELECT v FROM w ORDER BY v DESC LIMIT 5",
                    "SELECT k, count() FROM w WHERE v IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3, 7) GROUP BY k ORDER BY k",
                    "SELECT a.v, b.k FROM (SELECT v FROM w LIMIT 4) a JOIN w b ON a.v = b.v ORDER BY a.v",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FILL(NULL)",
                    "SELECT v, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM w",
                    "SELECT count() FROM sleep(0.001) a CROSS JOIN w b"
            };
            for (String sql : queries) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            // the steps that evaluate table-function arguments, a join's ON residual, a fused aggregate's chain, a SAMPLE BY
            // bucket's FROM and a sub-query a waiting step reads
            final String[] queries = {
                    "SELECT x FROM long_sequence(" + waits + "3 END)",
                    "SELECT count() FROM sleep(" + waits + "0.001 END)",
                    "SELECT * FROM generate_series(1, " + waits + "4 END)",
                    "SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3) ORDER BY a.v, b.v",
                    "SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)",
                    "SELECT ts, count() FROM (w WHERE v > 2) SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)",
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)"
            };
            for (String sql : queries) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            // waits injected into the steps of every open and the pipelines that run under a task-wait sink: a sub-query
            // that a waiting step reads stops at them and continues where it stopped, or reads in place, so it reads its
            // rows once, as legacy does
            final String[] queries = {
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v FROM w WHERE v::STRING::SYMBOL IN (SELECT v::STRING::SYMBOL FROM w WHERE test_latched_counter()) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)",
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w WHERE test_latched_counter())",
                    "SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v < 3 AND test_latched_counter()) AND ts > " + waits + "4::TIMESTAMP END",
                    // the sub-query that the sub-query a waiting step reads opens with reads its rows once too
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter())) AND v IN ("
                            + waits + "1 ELSE 2 END, 3)"
            };
            for (String sql : queries) {
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final int legacyCount = TestLatchedCounterFunctionFactory.getCount();
                TestLatchedCounterFunctionFactory.reset(null);
                final AtomicLong injected = new AtomicLong();
                final StringSink actual = new StringSink();
                openInjectedNestedRows(sql, injected, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected.get() > 1);
                Assert.assertEquals(sql, legacyCount, TestLatchedCounterFunctionFactory.getCount());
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
            // rows once, as legacy does
            final ObjList<String> queries = new ObjList<>(openWaitBoundQueries(waits));
            queries.addAll(new ObjList<>(openWaitKeyQueries(waits)));
            queries.add("SELECT v FROM w WHERE ts <= (SELECT max(ts) FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN ("
                    + waits + "10 ELSE 2 END, 3))");
            queries.add("SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v <= (SELECT max(v) FROM sx WHERE test_latched_counter()) AND v IN ("
                    + waits + "1 ELSE 2 END, 3))");
            bindVariableService.setLong(0, 4);
            for (int i = 0, n = queries.size(); i < n; i++) {
                final String sql = queries.getQuick(i);
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final int legacyCount = TestLatchedCounterFunctionFactory.getCount();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                final long injected = openInjectedSuspendedRows(sql, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertTrue(sql, injected > 2);
                Assert.assertEquals(sql, legacyCount, TestLatchedCounterFunctionFactory.getCount());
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
            // wait, as legacy reads them after its open waits in place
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
            // the sub-query, read before the wait, counts its rows: the step that runs again after the wait keeps the
            // value it read, so the sub-query reads its 50 rows once, as legacy reads them
            final String[] queries = {
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v, v < (SELECT max(v) FROM w WHERE test_latched_counter()) l, v IN (" + waits + "1 ELSE 2 END) m FROM w",
                    "SELECT v FROM w WHERE v::STRING::SYMBOL IN (SELECT v::STRING::SYMBOL FROM w WHERE test_latched_counter()) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    // the scan's intervals read the sub-query bound before the bound that waits
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w WHERE test_latched_counter())"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
                        final StringSink expected = new StringSink();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        printSql(sql, expected);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        assertFactory(expected, factory);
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
            final String[] queries = {
                    "SELECT x FROM long_sequence(" + waits + "3 END)",
                    "SELECT count() FROM sleep(" + waits + "0.001 END)",
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))",
                    "SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)"
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : queries) {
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
                        final StringSink expected = new StringSink();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        printSql(sql, expected);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        assertFactory(expected, factory);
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
            final String[] queries = {
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO " + waits + "40::TIMESTAMP END FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(LINEAR)",
                    // the bucket and the fill alone read the OFFSET, which waits as they open
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:00' END",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO 40::TIMESTAMP FILL(NULL) ALIGN TO CALENDAR WITH OFFSET "
                            + waits + "'00:00' END"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            printSql("SELECT v, k FROM w WHERE k >= 10", updated);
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
            final String[] queries = {
                    // LIMIT bounds: the first rows, a range and the last rows, over a scan, under a sort and in a join input
                    "SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END",
                    "SELECT v FROM w LIMIT 2, " + waits + "5 END",
                    "SELECT v FROM w LIMIT " + waits + "-3 END",
                    "SELECT v FROM w ORDER BY v DESC LIMIT " + waits + "3 ELSE 4 END",
                    "SELECT a.v, b.k FROM (SELECT v FROM w LIMIT " + waits + "3 ELSE 4 END) a JOIN w b ON a.v = b.v ORDER BY a.v",
                    "SELECT v FROM w WHERE v < 3 UNION ALL SELECT v FROM (SELECT v FROM w LIMIT " + waits + "-2 END)",
                    // arguments read when a filter, a projection or an aggregate key opens
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT k, count() FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3, 7) GROUP BY k ORDER BY k",
                    "SELECT v FROM w WHERE ts::VARCHAR LIKE " + waits + "'%1%' END",
                    "SELECT v, v IN (" + waits + "1 ELSE 2 END) m FROM w",
                    // SAMPLE BY TIME ZONE and OFFSET, which the bucket key reads when it opens
                    "SELECT ts, count() FROM w SAMPLE BY 10U ALIGN TO CALENDAR TIME ZONE " + waits + "'Europe/Berlin' END",
                    "SELECT ts, count() FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END",
                    // SAMPLE BY FROM and TO, and timestamp predicates, which the scan's intervals read when it opens
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END TO 40::TIMESTAMP FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM 5::TIMESTAMP TO " + waits + "40::TIMESTAMP END FILL(NULL)",
                    "SELECT ts, count() FROM w SAMPLE BY 10U FROM " + waits + "5::TIMESTAMP END",
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END",
                    "SELECT v FROM w WHERE ts BETWEEN 5::TIMESTAMP AND " + waits + "9::TIMESTAMP END ORDER BY v DESC",
                    // both inputs of a join wait as they open: the second one's scan defers its wait after the first one's
                    "SELECT a.v, b.v FROM (w WHERE ts > " + waits + "10::TIMESTAMP END) a ASOF JOIN (w WHERE ts > " + waits + "5::TIMESTAMP END) b",
                    // the bounds a wait reaches and those of a bind variable
                    "SELECT v FROM w LIMIT " + waits + "$1 END"
            };
            bindVariableService.setLong(0, 2);
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            final String[] queries = {
                    // an ON residual that a hash probe evaluates, which reads the bounds of its IN list as it opens
                    "SELECT a.v, b.v FROM w a LEFT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3) ORDER BY a.v, b.v",
                    "SELECT a.v, b.v FROM w a RIGHT JOIN w b ON a.k = b.k AND b.v + a.v IN (" + waits + "1 ELSE 2 END, 3, 51) ORDER BY a.v, b.v",
                    // an aggregate that reads its rows through an order-sensitive projection, whose expressions it opens
                    "SELECT sum(r) FROM (SELECT rnd_int(1, 2, 0) * 0 + (v IN (" + waits + "1 ELSE 2 END, 3))::INT r FROM w)",
                    "SELECT k, sum(r) FROM (SELECT k, rnd_int(1, 2, 0) * 0 + v r FROM w) WHERE r IN (" + waits + "1 ELSE 2 END, 3) GROUP BY k ORDER BY k"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            // a sub-query whose own open waits: its reader passes the wait to the consumer, at a row of the outer query or
            // in a step of the outer open, which waits too
            final String[] queries = {
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3))",
                    "SELECT v FROM w WHERE v = (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))",
                    "SELECT v FROM sy WHERE k IN (SELECT k FROM sy LIMIT " + waits + "2 END)",
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END))",
                    "SELECT v, v < (SELECT max(v) FROM (SELECT v FROM w LIMIT " + waits + "4 END)) l FROM w",
                    // the sub-query that a sub-query's open reads waits on a timer as that open opens it, apart from the
                    // waiting step of the outer open that reads the sub-query
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM w WHERE v <= (SELECT count() + 2 FROM sleep(0.01)))",
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT m FROM (SELECT max(v) m FROM w) WHERE m >= (SELECT count() FROM sleep(0.01)))"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            final String[] queries = {
                    "SELECT x FROM long_sequence(" + waits + "3 END)",
                    "SELECT x, rnd_int(1, 100, 0) r FROM long_sequence(5, " + waits + "1 END, 2)",
                    // a duration of no whole millisecond registers no timer, whose waits would add to the argument's
                    "SELECT count() FROM sleep(" + waits + "0 END)",
                    "SELECT * FROM generate_series(1, " + waits + "5 END)",
                    "SELECT * FROM generate_series(" + waits + "1::TIMESTAMP END, 5::TIMESTAMP, '1U')",
                    "SELECT a.x, b.v FROM long_sequence(" + waits + "2 END) a CROSS JOIN (SELECT v FROM w LIMIT 2) b",
                    "SELECT b.x, a.v FROM (SELECT v FROM w LIMIT 2) a CROSS JOIN long_sequence(" + waits + "2 END) b"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            bindVariableService.setLong(0, 4);
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            // the step of the open that waits reads a sub-query before or after its wait: the open suspends, and the step
            // that runs again after the wait keeps what it read
            final String[] queries = {
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT max(v) FROM w)",
                    "SELECT v FROM w WHERE v <= (SELECT max(v) FROM w) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v, v IN (" + waits + "1 ELSE 2 END) m, v < (SELECT max(v) FROM w) l FROM w",
                    "SELECT k, count() FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3, 7) AND v < (SELECT max(v) FROM w) GROUP BY k ORDER BY k",
                    "SELECT v FROM sy WHERE k IN (SELECT k FROM sy WHERE v < 3) AND v IN (" + waits + "1 ELSE 2 END, 5, 6)",
                    // the scan's intervals read the sub-query, and the scan's keys of an index read
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT max(ts) FROM w)",
                    "SELECT v FROM w WHERE ts < (SELECT max(ts) FROM w) AND ts > " + waits + "10::TIMESTAMP END",
                    "SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v < 3) AND ts > " + waits + "4::TIMESTAMP END"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            for (String sql : new String[]{
                    "SELECT v FROM w LIMIT CASE WHEN wait_wal_table('waiting') THEN 3 ELSE 4 END",
                    "SELECT v FROM w WHERE v IN (CASE WHEN wait_wal_table('waiting') THEN 1 ELSE 2 END, 3)"
            }) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            final String[] queries = {
                    "SELECT v, first_value(CASE WHEN wait_wal_table('waiting') THEN 7 END) OVER (ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, row_number() OVER (PARTITION BY wait_wal_table('waiting')) m FROM w",
                    "SELECT v, max(wait_wal_table('waiting')::INT + v) OVER (PARTITION BY k ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, count(CASE WHEN wait_wal_table('waiting') THEN v END) OVER (PARTITION BY k ORDER BY ts " + following + ") m, "
                            + "row_number() OVER (PARTITION BY wait_wal_table('waiting')) r FROM w"
            };
            for (String sql : queries) {
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                execute("INSERT INTO waiting VALUES (1)");
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, 1, openWaitRows(sql, actual));
                TestUtils.assertEquals(sql, expected, actual);
            }
            // no row reaches the window, which then reads no value and waits for none, as legacy does
            final String empty = queries[0].replace("FROM w", "FROM w WHERE v > 100");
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
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : new String[]{
                        "SELECT min(u) m FROM g",
                        "SELECT t, min(s), max(v) FROM g ORDER BY t",
                        "SELECT k, min(s), max(v) FROM g ORDER BY k",
                        "SELECT a.id, min(g.s), max(g.v) FROM g JOIN a ON g.k = a.id JOIN b ON g.t = b.id ORDER BY a.id",
                        // the sum of a DECIMAL(4, 0), which can overflow, has partial states as well
                        "SELECT a.id, min(g.s), max(g.v), sum(g.t::DECIMAL(4, 0)) FROM g JOIN a ON g.k = a.id JOIN b ON g.t = b.id"
                }) {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                    TestUtils.assertContains(actual, "Partial Group By");
                    TestUtils.printSql(compiler, serial, sql, expected);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        for (int pass = 0; pass < 2; pass++) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            if (sql.contains("ORDER BY")) {
                                TestUtils.assertEquals(sql, expected, actual);
                            } else {
                                TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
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
            final String calls = "first('λ''s'::SYMBOL) label, last(NULL::SYMBOL) missing, sum(v) total FROM sk WHERE v % 7 <> 0";
            for (String sql : new String[]{"SELECT " + calls, "SELECT k, " + calls + " GROUP BY k ORDER BY k",
                    "SELECT ts, " + calls + " SAMPLE BY 1m ALIGN TO FIRST OBSERVATION"}) {
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, sql.contains("SAMPLE BY") ? "Sample By" : "Partial Group By", 4));
                assertParallelMatchesLegacy(compiler, context, sql);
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
            assertParallelMatchesLegacy(compiler, context, "SELECT first('λ''s'::SYMBOL), sum(v) FROM sk WHERE id < 0");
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
            for (String sql : new String[]{
                    "SELECT l.id, r.id, r.d, l.v FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.id FROM l LT JOIN r ON (k) TOLERANCE 10m",
                    "SELECT l.id, r.id FROM l ASOF JOIN r WHERE l.id % 3 = 0",
                    "SELECT l.id, r.id FROM l LT JOIN (SELECT * FROM r WHERE d > 0.5) r ON (k)",
                    "SELECT r.k, count() c, sum(l.id) s FROM l ASOF JOIN r ON (k) ORDER BY r.k",
                    "SELECT l.id, r.id FROM l ASOF JOIN r ON (k) LIMIT -20",
                    "SELECT l.id, r.id, r.ts FROM l SPLICE JOIN r"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testParallelBackwardScan() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY MONTH", context);
            engine.execute("CREATE TABLE d AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT x, ts FROM t ORDER BY ts DESC");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, ts FROM t WHERE x % 7 = 0 ORDER BY ts DESC");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, ts FROM d WHERE x % 3 = 0 ORDER BY ts DESC LIMIT 50_000");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, ts FROM d ORDER BY ts DESC LIMIT -5");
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
            assertParallelMatchesLegacy(compiler, context, sql);
            assertParallelMatchesLegacy(compiler, context, "SELECT l.x, d.y, d.s FROM l LEFT JOIN "
                    + "(SELECT sum(y) y, cast(y%3 as symbol) s FROM r GROUP BY s ORDER BY s) d ON l.x < d.y AND d.s <> '0'");
            assertParallelMatchesLegacy(compiler, context, "SELECT l.x, d.y FROM l FULL JOIN "
                    + "(SELECT y FROM r WHERE y<4 UNION ALL SELECT y FROM r WHERE y>6) d ON l.x + d.y = 6");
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
            assertParallelMatchesLegacy(compiler, context, "SELECT x, x * 2 y FROM big WHERE :flag");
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
            try (TestWorkerPool consumerPool = new TestWorkerPool("batch-consumer", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)) {
                consumerPool.start(LOG);
                try {
                    runOnFiber(engine, consumerPool.getFiberRuntime(), () -> assertParallelMatchesLegacy(compiler, context, "SELECT x, v, x * 2 AS y FROM big WHERE x % 3 = 0"));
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
            runOnFiber(engine, pool.getFiberRuntime(), () -> {
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                assertParallelMatchesLegacy(compiler, context, "SELECT x, v, x * 2 AS y FROM big WHERE x % 3 = 0");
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
                        serial.getBindVariableService().setLong("hi", hi);
                        context.getBindVariableService().setLong("hi", hi);
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(results, context)));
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
                        serial.getBindVariableService().setLong("lo", 1);
                        serial.getBindVariableService().setLong("hi", hi);
                        context.getBindVariableService().setLong("hi", hi);
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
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
            Assert.assertEquals(1, count(compiler, context, "SELECT * FROM table_partitions('groups') WHERE isParquet"));
            engine.execute(allTypesTable(20_000, "HOUR"), context);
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
            assertParallelMatchesLegacyAfterParking(pool, compiler, context, "SELECT * FROM all_types");
            assertParallelMatchesLegacyAfterParking(pool, compiler, context, "SELECT x, ts FROM groups");
            context.changePageFrameSizes(10_000, 10_000);
            assertParallelMatchesLegacyAfterParking(pool, compiler, context, "SELECT x, rpad(x::VARCHAR, 2_000, '.') v FROM narrow");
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
                context.setQueryEngine(QueryEngine.LEGACY);
                final String castFailure;
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM texts WHERE v <= x", context).getRecordCursorFactory()) {
                    castFailure = Chars.toString(assertCastFails(factory, context));
                }
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM texts WHERE v <= x", context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(castFailure, assertCastFails(factory, context));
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
                for (String sql : queries) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (boolean flag : new boolean[]{false, true, true, false}) {
                            context.getBindVariableService().setBoolean("flag", flag);
                            TestUtils.assertEquals(sql + " [flag=" + flag + ", workers=" + workers + ']',
                                    printRows(compiler, context, sql, QueryEngine.LEGACY), printFactoryRows(factory, context));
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
        final String[] queries = {
                // three groups with large sets
                "SELECT k, count_distinct(v) d, count() c FROM shard_sets GROUP BY k ORDER BY k",
                "SELECT k, count_distinct(v) d, sum(v) s FROM shard_sets WHERE v % 3 <> 0 GROUP BY k ORDER BY k",
                // many groups
                "SELECT v % 5_000 g, count() c, max(v) m FROM shard_sets GROUP BY g ORDER BY g",
                "SELECT count() FROM (SELECT DISTINCT v % 7_777 FROM shard_sets)"
        };
        for (int workers : new int[]{4, 20}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE IF NOT EXISTS shard_sets AS (SELECT (x % 3)::int k, x * 7 v, timestamp_sequence('2024-01-01', 1_000_000) ts "
                        + "FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                for (String sql : queries) {
                    assertParallelMatchesLegacy(compiler, context, sql);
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
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, sink);
            final String plan = sink.toString();
            Assert.assertEquals(plan, 3, plan.lines().filter(line -> line.contains("Hash Build")).count());
            Assert.assertEquals(plan, 1, plan.lines().filter(line -> line.contains("Ordered Gather")).count());
            for (long threshold : new long[]{1, Long.MAX_VALUE}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, threshold);
                assertParallelMatchesLegacy(compiler, context, sql);
                assertParallelMatchesLegacy(compiler, context, sql + " limit 13");
                assertParallelMatchesLegacy(compiler, context, sql + " limit -13");
            }
            for (String select : new String[]{"select count(*)", "select count(*), min(u.v), max(w.c)"}) {
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "explain " + select + joins, sink);
                TestUtils.assertContains(sink, "Partial Group By");
                TestUtils.assertNotContains(sink, "Gather");
                Assert.assertEquals(sink.toString(), 3, sink.toString().lines().filter(line -> line.contains("Hash Build")).count());
                assertParallelMatchesLegacy(compiler, context, select + joins);
            }
            engine.execute("truncate table y", context);
            assertParallelMatchesLegacy(compiler, context, "select count(*), min(u.v), max(w.c)" + joins);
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
                final String[] direct = {
                        "SELECT t.id, d.v, d.s FROM t JOIN d ON t.k = d.k",
                        "SELECT t.id, d.v, d.s FROM t LEFT JOIN (SELECT * FROM d WHERE v % 3 = 0) d ON t.k = d.k",
                        // the drivers compute w, so the build copies k and w and reads s from the scan's pages
                        "SELECT t.id, d.s, d.w, d.k FROM t JOIN (SELECT k, s, v * 2 w FROM d) d ON t.k = d.k",
                        // the filter empties three of every four morsels of d
                        "SELECT t.id, d.v, d.s FROM t JOIN (SELECT * FROM d WHERE v % 256 < 64) d ON t.k = d.k",
                        "SELECT t.id, d.v, e.w FROM t JOIN d ON t.k = d.k JOIN e ON t.j = e.j",
                        "SELECT count(*), max(d.s) FROM t JOIN d ON t.k = d.k",
                        // the drivers that read the groups of an aggregate feed the build as those of a scan do
                        "SELECT t.id, d.m FROM t JOIN (SELECT k, max(v) m FROM d GROUP BY k) d ON t.k = d.k",
                        // one driver puts the rows out, and the drivers take its batches
                        "SELECT t.id, d.v FROM t JOIN (d LIMIT 1_000) d ON t.k = d.k"
                };
                for (String sql : direct) {
                    ownerBatches.set(0);
                    assertParallelMatchesLegacy(compiler, context, sql);
                    Assert.assertEquals(sql, 0, ownerBatches.get());
                }
                // a FULL step builds the smaller input, which is the slave when the slave's filter leaves its row count unknown
                for (String sql : new String[]{"SELECT t.id, d.v FROM t RIGHT JOIN d ON t.k = d.k",
                        "SELECT t.id, d.v FROM t FULL JOIN (SELECT * FROM d WHERE v > 0) d ON t.k = d.k"}) {
                    ownerBatches.set(0);
                    assertParallelOuterJoinMatchesLegacy(compiler, context, sql, 0);
                    Assert.assertEquals(sql, 0, ownerBatches.get());
                }
                // the owner collects the rows that one driver puts out when the query has no other
                ownerBatches.set(0);
                assertParallelMatchesLegacy(compiler, context, "SELECT /*+ parallel(1) */ t.id, d.v FROM t JOIN (d LIMIT 1_000) d ON t.k = d.k");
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
                        // Filter p so both inputs have unknown size and both engines hash d as the build side.
                        final String sql = "SELECT p.id, d.v FROM (SELECT * FROM p WHERE id > 0) p JOIN (SELECT * FROM d WHERE test_latched_counter()) d ON p.k = d.k" + limit;
                        final StringSink expected = new StringSink();
                        final StringSink actual = new StringSink();
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.LEGACY);
                        TestUtils.printSql(compiler, context, sql, expected);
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
                        assertRowsMatchLegacy(compiler, context, sql, expected, actual);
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
    public void testParallelHashCountMatchesLegacyAndEmitsNoRows() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 40)::int END k FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 30)::int END k, x v FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE none (k INT, v LONG)", context);
            context.changePageFrameSizes(256, 256);
            try {
                for (String kind : new String[]{"JOIN", "LEFT JOIN"}) {
                    for (String build : new String[]{"d", "none", "(SELECT * FROM d WHERE v % 2 = 0)"}) {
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
                        assertParallelMatchesLegacy(compiler, context, sql);
                    }
                }
                // a residual or a later filter reads the joined rows, so the probe joins them
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM p JOIN d ON p.k = d.k AND d.v > p.k");
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM p LEFT JOIN d ON p.k = d.k WHERE d.v IS NULL OR d.v > 5");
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
                // Verify fused JoinProbe -> GroupDriver::push produces exact legacy results too.
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*), max(d1.v) FROM p1 JOIN d1 ON p1.k = d1.k");
                // Decline stage-run fusion so JoinProbe.execute() handles both probes directly.
                engine.getBatchTestHooks().setStageRunsDeclined(true);
                // the counting probe takes its input batch in one call, which emits no row
                probeCalls.set(0);
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM p1 JOIN d1 ON p1.k = d1.k");
                final int countingCalls = probeCalls.get();
                Assert.assertTrue(countingCalls > 0);
                // a probe that joins the same input batch emits its 4,194,304 rows in batches of 2,048, a call each
                probeCalls.set(0);
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*), max(d1.v) FROM p1 JOIN d1 ON p1.k = d1.k");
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
            final String right = "SELECT p.id, big.w FROM p RIGHT JOIN big ON p.k = big.k";
            // both FULL steps build the smaller p when they execute, the first its master and the second its slave, so
            // their unmatched rows have no w
            final String full = "SELECT p.id, big.w FROM p FULL JOIN big ON p.k = big.k AND big.w % 3 <> 0";
            final String smaller = "SELECT big.w, p.id FROM big FULL JOIN p ON p.k = big.k";
            assertParallelOuterJoinMatchesLegacy(compiler, context, right, 0);
            assertParallelOuterJoinMatchesLegacy(compiler, context, full, 1);
            assertParallelOuterJoinMatchesLegacy(compiler, context, smaller, 0);
            assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT p.id, big.w FROM p RIGHT JOIN big ON p.k = big.k WHERE big.w % 5 = 0", 0);
            // a sort over the join reads the symbol tables of both drivers' outputs
            assertParallelMatchesLegacy(compiler, context, "SELECT p.id, big.w, big.s FROM p RIGHT JOIN big ON p.k = big.k ORDER BY big.w DESC LIMIT 20");
            assertPlanLine(compiler, context, right, "Hash Right Join", 4);
            assertPlanLine(compiler, context, smaller, "Hash Full Join", 4);
            // a filter over the unmatched rows runs on the drivers that emit them: the query's thread waits for a worker, once
            // and not under legacy, which filters them on that thread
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
                    } else if (!hasWaited && context.getQueryEngine() == QueryEngine.BATCH) {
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
                assertParallelOuterJoinMatchesLegacy(compiler, context, right + " WHERE CASE WHEN p.id IS NULL THEN test_latched_counter() ELSE false END", 0);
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
                context.setQueryEngine(QueryEngine.LEGACY);
                final long expected = count(compiler, context, right);
                context.setQueryEngine(QueryEngine.BATCH);
                Assert.assertEquals(expected, count(factory, context));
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
            for (String build : new String[]{"one", "none"}) {
                for (String kind : new String[]{"JOIN", "LEFT JOIN"}) {
                    assertParallelMatchesLegacy(compiler, context, "SELECT t.id, b.w FROM t " + kind + " " + build + " b ON t.k = b.k");
                }
                assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT t.id, b.w FROM t RIGHT JOIN " + build + " b ON t.k = b.k", 0);
                assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT t.id, b.w FROM t FULL JOIN " + build + " b ON t.k = b.k", 0);
                // the probing input holds no row
                assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT t.id, b.w FROM (SELECT * FROM t WHERE id < 0) t RIGHT JOIN "
                        + build + " b ON t.k = b.k", 0);
            }
        });
    }

    @Test
    public void testParallelHashJoinExplain() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::int id, (x % 100)::int k, x::timestamp ts FROM long_sequence(50_000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 2)::int v, x::int k FROM long_sequence(300))", context);
            assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k AND t.id < u.v", 0);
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
    public void testParallelHashJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(3_000, "HOUR"), context);
            engine.execute("CREATE TABLE b AS (SELECT * FROM all_types WHERE a_int % 3 = 0)", context);
            final String[] columns = {
                    "a_char", "a_int", "a_ipv4", "a_long", "a_date", "a_double", "a_geoint", "a_decimal8", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                    "a_string", "a_varchar", "a_symbol", "ts"
            };
            for (String column : columns) {
                final String on = " ON a." + column + " = b." + column;
                assertParallelMatchesLegacy(compiler, context, "SELECT a.ts, b.ts FROM all_types a JOIN b" + on);
                assertParallelMatchesLegacy(compiler, context, "SELECT a.ts, b.ts, b." + column + " FROM all_types a LEFT JOIN b" + on
                        + " AND b.a_long % 2 = 0");
                assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT a.a_long, b.ts FROM all_types a RIGHT JOIN b" + on, 0);
                assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT a.a_long, b.ts FROM all_types a FULL JOIN b" + on
                        + " AND a.a_int < b.a_int", 0);
            }
            assertParallelMatchesLegacy(compiler, context, "SELECT a.ts, b.ts FROM all_types a JOIN b "
                    + "ON a.a_int = b.a_int AND a.a_symbol = b.a_symbol AND a.a_long256 = b.a_long256 AND a.a_varchar = b.a_varchar");
            assertParallelOuterJoinMatchesLegacy(compiler, context, "SELECT a.a_long, b.ts FROM all_types a RIGHT JOIN b "
                    + "ON a.a_uuid = b.a_uuid AND a.a_decimal256 = b.a_decimal256", 0);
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
            final String[] ordered = {
                    "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k",
                    "SELECT t.id, u.w, u.s FROM t LEFT JOIN u ON t.k = u.k AND u.s <> 'b'",
                    "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k AND t.s = u.s",
                    "SELECT t.id, u.w FROM t LEFT JOIN u ON t.v = u.v AND u.w > t.id % 1_000",
                    "SELECT t.id, u.w, u2.w FROM t JOIN u ON t.k = u.k LEFT JOIN u u2 ON t.v = u2.v WHERE u2.w % 2 = 0 OR u2.w IS NULL",
                    // a probing input that is no table scan, and an INNER step that builds the smaller input at execution
                    "SELECT x.k, x.c, u.w FROM (SELECT k, count() c FROM t GROUP BY k) x JOIN u ON x.k = u.k ORDER BY x.k, u.w",
                    "SELECT a.id, b.w FROM (SELECT * FROM t WHERE id % 2 = 0) a JOIN (SELECT * FROM u WHERE w > 6) b ON a.k = b.k"
            };
            for (String sql : ordered) {
                assertParallelMatchesLegacy(compiler, context, sql);
                assertPlanLine(compiler, context, sql, "Join", 4);
            }
            // the drivers run the probe and the projection above it together
            final ProbeWitness witness = new ProbeWitness(engine, "io.questdb.griffin.batch.expr.NativeRun", "execute");
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(witness);
            try {
                assertParallelMatchesLegacy(compiler, context, ordered[1]);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
            }
            Assert.assertTrue("no worker probed", witness.hasWorkerRun());
        });
    }

    @Test
    public void testParallelHashJoinReadsOnlyMatchedWideBuildValues() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table p as (select case when x % 12000 = 0 then 7 else -1 end::int k from long_sequence(24000))", context);
            engine.execute("create table d as (select (x % 1000)::int k, x id, '" + "z".repeat(2048)
                    + "'::varchar payload from long_sequence(12000))", context);
            context.changePageFrameSizes(512, 512);
            final String sql = "select d.id, d.payload from p join d on p.k = d.k";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "d", "payload", 5L << 20, 4));
            try {
                assertParallelMatchesLegacy(compiler, context, sql);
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
            for (String limit : new String[]{" limit 37", " limit -2", " limit -41,-4", ""}) {
                assertParallelMatchesLegacy(compiler, context, sql + limit);
                // the matches of a probing row have no order, the probing rows keep theirs
                final String timestamps = "select ts from (" + sql + limit + ")";
                TestUtils.assertEquals(timestamps, printRows(compiler, context, timestamps, QueryEngine.LEGACY), printRows(compiler, context, timestamps, QueryEngine.BATCH));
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
            assertParallelMatchesLegacy(compiler, context, "SELECT a.id, b.id" + join);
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
            assertParallelMatchesLegacy(compiler, context, query + " ORDER BY i.asset_class, v.country");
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
            final String sql = "SELECT a.k, b.k, sum(t.price * t.qty) total, sum(t.qty::DECIMAL(4, 0)) lots, max(test_timestamp_counter(t.qty::TIMESTAMP)) FROM t JOIN a ON t.a = a.id "
                    + "JOIN b ON t.b = b.id WHERE t.qty > 0 GROUP BY a.k, b.k ORDER BY a.k, b.k";
            assertParallelMatchesLegacy(compiler, context, sql);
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
            final String join = " FROM li l JOIN pa p ON l.pk = p.pk";
            for (String sql : new String[]{
                    "SELECT t, y, sum(v) revenue, count() c FROM (SELECT p.type t, l.sd % 3 y, l.price * (1 - l.disc) v" + join + ") ORDER BY t, y",
                    "SELECT sum(v) revenue, sum(-v) loss, sum(d) promo, sum(e) standard, count() c FROM (SELECT l.price * (1 - l.disc) v, "
                            + "CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END d, "
                            + "CASE p.type WHEN 'STANDARD' THEN l.price * l.disc ELSE 0 END e" + join + ")",
                    "SELECT t, avg(v) a, max(v) m FROM (SELECT p.type t, l.price + l.disc v" + join + ") ORDER BY t",
                    "SELECT t, max(v) m, count(v) c FROM (SELECT p.type t, l.w * l.w v" + join + ") ORDER BY t",
                    "SELECT max(v) m, count() c FROM (SELECT l.w * l.w v" + join + ")"
            }) {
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
                    final String failure = failureOf(compiler, context, sql, QueryEngine.LEGACY);
                    Assert.assertNotNull(failure);
                    Assert.assertEquals(sql, failure, failureOf(compiler, context, sql, QueryEngine.BATCH));
                } else {
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            }
            // a first value, which reads the order of the rows of its group, has partial states as well
            final String layout = "SELECT t, first(v) f, sum(v) s FROM (SELECT p.type t, l.price * (1 - l.disc) v" + join + ")";
            final String plan = explainBatch(compiler, context, layout);
            Assert.assertEquals(layout, 1, countPlanLines(plan, "Partial Group By", 4));
            TestUtils.assertContains(layout, plan, "merges partial groups");
            TestUtils.assertEquals(layout, sortedRows(printRows(compiler, context, layout, QueryEngine.LEGACY)),
                    sortedRows(printRows(compiler, context, layout, QueryEngine.BATCH)));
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
            final String join = " FROM l JOIN p ON l.pk = p.pk";
            final String[] partial = {
                    "SELECT sum(l.price * (1 - l.disc)) revenue, sum(CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END) promo, count()" + join,
                    "SELECT sum(l.q * p.pk), min(l.price), max(p.type), count(p.type)" + join,
                    "SELECT avg(l.price + l.disc), sum(coalesce(l.price, l.disc))" + join,
                    "SELECT sum(l.price / (l.disc + 1))" + join,
                    "SELECT sum(l.w * l.w)" + join
            };
            for (String sql : partial) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(sql, plan, "merges partial groups");
                TestUtils.assertNotContains(sql, plan, "restores probe order");
            }
            final String sum = "SELECT sum(l.f * p.pk)" + join;
            final String plan = explainBatch(compiler, context, sum);
            Assert.assertEquals(plan, 1, countPlanLines(plan, "Partial Group By", 4));
            TestUtils.assertContains(plan, "merges the partial states of the morsels in scan order");
            assertWithinNumericRule(printRows(compiler, context, sum, QueryEngine.LEGACY), printRows(compiler, context, sum, QueryEngine.BATCH));
        });
    }

    @Test
    public void testParallelJoins() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 1_000)::int k, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x::int k, x * 3 w, rnd_symbol('a', 'b', 'c') s FROM long_sequence(700))", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.w, t.v FROM t JOIN u ON t.k = u.k WHERE t.id % 3 = 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.w, u.s FROM t LEFT JOIN u ON t.k = u.k AND u.s <> 'b'");
            assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k WHERE t.v LIKE 'a%' LIMIT 10_000");
            assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k LIMIT -20");
            assertParallelMatchesLegacy(compiler, context, "SELECT u.s, count() c, sum(t.id) s FROM t JOIN u ON t.k = u.k ORDER BY u.s");
            // parallel drivers scan the build input, and each probe row's 300 matches come out last inserted first
            assertParallelMatchesLegacy(compiler, context, "SELECT u.k, t.id FROM u LEFT JOIN t ON u.k = t.k AND t.id % 7 <> 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT u.k, t.id FROM u LEFT JOIN t ON u.k = t.k LIMIT -500");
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
            final CounterCanceller canceller = new CounterCanceller(engine, 100_000);
            // groups that hash their keys, and groups in the order of a stream key
            for (String keys : new String[]{"k", "timestamp_floor('1h', ts) h, k"}) {
                final String sql = "select " + keys + ", min(v), max(v), sum(v), count(), max(test_timestamp_counter(ts)) from g";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    canceller.assertCancels(context, factory);
                    Assert.assertEquals(4001, count(factory, context));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                assertParallelMatchesLegacy(compiler, context, sql + " order by k");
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
            assertParallelMatchesLegacy(compiler, context, "SELECT x, x * 3 y FROM long_sequence(20_000) WHERE x % 2 = 0");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                engine.execute("CREATE TABLE t AS (SELECT x, rnd_double() d FROM long_sequence(300_000, 3, 4))", context);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertParallelMatchesLegacy(compiler, context, "SELECT x, d FROM t WHERE x % 2 = 0");
            Assert.assertEquals(300_000, count(compiler, context, "SELECT * FROM t"));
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
                    // a context may count the thread that runs it as a worker, as legacy's tests do
                    try (SqlExecutionContextImpl oneWorker = TestUtils.createSqlExecutionCtx(engine, 1)) {
                        for (SqlExecutionContext executionContext : new SqlExecutionContext[]{context, oneWorker}) {
                            assertParallelMatchesLegacy(compiler, executionContext, "SELECT i, sum(l) FROM tab GROUP BY i ORDER BY i");
                            assertParallelMatchesLegacy(compiler, executionContext, "SELECT l, i FROM tab WHERE l % 7 = 0");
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
                assertBatchMatchesLegacy("SELECT count() FROM tab");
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
            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp(0, MicrosTimestampDriver.floor("2024-01-02T10:00:00.000000Z"));
            assertParallelMatchesLegacy(compiler, context, "SELECT x, ts FROM t WHERE ts > $1 AND x % 2 = 0");
        });
    }

    @Test
    public void testParallelScanMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'", context);
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v, rnd_symbol('a', 'b', NULL) s FROM long_sequence(400_000))", context);
            Assert.assertEquals(10, count(compiler, context, "SELECT * FROM table_partitions('all_types') WHERE isParquet"));
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM big");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, v FROM big WHERE x % 3 = 1 LIMIT -5_000,-17");
            assertParallelMatchesLegacy(compiler, context, "SELECT ts FROM all_types WHERE a_int > 0 ORDER BY ts DESC LIMIT -3_000");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, v, s, x * 3 AS y FROM big WHERE s = 'a' OR x % 1_000 = 0");
            context.changePageFrameSizes(100, 1_000);
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM all_types");
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM all_types WHERE a_symbol LIKE '%a%' OR a_int > 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT " + caseProjection() + " FROM all_types WHERE a_long % 3 = 0");
        });
    }

    @Test
    public void testParallelScanWithOneWorker() throws Exception {
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x, x::VARCHAR v FROM long_sequence(300_000))", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT x, v, x + 1 AS y FROM big WHERE x % 7 <> 0");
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
            for (String sql : new String[]{
                    "SELECT k FROM t UNION SELECT k FROM u",
                    "SELECT k, s FROM t WHERE k % 3 = 0 UNION ALL SELECT k, s FROM u WHERE k % 5 = 0",
                    "SELECT k FROM t EXCEPT SELECT k FROM u",
                    "SELECT k, s FROM t EXCEPT ALL SELECT k, s FROM u",
                    "SELECT k FROM u INTERSECT SELECT k FROM t",
                    "SELECT k, s FROM t INTERSECT ALL SELECT k, s FROM u",
                    "SELECT k, ts FROM t UNION ALL SELECT k, ts FROM u ORDER BY ts",
                    "SELECT * FROM (SELECT k, s FROM t EXCEPT SELECT k, s FROM u) ORDER BY k, s LIMIT 7"
            }) {
                assertParallelSetRowsMatchLegacy(compiler, context, sql);
            }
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
            for (String op : new String[]{"UNION", "INTERSECT", "EXCEPT"}) {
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
                assertParallelMatchesLegacy(compiler, context, sql);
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
            try {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.execute("alter table t convert partition to parquet list '1970-01-01'", context);
                    }
                    for (String predicate : new String[]{"id % 5 <> 0", "s = 'b'"}) {
                        String rows = " from (select id, k, ts from t where " + predicate + " order by ts desc limit 6000) order by k";
                        assertParallelMatchesLegacy(compiler, context, "select id" + rows + " limit 2");
                        assertParallelMatchesLegacy(compiler, context, "select id" + rows + " limit -3");
                    }
                    assertParallelMatchesLegacy(compiler, context, "select id from t where id % 5 <> 0 order by k limit 2");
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
            assertParallelMatchesLegacy(compiler, context, "SELECT x FROM t WHERE x > (SELECT max(x) - 1_000 FROM u) OR x < (SELECT min(x) FROM u)");
            assertParallelMatchesLegacy(compiler, context, "SELECT x, x > (SELECT avg(x) FROM u) k FROM t WHERE x % 3 = 0");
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
                serial.setQueryEngine(QueryEngine.LEGACY);
                for (String join : new String[]{"ASOF JOIN s ON (k) TOLERANCE 3m", "LT JOIN s TOLERANCE 2m", "ASOF JOIN s ON (k, sym)", "LT JOIN s ON (sym)"}) {
                    for (String order : new String[]{"", " ORDER BY m.ts DESC"}) {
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
                                Assert.assertEquals(expected.getRecord().getLong(0), cursor.getRecord().getLong(0));
                                Assert.assertEquals(expected.getRecord().getLong(1), cursor.getRecord().getLong(1));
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
                final String descendingMaster = "SELECT l.id, s.id FROM (SELECT * FROM m ORDER BY ts DESC) l ASOF JOIN s";
                final SqlException legacyError = Assert.assertThrows(SqlException.class, () -> {
                    try (RecordCursorFactory ignored = compiler.compile(descendingMaster, serial).getRecordCursorFactory()) {
                        Assert.fail("expected descending master to be rejected");
                    }
                });
                TestUtils.assertContains(legacyError.getFlyweightMessage(), "left");
                // the batch engine reads the table in time order instead
                TestUtils.assertSqlCursors(compiler, serial, "SELECT m.id, s.id FROM m ASOF JOIN s ORDER BY m.id", descendingMaster + " ORDER BY l.id", LOG);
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
            assertParallelMatchesLegacy(compiler, context, "SELECT x FROM t WHERE x % 3 = 0 UNION ALL SELECT x FROM u WHERE x % 5 = 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u) LIMIT 299_990, 300_010");
            assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u) LIMIT 7");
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
                for (String filter : new String[]{"", " WHERE id % 5 != 1"}) {
                    final String sql = "SELECT id, avg(v) OVER (PARTITION BY " + key + ") FROM bucket_avg" + filter;
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                    assertParallelMatchesLegacy(compiler, context, sql);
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
                final String sql = "SELECT id, avg(v) OVER (PARTITION BY k), first_value(id) OVER (PARTITION BY k),"
                        + " last_value(v) OVER (PARTITION BY k), nth_value(id, 1_000) OVER (PARTITION BY k) FROM ordered_slices" + filter;
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                assertParallelMatchesLegacy(compiler, context, sql);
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
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testParallelismWalApplicationRunsEachParallelShapeOnOneDriver() throws Exception {
        // the WAL apply job compiles the UPDATE of a WAL table again, in a context that applies the transaction in one
        // thread: each sub-query below runs a stage on four drivers for a context of four workers, a hash join, a
        // GROUP BY whose groups the join's drivers finalize in partitions, a window over partitions of its rows and the
        // scan under a sort, and in the WAL application every stage runs on one driver, a stage that would run on
        // several notes why, and the execution builds the key table of a join in one partition; the batch engine applies
        // the rows legacy applies to a copy of the table. A WAL UPDATE reads no other table, so its sub-queries read the
        // table itself. The joins' builds have enough rows, whose ids lie far apart, that several tasks merge them
        assertMemoryLeakOnPlanCapacityWorkers(4, () -> {
            for (String table : new String[]{"par_legacy", "par_batch"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x * 1_000_003 id, (x % 50)::INT k, ('i' || x)::SYMBOL s, ('k' || (x % 50))::SYMBOL g, 0L v,"
                        + " timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            parallelismApplyWal();
            // each sub-query, the symbol the UPDATE matches its rows by, the operation that runs on four drivers at four
            // workers and those that run on one in the WAL application and note why
            final String[][] shapes = {
                    {"SELECT a.s FROM %1$s a JOIN %1$s b ON a.id = b.id WHERE a.k < 25", "s", "Hash Join", "Hash Join"},
                    {"SELECT g FROM (SELECT a.g, sum(b.id) total, sum(b.k::DECIMAL(4, 0)) ks FROM %1$s a JOIN %1$s b ON a.id = b.id GROUP BY a.g) WHERE total %% 3 = 0 AND ks >= 0", "g",
                            "Partial Group By", "Group By,Hash Join"},
                    {"SELECT s FROM (SELECT s, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM %1$s) WHERE rn <= 3", "s",
                            "Cached Window", "Table Scan"},
                    {"SELECT s FROM (SELECT s, k, id FROM %1$s WHERE k > 3 ORDER BY k DESC, id)", "s", "Table Scan", "Table Scan"}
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
                        // returns legacy's rows
                        final String ordered = "SELECT * FROM (" + sql + ") ORDER BY 1";
                        final String expected = printRows(compiler, query, ordered, QueryEngine.LEGACY);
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
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (String update : updates) {
                    execute(String.format(update, "par_legacy"));
                }
                parallelismApplyWal();
                Assert.assertEquals(0, generations.get());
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
            for (String table : new String[]{"par_legacy", "par_batch"}) {
                assertQuery("SELECT sum(v & 1) joined, sum((v & 2) / 2) grouped, sum((v & 4) / 4) windowed, sum((v & 8) / 8) sorted FROM " + table)
                        .noLeakCheck().expectSize().noRandomAccess().returns("joined\tgrouped\twindowed\tsorted\n100000\t64000\t150\t184000\n");
            }
            assertSqlCursors("SELECT * FROM par_legacy", "SELECT * FROM par_batch");
        });
    }

    @Test
    public void testPendingAggregateNoStageSuspends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String value = "CASE WHEN test_latched_counter() AND (v <> 4 OR wait_wal_table('waiting')) THEN v END";
            // the stage ahead of the aggregate computes each argument once per row, where legacy computes it for every group
            // that a row joins, one of each grouping set, or only for the rows an aggregate reads; a key that is fixed for the
            // execution waits as well
            assertWaitSuspends(1, -1, false,
                    "SELECT k, count_distinct(" + value + ") FROM w GROUP BY GROUPING SETS ((k), ()) ORDER BY k",
                    "SELECT wait_wal_table('waiting') b, count_distinct(" + value + ") FROM w GROUP BY b",
                    // v = 8 starts the second bucket
                    "SELECT ts, first((CASE WHEN test_latched_counter() AND (v <> 8 OR wait_wal_table('waiting')) THEN v END)::VARCHAR) "
                            + "FROM w SAMPLE BY 7U ALIGN TO FIRST OBSERVATION"
            );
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
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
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
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        final StringSink actual = new StringSink();
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try {
                            printSql(sql, actual);
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                        TestUtils.assertEquals(sql, expected, actual);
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
            final String[] queries = {
                    "SELECT sum(y) FROM (SELECT x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting'))",
                    "SELECT k, first(y), sum(y), count() FROM (SELECT x % 2 k, x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting')) GROUP BY k ORDER BY k",
                    "SELECT k, sum(y) FROM (SELECT x % 2 k, x * 2 y FROM seq WHERE x <> 3 OR wait_wal_table('waiting') LIMIT 4) GROUP BY k ORDER BY k"
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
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
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    TestUtils.assertEquals(sql, expected, actual);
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
            // the aggregate reads a random projection, through a filter that waits or computing a value that waits, row by
            // row as legacy does, and returns legacy's rows for the same random seed
            final String[] queries = {
                    "SELECT sum(r), count() FROM (SELECT * FROM (SELECT rnd_int(1, 1_000, 0) r, x FROM seq) WHERE x <> 3 OR wait_wal_table('waiting'))",
                    "SELECT x % 2 k, sum(r), first(r) FROM (SELECT * FROM (SELECT rnd_int(1, 1_000, 0) r, x FROM seq) WHERE x <> 3 OR wait_wal_table('waiting')) ORDER BY k",
                    // the random projection waits, and the aggregate reads its values as it computes them
                    "SELECT sum(r), count(), max(r) FROM (SELECT CASE WHEN x <> 3 OR wait_wal_table('waiting') THEN rnd_int(1, 1_000, 0) END r FROM seq)"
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
                for (String sql : queries) {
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
                    final StringSink expected = new StringSink();
                    sqlExecutionContext.setRandom(new Rnd(1, 2));
                    printSql(sql, expected);
                    TestUtils.assertEquals(sql, expected, actual);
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
            // the offset it reads from a column, as legacy rejects it
            final String sql = "SELECT v, lag(CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END, v) OVER (ORDER BY ts), "
                    + "sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM w";
            final String legacy = compileFailure(sql, QueryEngine.LEGACY);
            Assert.assertNotNull(legacy);
            Assert.assertEquals(legacy, compileFailure(sql, QueryEngine.BATCH));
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
            // rather than polling, the suspended query returns legacy's rows once the WAL applies, and it computes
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
                for (String sql : queries) {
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
                    final StringSink expected = new StringSink();
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), expected);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), expected);
                        }
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql, TestLatchedCounterFunctionFactory.getCount() - calls, calls);
                    expected.clear();
                    printSql(sql, expected);
                    TestUtils.assertEquals(sql, expected, actual);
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
        // launches them on the workers, with legacy's rows
        assertMemoryLeak(() -> {
            planCapacityTables();
            try (
                    PlanCapacityWorkers workers = new PlanCapacityWorkers(4);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = TestUtils.createSqlExecutionCtx(engine, 1);
                    SqlExecutionContextImpl parallel = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (String sql : PLAN_CAPACITY_QUERIES) {
                    TestUtils.assertContains(sql, planCapacityPlan(compiler, parallel, sql), "|       4 |");
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    final long launches = workers.getLaunches();
                    planCapacityRun(compiler, parallel, sql, expected, 5);
                    Assert.assertTrue(sql, workers.getLaunches() > launches);
                }
            }
        });
    }

    @Test
    public void testPlanCapacityPoollessContextPlansTheOneDriverItRuns() throws Exception {
        // without a query dispatcher the owner runs the drivers of a segment in turn: a context of 4 shared query workers
        // plans, builds and runs one driver as a context of one worker does, with legacy's rows, and holds the memory a
        // context of one worker holds
        assertMemoryLeak(() -> {
            Assert.assertNull(engine.getMessageBus().getQueryParallelFiberDispatcher());
            planCapacityTables();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl serial = TestUtils.createSqlExecutionCtx(engine, 1);
                    SqlExecutionContextImpl poolless = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (String sql : PLAN_CAPACITY_QUERIES) {
                    final String plan = planCapacityPlan(compiler, serial, sql);
                    TestUtils.assertEquals(sql, plan, planCapacityPlan(compiler, poolless, sql));
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    final long used = planCapacityRun(compiler, serial, sql, expected, 1);
                    Assert.assertEquals(sql, used, planCapacityRun(compiler, poolless, sql, expected, 1));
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
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String sql : new String[]{projected, computed}) {
                    TestUtils.assertEquals(sql, printRows(compiler, serial, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
                }
            }
        });
    }

    @Test
    public void testPlansDecideExpressionsWithoutBuildingTheirFunctions() throws Exception {
        // the plan of a node decides what its expressions are from their bound calls and creates none of their functions,
        // which each execution creates as it builds the node: a random function's generator and a symbol pattern's match,
        // whose arguments the creation checks, fail at the same position with the same text as in legacy, under SELECT and
        // under EXPLAIN, at the top of a query and in a sub-query
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sp AS (SELECT x id, CASE WHEN x % 7 != 0 THEN 'v' || (x % 40) END::SYMBOL s, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            for (String expression : new String[]{"s ~ '^v1'", "s !~ '2$'", "s LIKE 'v1%'", "s NOT LIKE '%3'", "s ILIKE 'V_'",
                    "s ~ '^v1' AND id % 3 = 0", "NOT (s LIKE 'v%' AND s ~ '9')"}) {
                assertParallelMatchesLegacy(compiler, context, "SELECT count() c, sum(id) t FROM sp WHERE " + expression);
                assertParallelMatchesLegacy(compiler, context, "SELECT id, " + expression + " m FROM sp WHERE id > 4_900");
                assertParallelMatchesLegacy(compiler, context, "SELECT id FROM sp WHERE id < (SELECT count() FROM sp WHERE " + expression + ") AND id % 100 = 0");
            }
            for (String source : new String[]{"SELECT id FROM sp WHERE %s", "SELECT id, %s v FROM sp", "SELECT id FROM sp WHERE id > (SELECT count() FROM sp WHERE %s)"}) {
                for (String expression : new String[]{"s ~ '['", "s !~ 'a{'", "rnd_int(5, 1, 0) > 0", "rnd_str(4, 2, 0) != 'a'", "rnd_long(0, 3, -1) = 1",
                        "rnd_varchar(5, 1, 0) = 'a'", "rnd_double_array(-1) = NULL"}) {
                    final String sql = source.replace("%s", expression);
                    final ObjList<String> errors = new ObjList<>();
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        for (String prefix : new String[]{"", "EXPLAIN "}) {
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(queryEngine);
                            try (RecordCursorFactory ignored = compiler.compile(prefix + sql, context).getRecordCursorFactory()) {
                                Assert.fail(queryEngine + ": " + prefix + sql);
                            } catch (SqlException e) {
                                errors.add((e.getPosition() - prefix.length()) + ": " + e.getFlyweightMessage());
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                        }
                    }
                    for (int i = 1; i < errors.size(); i++) {
                        Assert.assertEquals(sql, errors.getQuick(0), errors.getQuick(i));
                    }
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
            // w.v = 4 by its last, u.v = 7, which first() does not read; the batch engine repeats the call that waits,
            // legacy the update
            final String window = " FROM w WINDOW JOIN u ON (k) RANGE BETWEEN 3 microsecond PRECEDING AND 3 microsecond FOLLOWING";
            final List<String> queries = new ArrayList<>();
            for (String condition : new String[]{"w.v <> 5 OR u.v <> 2", "w.v <> 4 OR u.v <> 7"}) {
                final String value = "CASE WHEN test_latched_counter() AND (" + condition + " OR wait_wal_table('waiting')) THEN u.v";
                for (String call : new String[]{"last(" + value + "::VARCHAR END)", "count_distinct(" + value + " END)",
                        "string_agg(" + value + "::VARCHAR END, ',')", "max(" + value + "::STRING END)"}) {
                    queries.add("SELECT w.v, " + call + window);
                }
                if (queries.size() == 4) {
                    queries.add("SELECT w.v, first(" + value + "::VARCHAR END)" + window);
                }
            }
            // the batch engine computes the argument of each pair once, legacy only for the rows an aggregate reads
            assertWaitSuspends(1, -1, false, queries.toArray(new String[0]));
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
            final List<String> queries = new ArrayList<>();
            for (String[] call : calls) {
                for (int row : new int[]{2, 59}) {
                    queries.add("SELECT k, " + call[0] + waitingValue(call[1], row) + call[2] + " FROM w GROUP BY k ORDER BY k");
                }
            }
            for (String first : new String[]{"v::VARCHAR", "sy", "u", "ARRAY[v::DOUBLE]"}) {
                queries.add("SELECT k, first(" + waitingValue(first, 2) + ") FROM w GROUP BY k ORDER BY k");
            }
            // grouping sets, a key fixed for the execution that waits, and the buckets of a SAMPLE BY, the wait at the last
            // row of a group
            final String last = "last(" + waitingValue("v::VARCHAR", 59) + ")";
            queries.add("SELECT k, sy, " + last + ", count() FROM w GROUP BY ROLLUP(k, sy) ORDER BY k, sy");
            queries.add("SELECT k, " + last + " FROM w GROUP BY GROUPING SETS ((k), ()) ORDER BY k");
            queries.add("SELECT wait_wal_table('waiting') b, k, " + last + " FROM w GROUP BY b, k ORDER BY k");
            final String lastOfBucket = "last(" + waitingValue("v::VARCHAR", 60) + ")";
            queries.add("SELECT ts, k, " + lastOfBucket + " FROM w SAMPLE BY 4U ALIGN TO FIRST OBSERVATION");
            queries.add("SELECT ts, " + lastOfBucket + " FROM w SAMPLE BY 4U FILL(PREV)");
            // the batch engine computes the argument of each row once, legacy only for the rows an aggregate reads
            assertWaitSuspends(1, -1, false, queries.toArray(new String[0]));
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
            // the random values come row by row, as in legacy, and the aggregate reads them; a wait in a filter of the chain,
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
            assertWaitSuspends(1, queries);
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
            final String[] sql = new String[queries.length];
            for (int i = 0; i < queries.length; i++) {
                sql[i] = queries[i][0];
            }
            // the batch engine computes a value once per row for the aggregates that share it, legacy for each of them
            assertWaitSuspends(4, 100, false, sql);
        });
    }

    @Test
    public void testResumeWindowThatCannotResumeWithWaitingValueFixedForTheExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            // the frame of following rows keeps the window from resuming a call, and the only value that waits is fixed for
            // the execution, which the window reads as it is: no stage computes anything ahead of the window
            assertBatchMatchesLegacy("SELECT v, sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING), "
                    + "max(CASE WHEN wait_wal_table('waiting') THEN k END) OVER (ORDER BY ts) FROM w");
            assertBatchMatchesLegacy("SELECT v, first_value(v) OVER (PARTITION BY wait_wal_table('waiting') ORDER BY ts "
                    + "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM w");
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
        // driver keeps a page while the cursor is open, and the next execution returns legacy's rows
        // {query, the plan line of its delivery}
        final String[][] deliveries = {
                {"SELECT id, v FROM t", "Ordered Gather"},
                {"SELECT count(v) FROM t WHERE s = 'k1'", "Partial Group By |       |       4 |\n|* 2 | S1  |   └─Index Scan"},
                {"SELECT count(v), max(id) FROM t", "Partial Group By"}
        };
        runParallel(4, (engine, compiler, context) -> {
            createSegmentFailureTable(engine, context);
            for (String[] delivery : deliveries) {
                TestUtils.assertContains(delivery[0], explainBatch(compiler, context, delivery[0]), delivery[1]);
                // the drivers of four workers, and that of the query's thread
                assertSegmentFailedMorselReleasesItsPages(engine, compiler, context, delivery[0], 5);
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
                assertSegmentFailedMorselReleasesItsPages(engine, compiler, sqlExecutionContext, "SELECT id, v FROM t", 1);
            }
        });
    }

    @Test
    public void testSegmentFrameLookupsAdmitTheirParquetFrames() throws Exception {
        // the drivers of an ASOF and of a HORIZON JOIN on a 64-byte VARCHAR key over a Parquet slave of 1M rows in
        // 36,000-row row groups admit the decoded frames of their lookups as decode pages, which they hold until they
        // leave their morsels, so under a limit fewer drivers hold whole decoded frames at once: at 16 MiB the head of
        // the ordered gather decodes while the others wait, where legacy's serial ASOF peaks at 13.9 MB, and at 24 MiB
        // as well. Before, each driver held about two decoded frames, and the ASOF needed 61.6 MB on 4 workers. Without
        // a limit no driver waits for frame pages. Over a Parquet master too, a driver whose lookups hold frames decodes
        // the windows of its morsel as the head does
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String[] shape : SEGMENT_FRAME_LOOKUP_SHAPES) {
                final String sql = shape[0];
                assertPlanLine(compiler, context, sql, shape[1], 4);
                for (long limit : new long[]{16L << 20, 24L << 20}) {
                    assertMemoryFloorAt(compiler, context, sql, limit);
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
            assertMemoryFloorAt(compiler, context, SEGMENT_FRAME_LOOKUP_SHAPES[0][0], 24L << 20);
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
        // the rows by their ids within its keys, behind the filter and the projection of the drivers and a LIMIT. Each
        // returns legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(SEGMENT_SHAPE_ROW_ID_TABLE, context);
            for (String[] shape : SEGMENT_SHAPE_ROW_ID_SHAPES) {
                final String sql = shape[0];
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(sql, plan, shape[1]);
                TestUtils.assertEquals(sql, printRows(compiler, context, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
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
        // inside one of them, and the rows are legacy's
        assertMemoryLeak(() -> {
            for (int i = 0; i < 4; i++) {
                execute("CREATE TABLE u" + i + " AS (SELECT x id, timestamp_sequence(" + i + ", 3) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            }
            final String leftDeep = "SELECT * FROM u0 UNION ALL SELECT * FROM u1 UNION ALL SELECT * FROM u2 UNION ALL SELECT * FROM u3";
            final String bracketed = "(SELECT * FROM u0 UNION ALL SELECT * FROM u1) UNION ALL (SELECT * FROM u2 UNION ALL SELECT * FROM u3)";
            final Object[][] shapes = {
                    {"SELECT * FROM (" + bracketed + ")", BatchUnionAllSource.class},
                    {"SELECT * FROM (" + leftDeep + ") ORDER BY ts", BatchMerge.class},
                    {"SELECT * FROM (" + bracketed + ") ORDER BY ts", BatchMerge.class},
                    {"SELECT * FROM (" + bracketed + ") ORDER BY ts DESC", BatchMerge.class}
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            for (Object[] shape : shapes) {
                final String sql = (String) shape[0];
                final String union = ((Class<?>) shape[1]).getName();
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
                            assertWaitPredicatePausedPairs(compiler, context, sql, pair -> pair % 61 == 0, expected);
                            // the second candidate of the block of b.v = 150 for a RIGHT join, which matched the first,
                            // and the 150th of the block of a.v = 2 for the others, which matched those after the first
                            assertWaitPredicatePausedPairs(compiler, context, sql, pair -> pair == 2_150, expected);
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
                    final StringSink legacy = new StringSink();
                    printSql(sql, legacy);
                    // the matches of a hash join have no order
                    TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(legacy));
                    execute("INSERT INTO waiting VALUES (0)");
                    final StringSink actual = new StringSink();
                    batches.clear();
                    Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                    TestUtils.assertEquals(sql, sortedRows(legacy), sortedRows(actual));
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
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
                        final ImplicitCastException e = Assert.assertThrows(sql, ImplicitCastException.class,
                                () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false));
                        TestUtils.assertEquals(sql, expected, "[" + e.getPosition() + "] " + e.getFlyweightMessage());
                    }
                    execute("INSERT INTO waiting VALUES (0)");
                    final QueryEngine previousEngine = context.getQueryEngine();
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
                        // legacy waits in place, so it reads the pairs once the WAL applies
                        execute("INSERT INTO waiting VALUES (0)");
                        drainWalQueue();
                        final StringSink legacy = new StringSink();
                        TestUtils.printSql(compiler, context, sql, legacy);
                        TestUtils.assertEquals(sql, expected, legacy);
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
            assertBatchMatchesLegacy("select test_timestamp_counter(i::string), test_timestamp_drift(i::varchar),"
                    + "test_rt_const_ts_counter(1::timestamp) from worker_probe");
            assertBatchFailsLikeLegacy("select test_worker_clone(i>0,i::double) from worker_probe", "test_worker_clone runs in dev mode only");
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
}
