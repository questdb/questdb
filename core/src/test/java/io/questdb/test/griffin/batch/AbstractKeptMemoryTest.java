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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.KeptMemory;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * The executions of one factory whose operator keeps native objects from one to the next, see
 * {@link KeptMemory}: they return what those of a new factory return, whatever the last one was, they need no more memory than
 * the first one, and an idle factory holds little. The bind variable of the queries tells how many rows an
 * execution reads.
 */
abstract class AbstractKeptMemoryTest extends AbstractCairoTest {
    // what all native objects of a query keep together, whichever of them gets it
    static final int MAX_IDLE_BYTES = 64 * 1024;
    private final boolean isOrdered;
    private final String[] queries;

    /**
     * {@code queries}: over the rows of the table {@code t} whose {@code v} is at most the first bind variable, or a
     * small multiple of it.
     * {@code isOrdered}: they return their rows in an order.
     */
    AbstractKeptMemoryTest(boolean isOrdered, String... queries) {
        this.isOrdered = isOrdered;
        this.queries = queries;
    }

    @Test
    public void testSeparateTrackersAcrossParallelExecutions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final long[] bounds = {2_000, 5, 5, 0, 20};
            final String[][] expected = new String[queries.length][bounds.length];
            for (int q = 0; q < queries.length; q++) {
                for (int i = 0; i < bounds.length; i++) {
                    expected[q][i] = freshBatchRows(queries[q], bounds[i], compiler, context);
                }
            }
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                        for (int round = 0; round < bounds.length; round++) {
                            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                            binds.setLong(0, bounds[round]);
                            try (
                                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                    SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 4)
                            ) {
                                own.with(context.getSecurityContext(), binds, null, -1, null);
                                own.setMemoryTracker(tracker);
                                own.setQueryEngine(QueryEngine.BATCH);
                                Assert.assertEquals(sql + ", round " + round, expected[q][round], rows(factory, own));
                                Assert.assertEquals(sql + ", tracker leak round " + round, 0, tracker.getUsed());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testExecutionsFollowOneAnother() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertOnWorkers((engine, compiler, context) -> {
            final long[] rows = {0, 1, 2, 1_000, 3_000, 50_000};
            for (String sql : queries) {
                final String[] expected = new String[rows.length];
                for (int i = 0; i < rows.length; i++) {
                    expected[i] = freshBatchRows(sql, rows[i], compiler, context);
                    if (rows[i] <= 2) {
                        assertSmallExpected(sql, rows[i], expected[i]);
                    }
                }
                Assert.assertFalse(sql + ", rows=1000 unexpectedly empty", expected[3].isEmpty());
                Assert.assertFalse(sql + ", rows=50000 unexpectedly empty", expected[5].isEmpty());
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    final TextPlanSink plan = new TextPlanSink();
                    plan.of(factory, context);
                    assertPlan(sql, plan.getSink().toString());
                    for (int i = 0; i < 24; i++) {
                        final int size = i < rows.length ? i : rnd.nextInt(rows.length);
                        // the drivers of an execution share few rows too, or one takes them all
                        engine.getBatchTestHooks().setSmallDataShared(rnd.nextBoolean());
                        context.getBindVariableService().setLong(0, rows[size]);
                        final int way = i < rows.length ? 0 : rnd.nextInt(4);
                        if (way == 1) {
                            // the reader stops early
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                cursor.hasNext();
                            }
                        } else if (way == 2) {
                            assertFails(factory, context, 1 + rnd.nextInt(4));
                        } else {
                            Assert.assertEquals(sql, expected[size], rows(factory, context));
                        }
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(sql + ", idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                    context.getBindVariableService().setLong(0, 1);
                    engine.getBatchTestHooks().setSmallDataShared(false);
                    Assert.assertEquals(sql, expected[1], rows(factory, context));
                    Assert.assertTrue(sql, operatorMemory() > before);
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
        });
    }

    @Test
    public void testExecutionsOverlap() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            for (String sql : queries) {
                final String few = freshBatchRows(sql, 10, compiler, context);
                final String many = freshBatchRows(sql, 5_000, compiler, context);
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    for (int i = 0; i < 3; i++) {
                        context.getBindVariableService().setLong(0, 10);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink first = new StringSink();
                            Assert.assertTrue(sql, cursor.hasNext());
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), first);
                            context.getBindVariableService().setLong(0, 5_000);
                            Assert.assertEquals(sql, many, rows(factory, context));
                            if (i > 0) {
                                Assert.assertEquals(sql, few, rows(first.toString(), cursor, factory));
                            }
                            context.getBindVariableService().setLong(0, 10);
                            cursor.toTop();
                            Assert.assertEquals(sql, few, rows("", cursor, factory));
                        }
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(sql + ", idle=" + idle, idle <= 2 * MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
        });
    }

    @Test
    public void testLimitOfTheFirstExecutionFitsTheNext() throws Exception {
        assertMemoryLeak(() -> {
            createTable(engine, sqlExecutionContext);
            try (
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(configuration), 1);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                for (String sql : queries) {
                    for (long rows : new long[]{1, 1_000, 20_000}) {
                        final String expected = freshBatchRows(sql, rows, compiler, context);
                        final long limit = leastLimit(sql, compiler, context);
                        try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                            Assert.assertEquals(sql, expected, rows(factory, context));
                            for (int i = 0; i < 3; i++) {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                                try {
                                    Assert.assertEquals(sql, expected, rows(factory, context));
                                } catch (CairoException e) {
                                    throw new AssertionError(sql + ", rows=" + rows + ", limit=" + limit + ", execution=" + i, e);
                                } finally {
                                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    void assertOnWorkers(WorkerTest test) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("kept-memory", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    createTable(engine, context);
                    test.run(engine, compiler, context);
                },
                configuration,
                LOG
        ));
    }

    /**
     * Checks the plan of {@code sql} on the batch engine.
     */
    void assertPlan(String sql, String plan) {
    }

    /**
     * Checks the expected output of {@code sql} for small row bounds ({@code 0}, {@code 1}, {@code 2}) against an
     * independent reference so kept-memory tests cannot pass on systematically wrong outputs.
     */
    void assertSmallExpected(String sql, long rows, String actual) {
    }

    RecordCursorFactory compile(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        return compiler.compile(sql, context).getRecordCursorFactory();
    }

    /**
     * The rows that a brand-new factory returns on the batch engine for the first {@code rows} rows of the table, see
     * {@link #rows}.
     */
    String freshBatchRows(String sql, long rows, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        context.getBindVariableService().setLong(0, rows);
        return freshBatchRowsNoBind(sql, compiler, context);
    }

    /**
     * The rows that a brand-new factory returns on the batch engine without modifying bind variables, see {@link #rows}.
     */
    String freshBatchRowsNoBind(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    /**
     * What all native objects of a query have that stay.
     */
    static long idleMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_CIRCULAR_BUFFER)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JOIN_MAP)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST)
                + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
    }

    /**
     * What the operators that the test is about have.
     */
    long operatorMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
    }

    String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return rows("", cursor, factory);
        }
    }

    /**
     * Expects an execution that a limit of the memory or a canceller stops, soon after it began or later, to fail or to
     * end in time.
     */
    private void assertFails(RecordCursorFactory factory, SqlExecutionContext context, int step) throws SqlException {
        if (step % 2 == 0) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, step * 64L * 1024);
            try {
                rows(factory, context);
            } catch (CairoException e) {
                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            return;
        }
        final SqlExecutionCircuitBreaker circuitBreaker = context.getCircuitBreaker();
        final AtomicBooleanCircuitBreaker canceller = new AtomicBooleanCircuitBreaker(context.getCairoEngine());
        ((SqlExecutionContextImpl) context).with(canceller);
        try (RecordCursor cursor = factory.getCursor(context)) {
            if (step > 1) {
                cursor.hasNext();
            }
            canceller.cancel();
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
        } catch (CairoException e) {
            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
        } finally {
            ((SqlExecutionContextImpl) context).with(circuitBreaker);
        }
    }

    private void createTable(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute(
                """
                        CREATE TABLE t AS (
                            SELECT x v, (x % 10)::INT k, ('s' || x % 7)::SYMBOL s, ('a longer value ' || x % 1_000)::VARCHAR w,
                                (x / 3 * 10_000_000)::TIMESTAMP ts
                            FROM long_sequence(50_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""",
                context
        );
    }

    /**
     * The least limit of the memory, to a KiB, that the first execution of a factory fits.
     */
    private long leastLimit(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        long low = 0;
        long high = 64L * 1024 * 1024;
        while (high - low > 1024) {
            final long limit = (low + high) / 2;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                rows(factory, context);
                high = limit;
            } catch (CairoException e) {
                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                low = limit;
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }
        return high;
    }

    /**
     * The rows of {@code cursor} after the lines of those {@code before} them, one per line, in the order of the lines
     * where the query has none.
     */
    private String rows(String before, RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        final String rows = before + sink;
        if (isOrdered) {
            return rows;
        }
        final String[] lines = rows.split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    @FunctionalInterface
    interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
