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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Rows of a sub-query that several places of a plan read: the drivers that compute them hand each batch to all readers
 * where each reader collects its rows and none waits for another, and store them otherwise. The LEGACY engine, which
 * computes the sub-query for each reader, gives the expected rows.
 */
public class SharedResultTest extends AbstractCairoTest {
    private static final String GROUPS = "WITH g AS (SELECT k, x, sum(v) s FROM t GROUP BY k, x) ";
    // the aggregates of a join and of all its rows, both of which read each row of the join
    private static final String JOINED = "FROM t JOIN d ON t.k = d.k ";
    // the groups of a join of the rows of a LIMIT
    private static final String LIMITED_JOIN = "WITH g AS (SELECT a.x, d.w, sum(a.v) s FROM (SELECT * FROM t LIMIT 1_000) a JOIN d ON a.k = d.k GROUP BY a.x, d.w) ";
    // groups with the times of their last rows, each another one
    private static final String TIMED = "WITH g AS (SELECT k, x, sum(v) s, max(ts) ts FROM t GROUP BY k, x) ";
    // the groups in the order of their times
    private static final String TIMELINE = "((SELECT * FROM g ORDER BY ts) TIMESTAMP(ts))";
    // the queries, the statement of the plan about their shared rows, and one about those within them
    private static final String[][] QUERIES = {
            {"SELECT t.x, sum(t.v) s " + JOINED + "GROUP BY t.x HAVING sum(t.v) > (SELECT sum(t.v) * 0.05 " + JOINED + ")", "handed out to 2 readers"},
            // a sum that rounds merges by morsel
            {"SELECT t.x, sum(t.v / 8.0) s " + JOINED + "GROUP BY t.x HAVING sum(t.v / 8.0) > (SELECT sum(t.v / 8.0) * 0.05 " + JOINED + ")", "handed out to 2 readers"},
            // texts, symbols and NULLs
            {"SELECT t.y, d.w, count() c, min(t.o) m, max(t.y) n " + JOINED + "GROUP BY t.y, d.w UNION ALL SELECT t.o, d.w, max(t.x), max(d.w), min(t.y) "
                    + JOINED + "GROUP BY t.o, d.w", "handed out to 2 readers"},
            {GROUPS + "SELECT a.x, a.s, b.n FROM (SELECT x, sum(s) s FROM g GROUP BY x) a JOIN (SELECT (k % 17)::LONG x, count() n FROM g GROUP BY 1) b ON a.x = b.x",
                    "handed out to 2 readers"},
            // the join returns the rows of d that nothing matched after all others
            {"SELECT d.w, sum(t.v) s, count() c FROM t FULL JOIN d ON t.k = d.k AND t.v < 50 GROUP BY d.w"
                    + " UNION ALL SELECT max(d.w), count(d.k), count(t.k) FROM t FULL JOIN d ON t.k = d.k AND t.v < 50", "handed out to 2 readers"},
            // three readers, which filter, project and group by the whole
            {GROUPS + "SELECT x a, sum(s) b FROM g WHERE s > 50 GROUP BY x UNION ALL SELECT k % 7, max(s * 2) FROM g GROUP BY 1 UNION ALL SELECT count(), min(s) FROM g",
                    "handed out to 3 readers"},
            // no row passes one of the filters
            {GROUPS + "SELECT x a, sum(s) b FROM g WHERE s < -1 GROUP BY x UNION ALL SELECT count(), min(s) FROM g", "handed out to 2 readers"},
            // a sort, a Top K, a window and a hash table collect their rows
            {GROUPS + "SELECT * FROM (SELECT x, s FROM g ORDER BY s DESC, k, x LIMIT 7) UNION ALL SELECT * FROM (SELECT k, max(s) FROM g GROUP BY k)", "handed out to 2 readers"},
            {GROUPS + "SELECT x, r, count() c FROM (SELECT x, row_number() OVER (PARTITION BY x ORDER BY s, k) r FROM g) GROUP BY x, r UNION ALL SELECT count(), max(s), 0 FROM g",
                    "handed out to 2 readers"},
            {GROUPS + "SELECT d.k, g.s FROM d LEFT JOIN g ON d.k = g.k UNION ALL SELECT x, max(s) FROM g GROUP BY x", "handed out to 2 readers"},
            // the readers join the rows, and one returns those of d that nothing matched
            {GROUPS + "SELECT d.w, sum(g.s) s, count() c FROM g JOIN d ON g.k = d.k GROUP BY d.w UNION ALL SELECT x::VARCHAR, max(s), 1 FROM g GROUP BY x",
                    "handed out to 2 readers"},
            {GROUPS + "SELECT d.w, sum(g.s) s, count() c, count(g.x) n FROM g RIGHT JOIN d ON g.k = d.k AND g.s < 90 GROUP BY d.w"
                    + " UNION ALL SELECT d.w, sum(g.s), count(), count(d.k) FROM g FULL JOIN d ON g.k = d.k AND g.s > 20 GROUP BY d.w", "handed out to 2 readers"},
            // each row of g meets many of d
            {GROUPS + "SELECT d.w, sum(g.s) s, count() c FROM g LEFT JOIN d ON g.x % 5 = d.w::LONG GROUP BY d.w UNION ALL SELECT x::VARCHAR, max(s), 1 FROM g GROUP BY x",
                    "handed out to 2 readers"},
            // the builds are empty, so the join reads no row, and another one returns those that it built
            {GROUPS + "SELECT d.w, sum(g.s) s FROM g JOIN d ON g.k = d.k AND d.w = 'none' GROUP BY d.w UNION ALL SELECT x::VARCHAR, max(s) FROM g GROUP BY x",
                    "handed out to 2 readers"},
            {GROUPS + "SELECT d.w, sum(g.s) s FROM g JOIN d ON g.k = d.k AND d.w = 'none' GROUP BY d.w"
                    + " UNION ALL SELECT d.w, count(d.k) FROM g JOIN d e ON g.k = e.k AND e.w = 'none' RIGHT JOIN d ON g.k = d.k GROUP BY d.w", "handed out to 2 readers"},
            // the rows that an ASOF JOIN looks up
            {TIMED + "SELECT count() c, sum(a.v) v, sum(b.s) s FROM t a ASOF JOIN ((SELECT * FROM g ORDER BY ts) TIMESTAMP(ts)) b UNION ALL SELECT x, max(s), count() FROM g GROUP BY x",
                    "handed out to 2 readers"},
            // shared rows of readers of shared rows
            {GROUPS + ", h AS (SELECT k, max(s) m, count() n FROM g GROUP BY k) SELECT a.x, a.m, b.n, c.z FROM (SELECT n x, sum(m) m FROM h GROUP BY n) a"
                    + " JOIN (SELECT m % 9 q, sum(n) n FROM h GROUP BY 1) b ON a.x = b.q JOIN (SELECT x, sum(s) z FROM g GROUP BY x) c ON c.x = a.x",
                    "handed out to 2 readers", "handed out to 2 readers"},
            {GROUPS + ", h AS (SELECT k, max(s) m, count() n FROM g GROUP BY k) SELECT a.k, a.m, b.n, c.z FROM h a JOIN h b ON a.k = b.k"
                    + " JOIN (SELECT x, sum(s) z FROM g GROUP BY x) c ON c.x = a.n", "handed out to 2 readers", "stored for 2 readers"},
            // the drivers that take the groups hand their join out in turn
            {GROUPS + ", h AS (SELECT g.x, g.s, d.w FROM g JOIN d ON g.k = d.k) SELECT w, sum(s) m FROM h GROUP BY w UNION ALL SELECT x::VARCHAR, max(s) FROM h GROUP BY x"
                    + " UNION ALL SELECT k::VARCHAR, sum(s) FROM g GROUP BY k", "handed out to 2 readers", "handed out to 2 readers"},
            // the groups wait for their maximum, or a build for the groups that probe it
            {GROUPS + "SELECT k, x, s FROM g WHERE s = (SELECT max(s) FROM g)", "stored for 2 readers"},
            {GROUPS + "SELECT a.k, a.s, b.s s2 FROM g a JOIN g b ON a.k = b.k AND a.x = b.x + 1", "stored for 2 readers"},
            {GROUPS + "SELECT a.x, count() c FROM g a JOIN (SELECT k, max(s) m FROM g GROUP BY k) b ON a.k = b.k AND a.s = b.m GROUP BY a.x", "stored for 2 readers"},
            // one of three readers waits for another
            {GROUPS + "SELECT k, s FROM g WHERE s = (SELECT max(s) FROM g) UNION ALL SELECT x, count() FROM g GROUP BY x", "stored for 3 readers"},
            // an execution chooses which side of the join it builds
            {GROUPS + "SELECT d.w, sum(g.s) s, count() c FROM g CROSS JOIN d WHERE g.s < 5 GROUP BY d.w UNION ALL SELECT x::VARCHAR, max(s), 1 FROM g GROUP BY x",
                    "stored for 2 readers"},
            // a window whose drivers take their morsels in turns keeps the batches of those that wait
            {GROUPS + "SELECT count() a, max(r) b FROM (SELECT row_number() OVER () r FROM g) UNION ALL SELECT count(), max(s) FROM g", "stored for 2 readers"},
            {GROUPS + "SELECT count() a, max(s) b FROM g UNION ALL SELECT count(), max(r) FROM (SELECT row_number() OVER () r FROM g)", "stored for 2 readers"},
            {GROUPS + "SELECT max(x) a, max(r) b FROM (SELECT x, row_number() OVER (PARTITION BY x) r FROM g) UNION ALL SELECT count(), max(s) FROM g", "stored for 2 readers"},
            {GROUPS + "SELECT count() a, max(s) b FROM g UNION ALL SELECT max(x), max(r) FROM (SELECT x, row_number() OVER (PARTITION BY x) r FROM g)", "stored for 2 readers"},
            // the rows of one reader go to the client, or into groups together with others
            {GROUPS + "SELECT k, x, s FROM g WHERE s > 90 UNION ALL SELECT 0, x, count() FROM g GROUP BY x", "stored for 2 readers"},
            {GROUPS + "SELECT u, sum(s) s FROM (SELECT x u, s FROM g UNION ALL SELECT k, s FROM g) GROUP BY u", "stored for 2 readers"},
    };

    @Test
    public void testAnalyzedRowsAreThoseOfEachReader() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            final String groups = rows(compiler, context, QueryEngine.LEGACY, "SELECT count() FROM (SELECT k, x FROM t GROUP BY k, x)").lines().toList().get(1);
            for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN ANALYZE " + GROUPS + "SELECT " + hint
                        + "* FROM (SELECT x a, s b FROM g ORDER BY s, k, x) UNION ALL SELECT count(), min(s) FROM g");
                for (String step : new String[]{"Shared Result #1", "Shared Read #1", "Sort "}) {
                    Assert.assertTrue(plan, plan.lines().filter(line -> line.contains(step)).allMatch(line -> line.replace(",", "").contains(" " + groups + " |")));
                    Assert.assertTrue(plan, plan.contains(step));
                }
            }
        });
    }

    @Test
    public void testCancel() throws Exception {
        // the breaker trips as a driver evaluates a row of the shared join, or of one of its readers
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);
            final AtomicLong rowsLeft = new AtomicLong(Long.MAX_VALUE);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rowsLeft.decrementAndGet() == 0) {
                        breaker.cancel();
                    }
                    return true;
                }
            });
            try {
                for (String sql : new String[]{
                        "SELECT t.x, sum(t.v) s " + JOINED + "WHERE test_latched_counter() GROUP BY t.x HAVING sum(t.v) > (SELECT sum(t.v) * 0.05 " + JOINED + "WHERE test_latched_counter())",
                        GROUPS + "SELECT x a, sum(s) b FROM g WHERE test_latched_counter() GROUP BY x UNION ALL SELECT count(), min(s) FROM g",
                        GROUPS + "SELECT count() a, min(s) b FROM g UNION ALL SELECT x a, sum(s) b FROM g WHERE test_latched_counter() GROUP BY x",
                        TIMED + "SELECT count() a, sum(b.s) b FROM t a ASOF JOIN ((SELECT * FROM g WHERE test_latched_counter() ORDER BY ts) TIMESTAMP(ts)) b UNION ALL SELECT count(), max(s) FROM g",
                }) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final String expected = sorted(rows(factory, context));
                        for (long row : new long[]{1, 700, 2_900}) {
                            rowsLeft.set(row);
                            final CairoException error = Assert.assertThrows(sql, CairoException.class, () -> rows(factory, context));
                            Assert.assertTrue(error.getFlyweightMessage().toString(), error.isInterruption());
                            breaker.reset();
                            rowsLeft.set(Long.MAX_VALUE);
                            Assert.assertEquals(sql, expected, sorted(rows(factory, context)));
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testDigitsOfARoundedTotalFollowNoDrivers() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 60_000);
            // the total of the rows that the groups are computed from, handed out, and of groups that are stored
            for (String sql : new String[]{
                    "SELECT /*+ parallel(%d) */ t.x, sum(t.v) s, z.r FROM t JOIN d ON t.k = d.k CROSS JOIN (SELECT sum(t.v / 7.0) r " + JOINED + ") z GROUP BY t.x, z.r ORDER BY t.x",
                    "SELECT /*+ parallel(%d) */ x, s FROM (SELECT t.x, sum(t.v) s " + JOINED + "GROUP BY t.x) WHERE s > (SELECT sum(t.v / 7.0) * 0.3 " + JOINED + ") ORDER BY x",
            }) {
                final String expected = rows(compiler, context, QueryEngine.BATCH, sql.formatted(1));
                Assert.assertTrue(expected.lines().count() > 2);
                for (int workers = 2; workers <= 4; workers++) {
                    for (int run = 0; run < 3; run++) {
                        TestUtils.assertEquals(expected, rows(compiler, context, QueryEngine.BATCH, sql.formatted(workers)));
                    }
                }
            }
        });
    }

    @Test
    public void testFailureOfAReader() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            // the cast of $1 fails in a stage of one reader, in its GROUP BY, in the build that it waits for or in the shared rows
            for (String sql : new String[]{
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT count(), min(s) FROM g WHERE (s::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
                    GROUPS + "SELECT count() a, min(s) b FROM g WHERE (s::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) UNION ALL SELECT x, sum(s) FROM g GROUP BY x",
                    GROUPS + "SELECT x a, max((s::DOUBLE * $1)::DECIMAL(5,1)) b FROM g GROUP BY x UNION ALL SELECT count(), 0::DECIMAL(5,1) FROM g WHERE s > 10",
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT count(), min(g.s) FROM g JOIN d ON g.k = d.k AND (d.k::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
                    "SELECT x a, sum(s) b FROM (SELECT k, x, sum(v) s FROM t WHERE (v::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) GROUP BY k, x) GROUP BY x"
                            + " UNION ALL SELECT count(), min(s) FROM (SELECT k, x, sum(v) s FROM t WHERE (v::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) GROUP BY k, x)",
            }) {
                TestUtils.assertContains(sql, rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
                context.getBindVariableService().clear();
                context.getBindVariableService().setDouble(0, 1);
                final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 3; run++) {
                        Assert.assertEquals(sql, expected, sorted(rows(factory, context)));
                        context.getBindVariableService().setDouble(0, 1_000);
                        final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, () -> rows(factory, context));
                        TestUtils.assertContains(error.getFlyweightMessage(), "[DOUBLE -> DECIMAL(5,1)]");
                        context.getBindVariableService().setDouble(0, 1);
                    }
                } finally {
                    context.getBindVariableService().clear();
                }
            }
        });
    }

    @Test
    public void testFailureOfAReaderThatALimitKeepsOut() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            // the drivers run the stages of both readers, but nothing needs the rows of the one that fails
            for (String failing : new String[]{
                    "SELECT count(), min(s) FROM g WHERE (s::DOUBLE * 1_000)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
                    "SELECT count(), max(g.s) FROM g JOIN d ON g.k = d.k AND (d.k::DOUBLE * 1_000)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
            }) {
                final String sql = GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL " + failing;
                TestUtils.assertContains(sql, rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
                // 17 groups by x
                for (int run = 0; run < 5; run++) {
                    Assert.assertEquals(sql, 17 + 1, rows(compiler, context, QueryEngine.BATCH, sql + " LIMIT 17").lines().distinct().count());
                }
                final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, () -> rows(compiler, context, QueryEngine.BATCH, sql + " LIMIT 18"));
                TestUtils.assertContains(error.getFlyweightMessage(), "[DOUBLE -> DECIMAL(5,1)]");
            }
        });
    }

    @Test
    public void testFailureOfAReaderWhileAnotherDriverHandsItRows() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            // each row of t meets many of d, so the drivers hand out several batches of each of its frames
            final String shared = "FROM t JOIN d ON t.x % 5 = d.w::LONG";
            final String sql = "SELECT t.x, sum(CASE WHEN test_latched_counter() THEN t.ts::LONG ELSE 0 END) s " + shared + " GROUP BY t.x"
                    + " UNION ALL SELECT max((CASE WHEN t.ts = '1970-01-01T00:01' THEN 1.0 ELSE 0.0 END * $1)::DECIMAL(5,1))::LONG, count() " + shared;
            TestUtils.assertContains(rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
            // the first reader keeps the driver of the first frame, which holds the row that fails the second one, until the
            // driver of the next frame has handed its first batch to both, and that driver until the second reader failed
            final AtomicInteger firstFrameRows = new AtomicInteger();
            final AtomicInteger nextFrameRows = new AtomicInteger();
            final AtomicReference<CountDownLatch> isInside = new AtomicReference<>();
            final AtomicReference<CountDownLatch> hasFailed = new AtomicReference<>();
            final AtomicInteger missedWaits = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    final long row = rec.getLong(1) / 60_000_000;
                    if (row <= 512) {
                        final int rows = firstFrameRows.incrementAndGet();
                        if (rows == 1) {
                            await(isInside.get());
                        } else if (rows == BatchRuntime.BATCH_ROW_COUNT + 1) {
                            hasFailed.get().countDown();
                        }
                    } else if (row <= 1_024 && nextFrameRows.incrementAndGet() == BatchRuntime.BATCH_ROW_COUNT + 1) {
                        isInside.get().countDown();
                        await(hasFailed.get());
                    }
                    return true;
                }

                private void await(CountDownLatch latch) {
                    try {
                        if (!latch.await(30, TimeUnit.SECONDS)) {
                            missedWaits.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            try {
                isInside.set(new CountDownLatch(0));
                hasFailed.set(new CountDownLatch(0));
                context.getBindVariableService().clear();
                context.getBindVariableService().setDouble(0, 1);
                final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 3; run++) {
                        isInside.set(new CountDownLatch(1));
                        hasFailed.set(new CountDownLatch(1));
                        firstFrameRows.set(0);
                        nextFrameRows.set(0);
                        context.getBindVariableService().setDouble(0, 1_000_000);
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> rows(factory, context));
                        TestUtils.assertContains(error.getFlyweightMessage(), "[DOUBLE -> DECIMAL(5,1)]");
                        Assert.assertEquals("the drivers met", 0, isInside.get().getCount() + hasFailed.get().getCount() + missedWaits.get());
                        isInside.set(new CountDownLatch(0));
                        hasFailed.set(new CountDownLatch(0));
                        context.getBindVariableService().setDouble(0, 1);
                        Assert.assertEquals(expected, sorted(rows(factory, context)));
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.getBindVariableService().clear();
            }
        });
    }

    @Test
    public void testLimitWithoutRows() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            // the sort takes no row in an execution whose LIMIT keeps none
            final String sql = GROUPS + "SELECT * FROM (SELECT x a, s b FROM g ORDER BY s, k, x LIMIT $1) UNION ALL SELECT x, sum(s) FROM g GROUP BY x";
            TestUtils.assertContains(sql, rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
            try {
                context.getBindVariableService().setLong(0, 3);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{3, 0, 5_000, 0, 1}) {
                        context.getBindVariableService().setLong(0, limit);
                        final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
                        context.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("LIMIT " + limit, expected, sorted(rows(factory, context)));
                    }
                }
            } finally {
                context.getBindVariableService().clear();
            }
        });
    }

    @Test
    public void testMemoryLimit() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 60_000);
            engine.execute("CREATE TABLE wide AS (SELECT x k, (x % 17)::INT x, rpad(x::VARCHAR, 300, 'v')::VARCHAR v FROM long_sequence(60_000))", context);
            final String sql = "SELECT w.x, count_distinct(w.v) c FROM wide w JOIN d ON w.x = d.k GROUP BY w.x UNION ALL SELECT w.k, max(length(w.v)) FROM wide w JOIN d ON w.x = d.k GROUP BY w.k";
            TestUtils.assertContains(sql, rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
            final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int run = 0; run < 2; run++) {
                    // the distinct texts of one reader take 18 MB
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    Assert.assertTrue(error.getFlyweightMessage().toString(), error.isOutOfMemory());
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
                    Assert.assertEquals(expected, sorted(rows(factory, context)));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testNoWorkers() throws Exception {
        assertMemoryLeak(() -> {
            createTables(engine, sqlExecutionContext, 3_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertQueries(compiler, sqlExecutionContext, "SELECT ");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOneThread() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            assertQueries(compiler, context, "SELECT /*+ parallel(1) */ ");
            // one thread finds the groups whole, so nothing merges parts of them
            final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + QUERIES[0][0].replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ "));
            Assert.assertFalse(plan, plan.contains("Partial") || plan.contains("merges"));
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-04'", context);
            assertQueries(compiler, context, "SELECT ");
        });
    }

    @Test
    public void testReadersThatEndTheirInput() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            for (String sql : new String[]{
                    // one driver computes the groups and hands them out
                    GROUPS + "SELECT /*+ parallel(1) */ count() c FROM g UNION ALL SELECT count(x) FROM g",
                    // the drivers of a join read many morsels, and leave those that they are in once the readers have enough
                    "SELECT count(t.x) c " + JOINED + "UNION ALL SELECT count(t.ts) " + JOINED,
            }) {
                TestUtils.assertContains(rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                final long rowCount = Long.parseLong(expected.lines().toList().get(1));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 10; run++) {
                        engine.getBatchTestHooks().setReaderBatchLimit(1);
                        for (String count : rows(factory, context).lines().skip(1).toList()) {
                            final long rows = Long.parseLong(count);
                            if (sql.contains("parallel(1)")) {
                                Assert.assertEquals(sql, BatchRuntime.BATCH_ROW_COUNT, rows);
                            } else {
                                Assert.assertTrue(sql + ": " + rows, rows > 0 && rows < rowCount);
                            }
                        }
                        engine.getBatchTestHooks().setReaderBatchLimit(0);
                        Assert.assertEquals(sql, expected, rows(factory, context));
                    }
                } finally {
                    engine.getBatchTestHooks().setReaderBatchLimit(0);
                }
            }
        });
    }

    @Test
    public void testReadersThatEndTheirInputPrepareNoMore() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // one morsel of t, and a build that joins nothing to it
            createTables(engine, context, 400);
            engine.execute("CREATE TABLE e AS (SELECT (1_000_000 + x)::INT k FROM long_sequence(100))", context);
            final String sql = "WITH g AS (SELECT u.x, u.v, d.w FROM (SELECT k, x, v FROM t WHERE test_latched_counter() UNION ALL SELECT t.k, t.x, t.v FROM t"
                    + " JOIN (SELECT * FROM e WHERE test_latched_counter()) e ON t.k = e.k) u JOIN d ON u.k = d.k)"
                    + " SELECT w, sum(v) s FROM g GROUP BY w UNION ALL SELECT x::VARCHAR, max(v) FROM g GROUP BY x";
            final AtomicInteger builtRows = new AtomicInteger();
            final AtomicReference<CountDownLatch> isBuilding = new AtomicReference<>(new CountDownLatch(1));
            // the runs in which a driver on a worker waited in the first branch, while the consumer could prepare the next one
            final AtomicInteger waits = new AtomicInteger();
            final AtomicBoolean isWaiting = new AtomicBoolean();
            final Thread consumer = Thread.currentThread();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getInt(0) > 1_000_000) {
                        builtRows.incrementAndGet();
                        isBuilding.get().countDown();
                    } else if (Thread.currentThread() != consumer && isWaiting.compareAndSet(true, false)) {
                        waits.incrementAndGet();
                        try {
                            isBuilding.get().await(200, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    return true;
                }
            });
            try {
                TestUtils.assertContains(rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
                final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    builtRows.set(0);
                    Assert.assertEquals(expected, sorted(rows(factory, context)));
                    Assert.assertEquals("the second branch needs its build", 100, builtRows.getAndSet(0));
                    engine.getBatchTestHooks().setReaderBatchLimit(1);
                    for (int run = 0; run < 50 && waits.get() < 3; run++) {
                        isBuilding.set(new CountDownLatch(1));
                        isWaiting.set(true);
                        rows(factory, context);
                        Assert.assertEquals("the readers had enough in the first branch", 0, builtRows.get());
                    }
                    Assert.assertTrue("no driver was in the first branch as the consumer could prepare the next one", waits.get() > 0);
                }
            } finally {
                engine.getBatchTestHooks().setReaderBatchLimit(0);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testReadersBelowOtherSteps() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "1970-01-02");
            context.getBindVariableService().setStr(1, "1970-01-03");
            // a query, a step that its plan has besides the shared rows, and what the plan says of these
            final String[][] queries = {
                    {TIMED + "SELECT k, row_number() OVER () r FROM (SELECT ts, x k FROM t UNION ALL SELECT ts, k FROM " + TIMELINE + " ORDER BY ts)"
                            + " UNION ALL SELECT x, max(s) FROM g GROUP BY x", "Merge Union All", "handed out to 2 readers"},
                    {TIMED + "SELECT count() c, sum(b.s) m FROM t a SPLICE JOIN " + TIMELINE + " b UNION ALL SELECT x, max(s) FROM g GROUP BY x",
                            "Splice Join", "handed out to 2 readers"},
                    {TIMED + "SELECT q, sum(s) m FROM (SELECT /*+ markout_horizon(a o) */ a.x q, a.s, a.ts + o.u z FROM " + TIMELINE + " a"
                            + " CROSS JOIN (SELECT 1_000_000 * (x - 1) u FROM long_sequence(3)) o ORDER BY a.ts + o.u) GROUP BY q UNION ALL SELECT x, max(s) FROM g GROUP BY x",
                            "Markout Horizon Join", "handed out to 2 readers"},
                    // the sort below the join collects the master, so the frames that its drivers look up belong to another segment
                    {TIMED + "SELECT count() c, sum(b.v) m FROM " + TIMELINE + " a ASOF JOIN t b UNION ALL SELECT count(), max(s) FROM g", "Asof Join", "handed out to 2 readers"},
                    {TIMED + "SELECT count() c, sum(w) m FROM (SELECT a.x, sum(b.v) w FROM " + TIMELINE + " a WINDOW JOIN t b ON a.x = b.x"
                            + " RANGE BETWEEN 10 MINUTE PRECEDING AND 10 MINUTE FOLLOWING INCLUDE PREVAILING) UNION ALL SELECT count(), max(s) FROM g", "Window Join", "handed out to 2 readers"},
                    {TIMED + "SELECT x, s FROM " + TIMELINE + " LATEST ON ts PARTITION BY x UNION ALL SELECT x, max(s) FROM g GROUP BY x", "Latest By", "handed out to 2 readers"},
                    {TIMED + "SELECT ts, sum(s) s FROM " + TIMELINE + " SAMPLE BY 1h FILL(PREV) UNION ALL SELECT max(ts), sum(s) FROM g GROUP BY x", "Fill", "handed out to 2 readers"},
                    {GROUPS + "SELECT count(a.v) c, sum(a.v) m FROM t a RIGHT JOIN d ON a.k = d.k WHERE a.ts >= $1 AND a.ts <= $2 UNION ALL SELECT x, max(s) FROM g GROUP BY x"
                            + " UNION ALL SELECT count(), min(s) FROM g", "Conditional Filter", "handed out to 2 readers"},
                    // one driver joins the rows that a LIMIT passes, and opens the build itself
                    {GROUPS + "SELECT /*+ parallel(1) */ count() c, sum(b.m) m FROM (SELECT * FROM t LIMIT 1_000) a JOIN (SELECT k, max(s) m FROM g GROUP BY k) b ON a.k = b.k"
                            + " UNION ALL SELECT x, max(s) FROM g GROUP BY x", "Hash Join", "handed out to 2 readers"},
                    {TIMED + "SELECT /*+ parallel(1) */ count() c, sum(b.s) m FROM (SELECT * FROM t LIMIT 1_000) a ASOF JOIN " + TIMELINE + " b ON a.x = b.x"
                            + " UNION ALL SELECT x, max(s) FROM g GROUP BY x", "Asof Join", "handed out to 2 readers"},
                    // the drivers that hand the rows out read those of one driver
                    {"WITH g AS (SELECT x % 1_000 k, sum(x) s FROM long_sequence(5_000) GROUP BY 1) SELECT k % 7 a, max(s) m FROM g GROUP BY 1 UNION ALL SELECT count(), min(s) FROM g",
                            "Function Scan", "handed out to 2 readers"},
                    {"WITH g AS (SELECT t.k, t.v, d.w FROM (SELECT * FROM t LIMIT 3_000) t JOIN d ON t.k = d.k) SELECT w, sum(v) s FROM g GROUP BY w UNION ALL SELECT max(w), count(k) FROM g",
                            "Limit", "handed out to 2 readers"},
                    // a correlated sub-query reads the outer rows first: those of one driver, and rows whose order a window reads
                    {"SELECT m.x, m.v, l.n FROM (SELECT * FROM t LIMIT 700) m CROSS JOIN LATERAL (SELECT count() n FROM d WHERE d.k < m.x) l", "Limit", "stored for 2 readers"},
                    {"SELECT x, n, row_number() OVER () r FROM (SELECT m.x, l.n FROM (SELECT t.x, t.ts " + JOINED + ") m CROSS JOIN LATERAL (SELECT count() n FROM d WHERE d.k < m.x) l)",
                            "Window", "stored for 2 readers"},
                    // the shared groups are those of a join, whose build one driver opens itself where the join reads the rows of a LIMIT
                    {LIMITED_JOIN + "SELECT x, sum(s) s FROM g GROUP BY x UNION ALL SELECT count(), max(s) FROM g", "Hash Join", "handed out to 2 readers"},
                    {LIMITED_JOIN + "SELECT /*+ parallel(1) */ x, sum(s) s FROM g GROUP BY x UNION ALL SELECT count(), max(s) FROM g", "Hash Join", "handed out to 2 readers"},
                    {LIMITED_JOIN + "SELECT a.x, a.w, a.s, b.s z FROM g a JOIN g b ON a.x = b.x AND a.w = b.w", "Hash Join", "stored for 2 readers"},
                    {LIMITED_JOIN + "SELECT /*+ parallel(1) */ a.x, a.w, a.s, b.s z FROM g a JOIN g b ON a.x = b.x AND a.w = b.w", "Hash Join", "stored for 2 readers"},
                    // the digits of a total without keys follow the order of the rows, which the serial stage keeps
                    {"WITH g AS (SELECT sum(a.v / 8.0) s FROM (SELECT * FROM t LIMIT 1_000) a JOIN d ON a.k = d.k) SELECT /*+ parallel(1) */ count() c, max(s) s FROM g"
                            + " UNION ALL SELECT 2 * count(), min(s) FROM g", "Hash Join", "stored for 2 readers"},
                    // no execution reads the rows of one reader
                    {GROUPS + "SELECT x, max(s) m FROM g GROUP BY x UNION ALL SELECT x, min(s) FROM g GROUP BY x HAVING 1 = 0", "Empty Scan", "stored for 2 readers"},
            };
            try {
                for (String[] query : queries) {
                    final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + query[0]);
                    TestUtils.assertContains(plan, query[1]);
                    TestUtils.assertContains(plan, " - rows: " + query[2] + '\n');
                    assertMatchesLegacy(compiler, context, query[0]);
                }
            } finally {
                context.getBindVariableService().clear();
            }
        });
    }

    @Test
    public void testReaderWhoseConsumerNeedsNoRows() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            for (String sql : new String[]{
                    // the other build of the join is empty, so nothing reads the groups
                    GROUPS + "SELECT a.x, a.s FROM (SELECT x, sum(s) s FROM g GROUP BY x) a JOIN (SELECT k::LONG k FROM d WHERE w = 'none') e ON a.x = e.k"
                            + " UNION ALL SELECT x, max(s) FROM g GROUP BY x",
                    // the client stops within the first branch
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT k, count() FROM g GROUP BY k",
            }) {
                TestUtils.assertContains(sql, rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql), "handed out to 2 readers");
                assertMatchesLegacy(compiler, context, sql);
                for (int limit : new int[]{1, 5}) {
                    Assert.assertEquals(sql, limit + 1, rows(compiler, context, QueryEngine.BATCH, sql + " LIMIT " + limit).lines().count());
                }
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int read : new int[]{0, 1, 5}) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int i = 0; i < read; i++) {
                                Assert.assertTrue(cursor.hasNext());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testRows() throws Exception {
        assertQueries(6_000);
    }

    @Test
    public void testRowsOfManyGroups() throws Exception {
        assertQueries(90_000);
    }

    @Test
    public void testRowsOverNoRows() throws Exception {
        assertQueries(0);
    }

    @Test
    public void testSmallData() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 700);
            engine.getBatchTestHooks().setSmallDataShared(false);
            assertQueries(compiler, context, "SELECT ");
        });
    }

    @Test
    public void testWaitsInEveryStep() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final long seed0 = rnd.getSeed0();
        final long seed1 = rnd.getSeed1();
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 3_000);
            for (String[] query : QUERIES) {
                final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, query[0]));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(query[0], context).getRecordCursorFactory()) {
                    for (int run = 0; run < 4; run++) {
                        final Rnd steps = new Rnd(seed0 + run, seed1);
                        final AtomicInteger waits = new AtomicInteger();
                        engine.getBatchTestHooks().setPendingInjection((_, sink, _) -> {
                            final boolean isWaiting;
                            synchronized (steps) {
                                isWaiting = steps.nextInt(4) == 0;
                            }
                            if (isWaiting && waits.incrementAndGet() < 5_000) {
                                sink.accept(new EndedWait());
                                throw QueryPendingException.INSTANCE;
                            }
                        });
                        Assert.assertEquals(query[0], expected, sorted(rows(factory, context)));
                        engine.getBatchTestHooks().setPendingInjection(null);
                        Assert.assertTrue(waits.get() > 0);
                    }
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }
            }
        });
    }

    @Test
    public void testWalTable() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000, "WAL");
            drainWalQueue(engine);
            // rows between those that are there
            engine.execute("INSERT INTO t SELECT k, v, y, x, o, dateadd('h', -5, ts) FROM t WHERE ts > '1970-01-02'", context);
            drainWalQueue(engine);
            assertQueries(compiler, context, "SELECT ");
        });
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String expected = sorted(rows(compiler, context, QueryEngine.LEGACY, sql));
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                Assert.assertEquals(sql, expected, sorted(rows(factory, context)));
            }
        }
    }

    private static void assertOnWorkers(EngineTest test) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> executeWithPool(pool, test::run));
    }

    private static void assertQueries(int rows) throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, rows);
            assertQueries(compiler, context, "SELECT ");
        });
    }

    /**
     * Asserts that the plan of each query, which starts with {@code select}, says how its readers get the rows, and that the
     * rows equal LEGACY's.
     */
    private static void assertQueries(SqlCompiler compiler, SqlExecutionContext context, String select) throws SqlException {
        for (String[] query : QUERIES) {
            // the hint belongs to the outermost SELECT
            final int main = query[0].startsWith("WITH") ? query[0].indexOf(") SELECT ") + 2 : 0;
            final String sql = query[0].substring(0, main) + select + query[0].substring(main + "SELECT ".length());
            final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
            final StringBuilder deliveries = new StringBuilder();
            for (int i = 1; i < query.length; i++) {
                deliveries.append(query[i]).append('\n');
            }
            Assert.assertEquals(sql + '\n' + plan, deliveries.toString(), String.join("\n", plan.lines().filter(line -> line.contains(" rows: "))
                    .map(line -> line.substring(line.indexOf(" rows: ") + " rows: ".length())).sorted().toList()) + '\n');
            assertMatchesLegacy(compiler, context, sql);
        }
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context, int rows) throws SqlException {
        createTables(engine, context, rows, "BYPASS WAL");
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context, int rows, String wal) throws SqlException {
        // the drivers of a few rows show what those of many do
        engine.getBatchTestHooks().setSmallDataShared(true);
        engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 7_919 % 809)::INT END k,"
                + " CASE WHEN x % 13 = 0 THEN NULL ELSE x % 101 END v, CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5) || 'y' END::SYMBOL y, x % 17 x,"
                + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 109)::VARCHAR END o, (x * 60_000_000)::TIMESTAMP ts"
                + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY " + wal, context);
        engine.execute("CREATE TABLE d AS (SELECT CASE WHEN x % 50 = 0 THEN NULL ELSE x::INT END k, (x % 3)::VARCHAR w FROM long_sequence(500))", context);
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine queryEngine, String sql) throws SqlException {
        context.setQueryEngine(queryEngine);
        final StringSink rows = new StringSink();
        TestUtils.printSql(compiler, context, sql, rows);
        return rows.toString();
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink rows = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), rows);
        }
        return rows.toString();
    }

    private static String sorted(String rows) {
        return String.join("\n", rows.lines().sorted().toList());
    }

    @FunctionalInterface
    private interface EngineTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    /**
     * A wait whose event is there as its owner arms it.
     */
    private static final class EndedWait extends TaskWait {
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
    }
}
