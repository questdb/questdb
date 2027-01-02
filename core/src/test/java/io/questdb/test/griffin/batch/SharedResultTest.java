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
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Rows of a sub-query that several places of a plan read: the drivers that compute them hand each batch to all readers
 * where each reader collects its rows and none waits for another, and store them otherwise. Each query is verified
 * against an unshared batch plan (with zero shared results/reads) and/or independently computed expected rows.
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
                    + " UNION ALL SELECT d.w, count(d.k) FROM g JOIN d e ON g.k = e.k AND e.w = 'none' RIGHT JOIN d ON g.k = d.k GROUP BY d.w",
                    "handed out to 2 readers", "handed out to 2 readers"},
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
            final String groups = Long.toString(GroupModel.of(6_000, false).countPresent());
            for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                final String plan = batchRows(compiler, context, "EXPLAIN ANALYZE " + GROUPS + "SELECT " + hint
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
                final String expected = batchRows(compiler, context, sql.formatted(1));
                Assert.assertTrue(expected.lines().count() > 2);
                for (int workers = 2; workers <= 4; workers++) {
                    for (int run = 0; run < 3; run++) {
                        TestUtils.assertEquals(expected, batchRows(compiler, context, sql.formatted(workers)));
                    }
                }
            }
        });
    }

    @Test
    public void testFailureOfAReader() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            final GroupModel model = GroupModel.of(6_000, false);
            final String expectedNonNullS = expectedFailureNonNullS(model);
            final String[] sqls = {
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT count(), min(s) FROM g WHERE (s::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
                    GROUPS + "SELECT count() a, min(s) b FROM g WHERE (s::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) UNION ALL SELECT x, sum(s) FROM g GROUP BY x",
                    GROUPS + "SELECT x a, max((s::DOUBLE * $1)::DECIMAL(5,1)) b FROM g GROUP BY x UNION ALL SELECT count(), 0::DECIMAL(5,1) FROM g WHERE s > 10",
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT count(), min(g.s) FROM g JOIN d ON g.k = d.k AND (d.k::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1)",
                    "SELECT x a, sum(s) b FROM (SELECT k, x, sum(v) s FROM t WHERE (v::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) GROUP BY k, x) GROUP BY x"
                            + " UNION ALL SELECT count(), min(s) FROM (SELECT k, x, sum(v) s FROM t WHERE (v::DOUBLE * $1)::DECIMAL(5,1) >= 0::DECIMAL(5,1) GROUP BY k, x)",
            };
            final String[] expecteds = {
                    expectedNonNullS,
                    expectedNonNullS,
                    expectedFailureDecimalMax(model),
                    expectedFailureJoinD(model),
                    expectedNonNullS,
            };
            // the cast of $1 fails in a stage of one reader, in its GROUP BY, in the build that it waits for or in the shared rows
            for (int i = 0; i < sqls.length; i++) {
                final String sql = sqls[i];
                final String expected = expecteds[i];
                TestUtils.assertContains(sql, batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
                context.getBindVariableService().clear();
                context.getBindVariableService().setDouble(0, 1);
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
                TestUtils.assertContains(sql, batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
                // 17 groups by x
                for (int run = 0; run < 5; run++) {
                    Assert.assertEquals(sql, 17 + 1, batchRows(compiler, context, sql + " LIMIT 17").lines().distinct().count());
                }
                final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, () -> batchRows(compiler, context, sql + " LIMIT 18"));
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
            TestUtils.assertContains(batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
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
                final String expected = expectedFailureHandOff(6_000);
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
            final GroupModel model = GroupModel.of(6_000, false);
            // the sort takes no row in an execution whose LIMIT keeps none
            final String sql = GROUPS + "SELECT * FROM (SELECT x a, s b FROM g ORDER BY s, k, x LIMIT $1) UNION ALL SELECT x, sum(s) FROM g GROUP BY x";
            TestUtils.assertContains(sql, batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
            try {
                context.getBindVariableService().setLong(0, 3);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{3, 0, 5_000, 0, 1}) {
                        context.getBindVariableService().setLong(0, limit);
                        final String expected = expectedLimitWithoutRows(model, limit);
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
            TestUtils.assertContains(sql, batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
            final String expected = expectedMemoryLimit(60_000);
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
                assertQueries(compiler, sqlExecutionContext, "SELECT ", 3_000, false);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOneThread() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            assertQueries(compiler, context, "SELECT /*+ parallel(1) */ ", 6_000, false);
            // one thread finds the groups whole, so nothing merges parts of them
            final String plan = batchRows(compiler, context, "EXPLAIN " + QUERIES[0][0].replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ "));
            Assert.assertFalse(plan, plan.contains("Partial") || plan.contains("merges"));
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-04'", context);
            assertQueries(compiler, context, "SELECT ", 6_000, false);
        });
    }

    @Test
    public void testReadersThatEndTheirInput() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, 6_000);
            final long[] expectedCounts = {
                    GroupModel.of(6_000, false).countPresent(),
                    countJoinedRows(6_000),
            };
            final String[] sqls = {
                    // one driver computes the groups and hands them out
                    GROUPS + "SELECT /*+ parallel(1) */ count() c FROM g UNION ALL SELECT count(x) FROM g",
                    // the drivers of a join read many morsels, and leave those that they are in once the readers have enough
                    "SELECT count(t.x) c " + JOINED + "UNION ALL SELECT count(t.ts) " + JOINED,
            };
            for (int i = 0; i < sqls.length; i++) {
                final String sql = sqls[i];
                final long rowCount = expectedCounts[i];
                final String expected = "c\n" + rowCount + "\n" + rowCount + "\n";
                TestUtils.assertContains(batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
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
                TestUtils.assertContains(batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
                final String expected = expectedPrepareNoMore(400);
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
                for (int i = 0; i < queries.length; i++) {
                    final String[] query = queries[i];
                    final String plan = batchRows(compiler, context, "EXPLAIN " + query[0]);
                    TestUtils.assertContains(plan, query[1]);
                    TestUtils.assertContains(plan, " - rows: " + query[2] + '\n');
                    if (i == 12) {
                        assertBatchResult(compiler, context, query[0], expectedLateralLimit700());
                    } else if (i == 13) {
                        assertBatchResult(compiler, context, query[0], expectedLateralJoinWindow(6_000));
                    } else {
                        final String actual = assertMatchesUnshared(compiler, context, query[0]);
                        if (i == 10) {
                            Assert.assertEquals(query[0], expectedLongSeq5000(), actual);
                        } else if (i == 18) {
                            Assert.assertEquals(query[0], expectedLimitedDiv8(1_000), actual);
                        }
                    }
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
            final GroupModel model = GroupModel.of(6_000, false);
            final String[] sqls = {
                    // the other build of the join is empty, so nothing reads the groups
                    GROUPS + "SELECT a.x, a.s FROM (SELECT x, sum(s) s FROM g GROUP BY x) a JOIN (SELECT k::LONG k FROM d WHERE w = 'none') e ON a.x = e.k"
                            + " UNION ALL SELECT x, max(s) FROM g GROUP BY x",
                    // the client stops within the first branch
                    GROUPS + "SELECT x a, sum(s) b FROM g GROUP BY x UNION ALL SELECT k, count() FROM g GROUP BY k",
            };
            final String[] expecteds = {
                    expectedConsumerEmptyBuild(model),
                    expectedConsumerUnionGroups(model),
            };
            for (int q = 0; q < sqls.length; q++) {
                final String sql = sqls[q];
                TestUtils.assertContains(sql, batchRows(compiler, context, "EXPLAIN " + sql), "handed out to 2 readers");
                assertBatchResult(compiler, context, sql, expecteds[q]);
                for (int limit : new int[]{1, 5}) {
                    Assert.assertEquals(sql, limit + 1, batchRows(compiler, context, sql + " LIMIT " + limit).lines().count());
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
            assertQueries(compiler, context, "SELECT ", 700, false);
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
                final String expected = unsharedBatchRows(compiler, context, query[0]);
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
            assertQueries(compiler, context, "SELECT ", 6_000, true);
        });
    }

    private static void appendSumByX(StringBuilder sb, GroupModel model) {
        for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
            long sum = 0;
            boolean isPresentX = false;
            boolean hasV = false;
            for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.present[idx]) {
                    isPresentX = true;
                    if (model.hasV[idx]) {
                        sum += model.sumV[idx];
                        hasV = true;
                    }
                }
            }
            if (isPresentX) {
                sb.append(xi).append('\t').append(hasV ? Long.toString(sum) : "null").append('\n');
            }
        }
    }

    private static void assertBatchResult(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                Assert.assertEquals(sql, expected, sorted(rows(factory, context)));
            }
        }
    }

    private static String assertMatchesUnshared(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String expected = unsharedBatchRows(compiler, context, sql);
        assertBatchResult(compiler, context, sql, expected);
        return expected;
    }

    private static void assertOnWorkers(EngineTest test) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> executeWithPool(pool, test::run));
    }

    private static void assertQueries(int rows) throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createTables(engine, context, rows);
            assertQueries(compiler, context, "SELECT ", rows, false);
        });
    }

    /**
     * Asserts that the plan of each query, which starts with {@code select}, says how its readers get the rows, that
     * the rows equal those of an unshared batch plan, and that representative queries match independently computed
     * expected results.
     */
    private static void assertQueries(SqlCompiler compiler, SqlExecutionContext context, String select, int rows, boolean isWalWithO3) throws SqlException {
        for (int q = 0; q < QUERIES.length; q++) {
            final String[] query = QUERIES[q];
            // the hint belongs to the outermost SELECT
            final int main = query[0].startsWith("WITH") ? query[0].indexOf(") SELECT ") + 2 : 0;
            final String sql = query[0].substring(0, main) + select + query[0].substring(main + "SELECT ".length());
            final String plan = batchRows(compiler, context, "EXPLAIN " + sql);
            final StringBuilder deliveries = new StringBuilder();
            for (int i = 1; i < query.length; i++) {
                deliveries.append(query[i]).append('\n');
            }
            Assert.assertEquals(sql + '\n' + plan, deliveries.toString(), String.join("\n", plan.lines().filter(line -> line.contains(" rows: "))
                    .map(line -> line.substring(line.indexOf(" rows: ") + " rows: ".length())).sorted().toList()) + '\n');
            final String actual = assertMatchesUnshared(compiler, context, sql);
            final String anchor = expectedAnchorQuery(q, rows, isWalWithO3);
            if (anchor != null) {
                Assert.assertEquals(sql, anchor, actual);
            }
        }
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink rows = new StringSink();
        TestUtils.printSql(compiler, context, sql, rows);
        return rows.toString();
    }

    private static long countJoinedRows(int rows) {
        long count = 0;
        for (int i = 1; i <= rows; i++) {
            if (i % 11 == 0) {
                // QuestDB INT equi-join matches NULL = NULL against the 10 NULL rows in d (50, 100, ..., 500).
                count += 10;
            } else if (matchesD((int) ((i * 7_919L) % 809))) {
                count++;
            }
        }
        return count;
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

    private static String expectedAnchorQuery(int queryIndex, int rows, boolean isWalWithO3) {
        return switch (queryIndex) {
            case 0 -> expectedJoinedHaving(rows, isWalWithO3, false);
            case 1 -> expectedJoinedHaving(rows, isWalWithO3, true);
            case 5 -> expectedThreeReadersGroups(GroupModel.of(rows, isWalWithO3));
            case 19 -> expectedMaxGroupRows(GroupModel.of(rows, isWalWithO3));
            default -> null;
        };
    }

    private static String expectedConsumerEmptyBuild(GroupModel model) {
        final long[] maxByX = new long[GroupModel.X_SLOTS];
        final boolean[] hasByX = new boolean[GroupModel.X_SLOTS];
        for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.hasV[idx]) {
                    if (!hasByX[xi] || model.sumV[idx] > maxByX[xi]) {
                        maxByX[xi] = model.sumV[idx];
                        hasByX[xi] = true;
                    }
                }
            }
        }
        final StringBuilder sb = new StringBuilder("x\ts\n");
        for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
            if (hasByX[xi]) {
                sb.append(xi).append('\t').append(maxByX[xi]).append('\n');
            }
        }
        return sorted(sb.toString());
    }

    private static String expectedConsumerUnionGroups(GroupModel model) {
        final StringBuilder sb = new StringBuilder("a\tb\n");
        appendSumByX(sb, model);
        for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
            long cnt = 0;
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                if (model.present[ki * GroupModel.X_SLOTS + xi]) {
                    cnt++;
                }
            }
            if (cnt > 0) {
                if (ki == GroupModel.NULL_K_INDEX) {
                    sb.append("null");
                } else {
                    sb.append(ki);
                }
                sb.append('\t').append(cnt).append('\n');
            }
        }
        return sorted(sb.toString());
    }

    private static String expectedFailureDecimalMax(GroupModel model) {
        final long[] maxByX = new long[GroupModel.X_SLOTS];
        final boolean[] hasByX = new boolean[GroupModel.X_SLOTS];
        long gt10Count = 0;
        for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.hasV[idx]) {
                    if (!hasByX[xi] || model.sumV[idx] > maxByX[xi]) {
                        maxByX[xi] = model.sumV[idx];
                        hasByX[xi] = true;
                    }
                    if (model.sumV[idx] > 10) {
                        gt10Count++;
                    }
                }
            }
        }
        final StringSink sink = new StringSink();
        sink.put("a\tb\n");
        for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
            if (hasByX[xi]) {
                sink.put(xi).put('\t');
                Decimals.append(maxByX[xi] * 10L, 5, 1, sink);
                sink.put('\n');
            }
        }
        sink.put(gt10Count).put('\t');
        Decimals.append(0L, 5, 1, sink);
        sink.put('\n');
        return sorted(sink.toString());
    }

    private static String expectedFailureHandOff(int rows) {
        // d.w::LONG is j % 3 for j = 1..500: 166 zeros, 167 ones, 167 twos
        final int[] dCounts = {166, 167, 167, 0, 0};
        final long[] sumTsByX = new long[GroupModel.X_SLOTS];
        final boolean[] hasX = new boolean[GroupModel.X_SLOTS];
        long totalJoinRows = 0;
        for (int i = 1; i <= rows; i++) {
            final int x = i % GroupModel.X_SLOTS;
            final int m = dCounts[x % 5];
            if (m > 0) {
                hasX[x] = true;
                sumTsByX[x] += (long) m * (i * 60_000_000L);
                totalJoinRows += m;
            }
        }
        final StringBuilder sb = new StringBuilder("x\ts\n");
        for (int x = 0; x < GroupModel.X_SLOTS; x++) {
            if (hasX[x]) {
                sb.append(x).append('\t').append(sumTsByX[x]).append('\n');
            }
        }
        sb.append("1\t").append(totalJoinRows).append('\n');
        return sorted(sb.toString());
    }

    private static String expectedFailureJoinD(GroupModel model) {
        final StringBuilder sb = new StringBuilder("a\tb\n");
        appendSumByX(sb, model);
        long joinCount = 0;
        long minS = Long.MAX_VALUE;
        boolean hasMin = false;
        for (int ki = 0; ki < GroupModel.NULL_K_INDEX; ki++) {
            if (!matchesD(ki)) {
                continue;
            }
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.present[idx]) {
                    joinCount++;
                    if (model.hasV[idx]) {
                        if (!hasMin || model.sumV[idx] < minS) {
                            minS = model.sumV[idx];
                            hasMin = true;
                        }
                    }
                }
            }
        }
        sb.append(joinCount).append('\t').append(hasMin ? Long.toString(minS) : "null").append('\n');
        return sorted(sb.toString());
    }

    private static String expectedFailureNonNullS(GroupModel model) {
        final StringBuilder sb = new StringBuilder("a\tb\n");
        appendSumByX(sb, model);
        long nonNullCount = 0;
        long minS = Long.MAX_VALUE;
        boolean hasMin = false;
        for (int idx = 0; idx < model.present.length; idx++) {
            if (model.hasV[idx]) {
                nonNullCount++;
                if (!hasMin || model.sumV[idx] < minS) {
                    minS = model.sumV[idx];
                    hasMin = true;
                }
            }
        }
        sb.append(nonNullCount).append('\t').append(hasMin ? Long.toString(minS) : "null").append('\n');
        return sorted(sb.toString());
    }

    private static String expectedJoinedHaving(int rows, boolean isWalWithO3, boolean isDiv8) {
        final long[] sumByX = new long[GroupModel.X_SLOTS];
        final boolean[] hasByX = new boolean[GroupModel.X_SLOTS];
        long totalSum = 0;
        boolean hasTotal = false;
        for (int i = 1; i <= rows; i++) {
            final int joinMult;
            if (i % 11 == 0) {
                // QuestDB INT equi-join matches NULL = NULL against the 10 NULL rows in d.
                joinMult = 10;
            } else {
                final int k = (int) ((i * 7_919L) % 809);
                if (!matchesD(k)) {
                    continue;
                }
                joinMult = 1;
            }
            if (i % 13 != 0) {
                final int mult = isWalWithO3 && i > 1_440 ? 2 : 1;
                final long contrib = (long) mult * joinMult * (i % 101L);
                final int x = i % GroupModel.X_SLOTS;
                sumByX[x] += contrib;
                hasByX[x] = true;
                totalSum += contrib;
                hasTotal = true;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("x\ts\n");
        if (hasTotal) {
            if (isDiv8) {
                final double threshold = (totalSum / 8.0) * 0.05;
                for (int x = 0; x < GroupModel.X_SLOTS; x++) {
                    if (hasByX[x]) {
                        final double val = sumByX[x] / 8.0;
                        if (val > threshold) {
                            sink.put(x).put('\t').put(val).put('\n');
                        }
                    }
                }
            } else {
                final double threshold = totalSum * 0.05;
                for (int x = 0; x < GroupModel.X_SLOTS; x++) {
                    if (hasByX[x] && sumByX[x] > threshold) {
                        sink.put(x).put('\t').put(sumByX[x]).put('\n');
                    }
                }
            }
        }
        return sorted(sink.toString());
    }

    private static String expectedLateralJoinWindow(int rows) {
        final StringBuilder sb = new StringBuilder("x\tn\tr\n");
        long rowNum = 0;
        for (int i = 1; i <= rows; i++) {
            final int joinMult;
            if (i % 11 == 0) {
                joinMult = 10;
            } else {
                final int k = (int) ((i * 7_919L) % 809);
                if (!matchesD(k)) {
                    continue;
                }
                joinMult = 1;
            }
            final long x = i % GroupModel.X_SLOTS;
            final long n = Math.max(0L, x - 1);
            for (int m = 0; m < joinMult; m++) {
                rowNum++;
                sb.append(x).append('\t').append(n).append('\t').append(rowNum).append('\n');
            }
        }
        return sorted(sb.toString());
    }

    private static String expectedLateralLimit700() {
        final StringBuilder sb = new StringBuilder("x\tv\tn\n");
        for (int i = 1; i <= 700; i++) {
            final long x = i % GroupModel.X_SLOTS;
            final long n = Math.max(0L, x - 1);
            sb.append(x).append('\t');
            if (i % 13 == 0) {
                sb.append("null");
            } else {
                sb.append(i % 101L);
            }
            sb.append('\t').append(n).append('\n');
        }
        return sorted(sb.toString());
    }

    private static String expectedLimitWithoutRows(GroupModel model, long limit) {
        final ObjList<GroupRow> ordered = new ObjList<>();
        for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
            final int k = ki == GroupModel.NULL_K_INDEX ? Numbers.INT_NULL : ki;
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.present[idx]) {
                    final long s = model.hasV[idx] ? model.sumV[idx] : Numbers.LONG_NULL;
                    ordered.add(new GroupRow(k, xi, s));
                }
            }
        }
        ordered.sort(Comparator.comparingLong(GroupRow::s).thenComparingInt(GroupRow::k).thenComparingLong(GroupRow::x));
        final StringBuilder sb = new StringBuilder("a\tb\n");
        final int take = (int) Math.min(limit, ordered.size());
        for (int i = 0; i < take; i++) {
            final GroupRow row = ordered.getQuick(i);
            sb.append(row.x()).append('\t').append(row.s() == Numbers.LONG_NULL ? "null" : Long.toString(row.s())).append('\n');
        }
        appendSumByX(sb, model);
        return sorted(sb.toString());
    }

    private static String expectedLimitedDiv8(int limit) {
        long sumV = 0;
        boolean hasV = false;
        for (int i = 1; i <= limit; i++) {
            if (i % 13 == 0) {
                continue;
            }
            if (i % 11 == 0) {
                sumV += 10L * (i % 101L);
                hasV = true;
            } else if (matchesD((int) ((i * 7_919L) % 809))) {
                sumV += i % 101L;
                hasV = true;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("c\ts\n");
        if (hasV) {
            final double s = sumV / 8.0;
            sink.put("1\t").put(s).put('\n');
            sink.put("2\t").put(s).put('\n');
        } else {
            sink.put("1\tnull\n2\tnull\n");
        }
        return sorted(sink.toString());
    }

    private static String expectedLongSeq5000() {
        final long[] sumByK = new long[1_000];
        for (int x = 1; x <= 5_000; x++) {
            sumByK[x % 1_000] += x;
        }
        final long[] maxByRem = new long[7];
        long minS = Long.MAX_VALUE;
        for (int k = 0; k < 1_000; k++) {
            final long s = sumByK[k];
            if (s > maxByRem[k % 7]) {
                maxByRem[k % 7] = s;
            }
            if (s < minS) {
                minS = s;
            }
        }
        final StringBuilder sb = new StringBuilder("a\tm\n");
        for (int rem = 0; rem < 7; rem++) {
            sb.append(rem).append('\t').append(maxByRem[rem]).append('\n');
        }
        sb.append("1000\t").append(minS).append('\n');
        return sorted(sb.toString());
    }

    private static String expectedMaxGroupRows(GroupModel model) {
        long maxS = Long.MIN_VALUE;
        boolean hasMax = false;
        for (int idx = 0; idx < model.hasV.length; idx++) {
            if (model.hasV[idx] && (!hasMax || model.sumV[idx] > maxS)) {
                maxS = model.sumV[idx];
                hasMax = true;
            }
        }
        final StringBuilder sb = new StringBuilder("k\tx\ts\n");
        if (hasMax) {
            for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
                for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                    final int idx = ki * GroupModel.X_SLOTS + xi;
                    if (model.hasV[idx] && model.sumV[idx] == maxS) {
                        sb.append(ki == GroupModel.NULL_K_INDEX ? "null" : Integer.toString(ki))
                                .append('\t').append(xi).append('\t').append(maxS).append('\n');
                    }
                }
            }
        }
        return sorted(sb.toString());
    }

    private static String expectedMemoryLimit(int rows) {
        final long[] countByX = new long[GroupModel.X_SLOTS];
        final StringBuilder sb = new StringBuilder("x\tc\n");
        for (int i = 1; i <= rows; i++) {
            final int x = i % GroupModel.X_SLOTS;
            if (x != 0) {
                countByX[x]++;
                sb.append(i).append("\t300\n");
            }
        }
        for (int x = 1; x < GroupModel.X_SLOTS; x++) {
            sb.append(x).append('\t').append(countByX[x]).append('\n');
        }
        return sorted(sb.toString());
    }

    private static String expectedPrepareNoMore(int rows) {
        final long[] sumByW = new long[3];
        final boolean[] presentW = new boolean[3];
        final boolean[] hasVW = new boolean[3];
        final long[] maxByX = new long[GroupModel.X_SLOTS];
        final boolean[] presentX = new boolean[GroupModel.X_SLOTS];
        final boolean[] hasVX = new boolean[GroupModel.X_SLOTS];
        // The 10 NULL rows in d (50, 100, ..., 500) have w = j % 3 counts: w=0 -> 3, w=1 -> 3, w=2 -> 4.
        final int[] dNullByW = {3, 3, 4};
        for (int i = 1; i <= rows; i++) {
            final int x = i % GroupModel.X_SLOTS;
            if (i % 11 == 0) {
                presentX[x] = true;
                for (int w = 0; w < 3; w++) {
                    presentW[w] = true;
                    if (i % 13 != 0) {
                        sumByW[w] += (long) dNullByW[w] * (i % 101L);
                        hasVW[w] = true;
                    }
                }
                if (i % 13 != 0) {
                    final long v = i % 101L;
                    if (!hasVX[x] || v > maxByX[x]) {
                        maxByX[x] = v;
                        hasVX[x] = true;
                    }
                }
                continue;
            }
            final int k = (int) ((i * 7_919L) % 809);
            if (!matchesD(k)) {
                continue;
            }
            final int w = k % 3;
            presentW[w] = true;
            presentX[x] = true;
            if (i % 13 != 0) {
                final long v = i % 101L;
                sumByW[w] += v;
                hasVW[w] = true;
                if (!hasVX[x] || v > maxByX[x]) {
                    maxByX[x] = v;
                    hasVX[x] = true;
                }
            }
        }
        final StringBuilder sb = new StringBuilder("w\ts\n");
        for (int w = 0; w < 3; w++) {
            if (presentW[w]) {
                sb.append(w).append('\t').append(hasVW[w] ? Long.toString(sumByW[w]) : "null").append('\n');
            }
        }
        for (int x = 0; x < GroupModel.X_SLOTS; x++) {
            if (presentX[x]) {
                sb.append(x).append('\t').append(hasVX[x] ? Long.toString(maxByX[x]) : "null").append('\n');
            }
        }
        return sorted(sb.toString());
    }

    private static String expectedThreeReadersGroups(GroupModel model) {
        final StringBuilder sb = new StringBuilder("a\tb\n");
        // Reader 1: SELECT x a, sum(s) b FROM g WHERE s > 50 GROUP BY x
        for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
            long sum = 0;
            boolean hasMatch = false;
            for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.hasV[idx] && model.sumV[idx] > 50) {
                    sum += model.sumV[idx];
                    hasMatch = true;
                }
            }
            if (hasMatch) {
                sb.append(xi).append('\t').append(sum).append('\n');
            }
        }
        // Reader 2: SELECT k % 7, max(s * 2) FROM g GROUP BY 1 (bucket 7 represents NULL k)
        final boolean[] presentRem = new boolean[8];
        final boolean[] hasVRem = new boolean[8];
        final long[] maxRem = new long[8];
        long totalGroups = 0;
        long minS = Long.MAX_VALUE;
        boolean hasMin = false;
        for (int ki = 0; ki < GroupModel.K_SLOTS; ki++) {
            final int rem = ki == GroupModel.NULL_K_INDEX ? 7 : ki % 7;
            for (int xi = 0; xi < GroupModel.X_SLOTS; xi++) {
                final int idx = ki * GroupModel.X_SLOTS + xi;
                if (model.present[idx]) {
                    totalGroups++;
                    presentRem[rem] = true;
                    if (model.hasV[idx]) {
                        final long doubled = model.sumV[idx] * 2L;
                        if (!hasVRem[rem] || doubled > maxRem[rem]) {
                            maxRem[rem] = doubled;
                            hasVRem[rem] = true;
                        }
                        if (!hasMin || model.sumV[idx] < minS) {
                            minS = model.sumV[idx];
                            hasMin = true;
                        }
                    }
                }
            }
        }
        for (int rem = 0; rem < 8; rem++) {
            if (presentRem[rem]) {
                sb.append(rem == 7 ? "null" : Integer.toString(rem)).append('\t')
                        .append(hasVRem[rem] ? Long.toString(maxRem[rem]) : "null").append('\n');
            }
        }
        // Reader 3: SELECT count(), min(s) FROM g
        sb.append(totalGroups).append('\t').append(hasMin ? Long.toString(minS) : "null").append('\n');
        return sorted(sb.toString());
    }

    private static boolean matchesD(int k) {
        return k >= 1 && k <= 500 && k % 50 != 0;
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

    private static String unsharedBatchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String unshared = unsharedSql(sql);
        final String unsharedPlan = batchRows(compiler, context, "EXPLAIN " + unshared);
        Assert.assertFalse(unshared + '\n' + unsharedPlan, unsharedPlan.contains("Shared Result") || unsharedPlan.contains("Shared Read"));
        return sorted(batchRows(compiler, context, unshared));
    }

    private static String unsharedSql(String sql) {
        if (sql.contains(GROUPS)) {
            String unshared = sql.replace(GROUPS, "WITH g AS (SELECT k, x, sum(v) s FROM t WHERE rnd_double() < 2 GROUP BY k, x) ");
            if (unshared.contains("FROM g JOIN d ON g.k = d.k AND d.w = 'none'") && unshared.contains("AND e.w = 'none'")) {
                unshared = unshared.replace(
                        "FROM g JOIN d ON g.k = d.k AND d.w = 'none'",
                        "FROM g JOIN (SELECT * FROM d WHERE rnd_double() < 2) d ON g.k = d.k AND d.w = 'none'"
                );
            }
            return unshared;
        }
        if (sql.contains(TIMED)) {
            return sql.replace(TIMED, "WITH g AS (SELECT k, x, sum(v) s, max(ts) ts FROM t WHERE rnd_double() < 2 GROUP BY k, x) ");
        }
        if (sql.contains(LIMITED_JOIN)) {
            return sql.replace(LIMITED_JOIN, "WITH g AS (SELECT a.x, d.w, sum(a.v) s FROM (SELECT * FROM t WHERE rnd_double() < 2 LIMIT 1_000) a JOIN d ON a.k = d.k GROUP BY a.x, d.w) ");
        }
        if (sql.contains(JOINED)) {
            return sql.replace(JOINED, "FROM (SELECT * FROM t WHERE rnd_double() < 2) t JOIN d ON t.k = d.k ");
        }
        if (sql.contains("FROM t FULL JOIN d ")) {
            return sql.replace("FROM t FULL JOIN d ", "FROM (SELECT * FROM t WHERE rnd_double() < 2) t FULL JOIN d ");
        }
        if (sql.contains("FROM long_sequence(5_000)")) {
            return sql.replace("FROM long_sequence(5_000)", "FROM long_sequence(5_000) WHERE rnd_double() < 2");
        }
        if (sql.contains("SELECT * FROM t LIMIT ")) {
            return sql.replace("SELECT * FROM t LIMIT ", "SELECT * FROM t WHERE rnd_double() < 2 LIMIT ");
        }
        throw new AssertionError("No unshared rewrite rule for: " + sql);
    }

    @FunctionalInterface
    private interface EngineTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    private record GroupRow(int k, long x, long s) {
    }

    private static final class GroupModel {
        private static final int K_SLOTS = 810;
        private static final int NULL_K_INDEX = 809;
        private static final int X_SLOTS = 17;
        final boolean[] hasV = new boolean[K_SLOTS * X_SLOTS];
        final boolean[] present = new boolean[K_SLOTS * X_SLOTS];
        final long[] sumV = new long[K_SLOTS * X_SLOTS];

        static GroupModel of(int rows, boolean isWalWithO3) {
            final GroupModel model = new GroupModel();
            for (int i = 1; i <= rows; i++) {
                final int mult = isWalWithO3 && i > 1_440 ? 2 : 1;
                final int ki = i % 11 == 0 ? NULL_K_INDEX : (int) ((i * 7_919L) % 809);
                final int xi = i % X_SLOTS;
                final int idx = ki * X_SLOTS + xi;
                model.present[idx] = true;
                if (i % 13 != 0) {
                    model.hasV[idx] = true;
                    model.sumV[idx] += (long) mult * (i % 101L);
                }
            }
            return model;
        }

        long countPresent() {
            long count = 0;
            for (boolean isPresent : present) {
                if (isPresent) {
                    count++;
                }
            }
            return count;
        }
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
