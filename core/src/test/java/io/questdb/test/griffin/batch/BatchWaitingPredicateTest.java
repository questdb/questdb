/*******************************************************************************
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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Predicates of the batch engine that wait for WAL progress, in a sub-query or beside one.
 */
public class BatchWaitingPredicateTest extends AbstractCairoTest {
    private static final String SEQ_TABLE = "CREATE TABLE seq AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(512))"
            + " TIMESTAMP(ts) PARTITION BY DAY";
    private static final String WAITS = " FROM long_sequence(1) WHERE wait_wal_table('foo')";

    @Test
    public void testAPredicateCallsAFunctionForTheRowsThatItsConsumerReads() throws Exception {
        // a predicate that a consumer drives calls the function of an extension as LEGACY does, which reads row by row
        assertMemoryLeak(() -> {
            for (String[] test : new String[][]{
                    {"SELECT x FROM (SELECT x FROM long_sequence(9) LIMIT 5) WHERE test_latched_counter()", "1 2 3 4 5 "},
                    {"SELECT x FROM (SELECT x FROM long_sequence(9) LIMIT 5) WHERE x % 2 = 0 AND test_latched_counter()", "1 2 "},
                    {"SELECT y FROM (SELECT x + 1 y FROM (SELECT x FROM long_sequence(9) LIMIT 5)) WHERE test_latched_counter() OR y < 3", "1 2 3 4 5 "},
                    {"SELECT s, c FROM (SELECT x % 2 s, count() c FROM long_sequence(9) GROUP BY s ORDER BY s) WHERE s = 1 OR test_latched_counter()", "1 1 "},
                    // each row of the probe has three pairs, and each pair that a join tests is a row of the consumer
                    {"SELECT b.x FROM (SELECT x % 3 k FROM long_sequence(3)) a JOIN (SELECT x, x % 3 k FROM long_sequence(9)) b"
                            + " ON a.k = b.k AND test_latched_counter()", "1 2 3 4 5 6 7 8 9 "},
                    {"SELECT b.x FROM (SELECT x % 3 k FROM long_sequence(3)) a LEFT JOIN (SELECT x, x % 3 k FROM long_sequence(9)) b"
                            + " ON a.k = b.k AND (a.k + b.x < 0 OR test_latched_counter())", "1 2 3 4 5 6 7 8 9 "},
                    {"SELECT b.x FROM (SELECT x % 3 k FROM long_sequence(3)) a JOIN (SELECT x, x % 3 k FROM long_sequence(9)) b"
                            + " ON a.k < b.k AND test_latched_counter()", "1 2 3 4 5 6 7 8 9 "},
            }) {
                assertCalls(test[0], test[1]);
            }
        });
    }

    @Test
    public void testAPredicateCallsAFunctionForTheRowsThatItsConsumerReadsBehindDrivers() throws Exception {
        // the drivers read ahead of the consumer, so they leave it the calls that others observe. They evaluate the
        // conjuncts before such a call, and all of them where every row is read anyway
        assertParallel((engine, context) -> {
            for (String[] test : new String[][]{
                    {"SELECT x FROM long_sequence(5_000) WHERE test_latched_counter()", "1 2 3 "},
                    {"SELECT x FROM long_sequence(5_000) WHERE x % 2 = 0 AND test_latched_counter()", "1 2 3 "},
                    {"SELECT n FROM seq WHERE test_latched_counter()", "1 2 3 "},
                    {"SELECT n FROM seq WHERE n % 2 = 0 AND test_latched_counter()", "1 2 3 "},
                    {"SELECT m FROM (SELECT n + 1 m FROM seq) WHERE m = 3 OR test_latched_counter()", "1 1 2 "},
                    {"SELECT a.n FROM seq a JOIN seq b ON a.n = b.n AND test_latched_counter()", "1 2 3 "},
                    {"SELECT a.n FROM seq a LEFT JOIN seq b ON a.n = b.n AND test_latched_counter()", "1 2 3 "},
                    {"SELECT a.n FROM seq a LEFT JOIN seq b ON a.n = b.n WHERE b.n > 1 OR test_latched_counter()", "1 1 1 "},
                    {"SELECT n FROM seq WHERE EXISTS (SELECT 1 FROM seq b WHERE b.n = seq.n"
                            + " AND (dateadd('y', 100, b.ts) < seq.ts OR test_latched_counter()))", "1 2 3 "},
                    // the build reads all 512 rows of its input first
                    {"SELECT n FROM seq WHERE EXISTS (SELECT 1 FROM seq b WHERE b.n % 8 = seq.n AND test_latched_counter())", "512 512 512 "},
            }) {
                assertFirstCalls(engine, context, test[0], test[1]);
            }
            for (String sql : new String[]{
                    "SELECT n FROM seq WHERE n % 2 = 0 AND test_latched_counter()",
                    "SELECT x FROM long_sequence(5_000) WHERE x % 2 = 0 AND test_latched_counter()",
                    "SELECT count() FROM seq WHERE test_latched_counter()",
            }) {
                try (RecordCursorFactory factory = engine.select(sql, context)) {
                    Assert.assertTrue(sql, hasParallelPredicate(factory));
                }
            }
            // Decision 1: an observed predicate under a hash build runs on one worker over a Gather
            final String observedUnderBuild = "SELECT a.n FROM seq a JOIN (SELECT n FROM seq WHERE test_latched_counter()) b ON a.n = b.n";
            try (RecordCursorFactory factory = engine.select(observedUnderBuild, context)) {
                Assert.assertFalse(observedUnderBuild, hasParallelFilter(factory));
            }
            final StringSink plan = new StringSink();
            TestUtils.printSql(engine, context, "EXPLAIN " + observedUnderBuild, plan);
            TestUtils.assertContains(plan, "Filter");
            TestUtils.assertContains(plan, "Gather");
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Filter") && line.endsWith(" 1 |")));
        });
    }

    @Test
    public void testAPredicateThatDrawsNumbersCallsAFunctionForAFrame() throws Exception {
        // 24 rows of a day: LEGACY filters them all before the consumer reads one, so that the numbers come in its order
        final String[] queries = {
                "SELECT n FROM seq WHERE test_latched_counter() AND rnd_int() IS NOT NULL",
                "SELECT n FROM seq WHERE test_latched_counter() AND rnd_int() IS NOT NULL LIMIT 3",
                "SELECT n FROM seq WHERE rnd_int() IS NOT NULL AND test_latched_counter() LIMIT 3",
                "SELECT n FROM seq WHERE rnd_int() IS NULL OR test_latched_counter()",
        };
        assertMemoryLeak(() -> {
            execute(SEQ_TABLE);
            for (QueryEngine queryEngine : QueryEngine.values()) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (String sql : queries) {
                        assertFirstCalls(engine, sqlExecutionContext, sql, "24 24 24 ");
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
        // the drivers of the scan leave the call to the one thread
        assertParallel((engine, context) -> {
            for (String sql : queries) {
                assertFirstCalls(engine, context, sql, "24 24 24 ");
            }
        });
    }

    @Test
    public void testAProjectionCallsAFunctionForTheRowsThatItsConsumerReads() throws Exception {
        assertMemoryLeak(() -> {
            for (String[] test : new String[][]{
                    {"SELECT test_latched_counter() FROM long_sequence(5)", "1 2 3 4 5 "},
                    {"SELECT x, test_latched_counter() c FROM long_sequence(9) LIMIT 3", "1 2 3 "},
                    {"SELECT x, CASE WHEN x % 2 = 0 THEN test_latched_counter() END c FROM long_sequence(5)", "0 1 1 2 2 "},
                    {"SELECT y + 1 z FROM (SELECT CASE WHEN test_latched_counter() THEN x END y FROM long_sequence(9) LIMIT 5)", "1 2 3 4 5 "},
                    {"SELECT x, c FROM (SELECT x, test_latched_counter() c FROM long_sequence(9)) WHERE x % 2 = 0", "1 2 3 4 "},
                    // each list has two elements
                    {"SELECT u.v FROM long_sequence(3) t, UNNEST(CASE WHEN test_latched_counter() THEN ARRAY[t.x::DOUBLE, 1] END) u(v)", "1 1 2 2 3 3 "},
            }) {
                assertCalls(test[0], test[1]);
            }
        });
    }

    @Test
    public void testAProjectionCallsAFunctionForTheRowsThatItsConsumerReadsBehindDrivers() throws Exception {
        // one thread calls the function for one row after another, also where every row is read
        assertParallel((engine, context) -> {
            for (String[] test : new String[][]{
                    {"SELECT n, test_latched_counter() c FROM seq", "1 2 3 "},
                    {"SELECT n, test_latched_counter() c FROM seq WHERE n % 2 = 0", "1 2 3 "},
                    {"SELECT x, test_latched_counter() c FROM long_sequence(5_000)", "1 2 3 "},
                    // LEGACY calls it again for each column that reads c
                    {"SELECT n, test_latched_counter() c, c d, NOT c e FROM seq", "1 2 3 "},
                    {"SELECT a.n, test_latched_counter() c FROM seq a JOIN seq b ON a.n = b.n", "1 2 3 "},
                    {"SELECT t.n, u.v FROM seq t, UNNEST(CASE WHEN test_latched_counter() THEN ARRAY[t.n::DOUBLE, 1] END) u(v)", "1 1 2 "},
                    {"SELECT n, c FROM (SELECT n, test_latched_counter() c FROM seq) ORDER BY c, n", "512 512 512 "},
                    {"SELECT c, count() FROM (SELECT n % 3 k, test_latched_counter() c FROM seq) GROUP BY k, c", "512 512 512 "},
            }) {
                assertFirstCalls(engine, context, test[0], test[1]);
            }
        });
    }

    @Test
    public void testDecimalSubqueryThatWaitsKeepsOneDriver() throws Exception {
        final String sql = "SELECT count(), sum(n) FROM seq WHERE n::DECIMAL(18, 2) <= (SELECT 100.50::DECIMAL(18, 2)" + WAITS + ")";
        assertParallel((engine, context) -> {
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                // each driver would wait for a target of its own, and could read another value
                Assert.assertFalse(hasParallelPredicate(factory));
                assertRows(engine, context, factory, "count\tsum\n100\t5050\n");
            }
        });
    }

    @Test
    public void testDriversReadAFailingSubqueryOnce() throws Exception {
        final String sql = "SELECT count() FROM seq WHERE n % 2 = (SELECT CASE WHEN test_latched_counter() AND wait_wal_table('foo') THEN x END FROM long_sequence(2))";
        assertParallel((engine, context) -> {
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                Assert.assertTrue(hasParallelPredicate(factory));
                // a failed execution leaves nothing to the next one
                for (int i = 0; i < 3; i++) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    try {
                        assertRows(engine, context, factory, "");
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "scalar sub-query returned more than one row");
                        Assert.assertEquals(sql.indexOf("SELECT CASE"), e.getPosition());
                    }
                    Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                }
            }
        });
    }

    @Test
    public void testDriversShareSubqueriesBesideAWait() throws Exception {
        final String waits = " AND n IN (CASE WHEN wait_wal_table('foo') THEN 1 ELSE 2 END, 3, 5, 500)";
        assertParallel((engine, context) -> {
            for (String[] test : new String[][]{
                    {"n <= (SELECT max(n) - 400 FROM seq WHERE test_latched_counter())", "count\tsum\n3\t9\n"},
                    {"n::DECIMAL(18, 2) <= (SELECT max(n)::DECIMAL(18, 2) - 400 FROM seq WHERE test_latched_counter())", "count\tsum\n3\t9\n"},
                    {"(n = 1 OR n > (SELECT max(n) - 400 FROM seq WHERE test_latched_counter()))", "count\tsum\n2\t501\n"},
            }) {
                final String sql = "SELECT count(), sum(n) FROM seq WHERE " + test[0] + waits;
                try (RecordCursorFactory factory = engine.select(sql, context)) {
                    for (int i = 0; i < 2; i++) {
                        TestLatchedCounterFunctionFactory.reset(null);
                        assertRows(engine, context, factory, test[1]);
                        Assert.assertEquals(sql, 512, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            }
        });
    }

    @Test
    public void testSubqueriesBesideAWaitReadEveryRow() throws Exception {
        assertMemoryLeak(() -> {
            createWalTables();
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, CASE WHEN x % 5 > 0 THEN 's' || x % 5 END::SYMBOL sym, timestamp_sequence('1969-12-31T23:59:59', 500_000) ts
                        FROM long_sequence(20)
                    )""");
            final String waits = " AND x IN (CASE WHEN wait_wal_table('foo') THEN 1 ELSE 2 END, 4, 5, 6, 9, 10, 13)";
            final int[] allWait = {1, 4, 5, 6, 9, 10, 13};
            final Object[][] cases = {
                    // texts of a SYMBOL, a STRING and a VARCHAR column, with NULL, empty and long ones
                    {"sym IN (SELECT sym FROM t WHERE x < 5)", new int[]{1, 4, 6, 9, 13}},
                    {"sym IN (SELECT sym FROM t)", allWait},
                    {"sym IN (SELECT sym::STRING FROM t WHERE x > 3)", allWait},
                    {"sym IN (SELECT (CASE WHEN x = 2 THEN '' WHEN x = 3 THEN repeat_me ELSE sym::STRING END)::VARCHAR FROM (SELECT x, sym, rpad('s1', 100, 'z') repeat_me FROM t))", allWait},
                    {"sym IN (SELECT sym FROM t WHERE x < 0)", new int[]{}},
                    {"sym IN (SELECT NULL FROM t)", new int[]{5, 10}},
                    // scalars, also of no row and of NULL
                    {"sym = (SELECT max(sym::STRING) FROM t WHERE x < 5)", new int[]{4, 9}},
                    {"x < (SELECT max(x) - 10 FROM t)", new int[]{1, 4, 5, 6, 9}},
                    {"x > (SELECT 5.5 FROM long_sequence(1))", new int[]{6, 9, 10, 13}},
                    {"x >= (SELECT x FROM t WHERE x < 0)", new int[]{}},
                    {"x::DECIMAL(18, 1) <= (SELECT 9.5::DECIMAL(18, 1) FROM long_sequence(1))", new int[]{1, 4, 5, 6, 9}},
                    {"ts > (SELECT '1970-01-01T00:00:00' FROM long_sequence(1))", new int[]{4, 5, 6, 9, 10, 13}},
                    {"ts BETWEEN (SELECT '1970-01-01T00:00:03'::VARCHAR FROM long_sequence(1)) AND (SELECT min(ts) FROM t)", new int[]{1, 4, 5, 6, 9}},
                    {"(SELECT count() > 3 FROM t)", allWait},
            };
            for (Object[] testCase : cases) {
                final String predicate = (String) testCase[0];
                final int[] matching = (int[]) testCase[1];
                assertWaitingRows("SELECT x, sym, ts FROM t WHERE " + predicate + waits, expectedSubqueryTableRows(matching, false), 0, 1);
                assertWaitingRows("SELECT x, sym, ts FROM t WHERE x = 1 OR " + predicate + waits, expectedSubqueryTableRows(matching, true), 0, 1);
            }
            final String failing = "SELECT x FROM t WHERE x < (SELECT x FROM t)" + waits;
            assertFailure(failing, failing.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testWaitingSubqueriesWaitAtTheFirstRowThatReadsThem() throws Exception {
        assertMemoryLeak(() -> {
            createWalTables();
            final String allFour = expectedSequenceRows(1, 2, 3, 4);
            final Object[][] cases = {
                    {"x = (SELECT 2L" + WAITS + ")", new int[]{1, 2}},
                    {"x < (SELECT 3L" + WAITS + ")", new int[]{1, 2}},
                    {"x > (SELECT 2.5" + WAITS + ")", new int[]{1, 3, 4}},
                    {"x <= (SELECT 2" + WAITS + ")", new int[]{1, 2}},
                    {"NOT (x >= (SELECT 3L" + WAITS + "))", new int[]{1, 2}},
                    {"x::STRING > (SELECT '2'" + WAITS + ")", new int[]{1, 3, 4}},
                    // no row, which compares as NULL
                    {"x < (SELECT 3L" + WAITS + " AND x > 1)", new int[]{1}},
                    {"(SELECT true" + WAITS + ")", new int[]{1, 2, 3, 4}},
                    {"x::TIMESTAMP = (SELECT 2::TIMESTAMP" + WAITS + ")", new int[]{1, 2}},
                    {"x::TIMESTAMP < (SELECT 3::TIMESTAMP" + WAITS + ")", new int[]{1, 2}},
                    {"x::TIMESTAMP >= (SELECT 2::TIMESTAMP::TIMESTAMP_NS" + WAITS + ")", new int[]{1, 2, 3, 4}},
                    // a text finer than the column rounds up for < and down for >
                    {"x::TIMESTAMP < (SELECT '1970-01-01T00:00:00.000002001'" + WAITS + ")", new int[]{1, 2}},
                    {"x::TIMESTAMP > (SELECT '1970-01-01T00:00:00.000002999'::VARCHAR" + WAITS + ")", new int[]{1, 3, 4}},
                    {"x::TIMESTAMP <= (SELECT NULL::VARCHAR" + WAITS + ")", new int[]{1}},
                    {"x::TIMESTAMP BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND 2::TIMESTAMP", new int[]{1, 2, 3}},
                    {"x::TIMESTAMP BETWEEN 2::TIMESTAMP AND (SELECT '1970-01-01T00:00:00.000002'" + WAITS + ")", new int[]{1, 2}},
                    {"x::TIMESTAMP BETWEEN (x - 1)::TIMESTAMP AND (SELECT 2::TIMESTAMP" + WAITS + ")", new int[]{1, 2}},
                    {"x::TIMESTAMP NOT BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND (x + 1)::TIMESTAMP", new int[]{1, 2}},
                    // the read goes on after the bound it read before the wait, and one wait for both commits is enough
                    {"x::TIMESTAMP BETWEEN (SELECT 2::TIMESTAMP FROM long_sequence(1)) AND (SELECT 3::TIMESTAMP" + WAITS + ")", new int[]{1, 2, 3}},
                    {"x::TIMESTAMP BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND (SELECT 2::TIMESTAMP FROM long_sequence(1) WHERE wait_wal_table('bar'))", new int[]{1, 2, 3}},
            };
            for (Object[] testCase : cases) {
                final String predicate = (String) testCase[0];
                final int[] matching = (int[]) testCase[1];
                assertWaitingRows("SELECT x FROM long_sequence(4) WHERE x = 1 OR " + predicate, expectedSequenceRows(matching), 1, 1);
                // a query that reads no such row does not wait
                assertWaitingRows("SELECT x FROM long_sequence(4) WHERE x > 0 OR " + predicate, allFour, 4, 0);
                // nor does a computed column under the filter keep the rows before the wait
                assertWaitingRows("SELECT * FROM (SELECT x, x * 2.5 y FROM long_sequence(4)) WHERE y < 3 OR " + predicate, expectedSequencePairRows(matching), 1, 1);
            }
            for (String[] failing : new String[][]{
                    {"x::TIMESTAMP < (SELECT 'abc'" + WAITS + ")", "the cursor selected invalid timestamp value: abc"},
                    {"x::TIMESTAMP > (SELECT 'abc'::VARCHAR" + WAITS + ")", "the cursor selected invalid timestamp value: abc"},
                    {"x < (SELECT x FROM long_sequence(2) WHERE wait_wal_table('foo'))", "scalar sub-query returned more than one row"},
                    {"x::TIMESTAMP BETWEEN 1::TIMESTAMP AND (SELECT x::TIMESTAMP FROM long_sequence(2) WHERE wait_wal_table('foo'))",
                            "scalar sub-query returned more than one row"},
            }) {
                final String sql = "SELECT x FROM long_sequence(4) WHERE x = 1 OR " + failing[0];
                assertFailure(sql, sql.indexOf("(SELECT") + 1, failing[1]);
            }
        });
    }

    /**
     * Asserts how often {@code test_latched_counter()} ran, with both engines, as a consumer had each row of {@code sql}.
     */
    private static void assertCalls(String sql, String expected) throws Exception {
        for (QueryEngine queryEngine : QueryEngine.values()) {
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try (RecordCursorFactory factory = select(sql)) {
                TestUtils.assertEquals(queryEngine + ": " + sql, expected, calls(factory, sqlExecutionContext, Integer.MAX_VALUE));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        }
    }

    /**
     * Asserts that both engines fail to execute {@code sql} with {@code message} at {@code position}.
     */
    private static void assertFailure(String sql, int position, String message) throws Exception {
        for (QueryEngine queryEngine : QueryEngine.values()) {
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                Assert.fail(sql);
            } catch (SqlException | CairoException e) {
                TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), message);
                Assert.assertEquals(sql, position, ((FlyweightMessageContainer) e).getPosition());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        }
    }

    /**
     * Asserts how often {@code test_latched_counter()} ran, for the rows in their order, as a consumer had each of the first
     * three rows of {@code sql}, in two executions.
     */
    private static void assertFirstCalls(CairoEngine engine, SqlExecutionContext context, String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = engine.select(sql, context)) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, expected, calls(factory, context, 3));
            }
        }
    }

    /**
     * Runs {@code test} on an engine whose queries run on four drivers, over 512 rows of {@code seq} in as many frames.
     */
    private static void assertParallel(ParallelTest test) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("waiting-predicate", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, _, context) -> {
            local.getBatchTestHooks().setSmallDataShared(true);
            local.execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            local.execute(SEQ_TABLE, context);
            context.setQueryEngine(QueryEngine.BATCH);
            test.run(local, context);
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    /**
     * Asserts the rows of {@code factory}, which waits for a commit to {@code foo} that applies once it waits.
     */
    private static void assertRows(CairoEngine engine, SqlExecutionContext context, RecordCursorFactory factory, String expected) throws Exception {
        engine.execute("INSERT INTO foo VALUES (42)", context);
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo"));
        final long previous = tracker.getWaiterRegistrationCount();
        final CompletableFuture<Void> apply = CompletableFuture.runAsync(() -> {
            try {
                TestUtils.assertEventually(() -> Assert.assertTrue(tracker.getWaiterRegistrationCount() > previous), 20);
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                TestUtils.drainWalQueue(engine);
                Path.clearThreadLocals();
                Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
            }
        });
        try (RecordCursor cursor = factory.getCursor(context)) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), actual);
            TestUtils.assertEquals(expected, actual);
        } finally {
            apply.join();
        }
    }

    /**
     * Asserts that BATCH returns {@code expected} to a consumer of its cursor and to one of its batches that
     * reads row by row, waiting {@code waits} times, the first time after {@code rowsBefore} rows.
     */
    private static void assertWaitingRows(String sql, String expected, int rowsBefore, int waits) throws Exception {
        drainWalQueue();
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql, context)) {
                for (int i = 0; i < 2; i++) {
                    execute("INSERT INTO foo VALUES (0)");
                    execute("INSERT INTO bar VALUES (0)");
                    final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
                    final AtomicInteger registered = new AtomicInteger();
                    final TaskWait.Sink previous = TaskWait.enter(wait -> {
                        pendingWait.set(wait);
                        if (wait instanceof TaskWalWait) {
                            registered.incrementAndGet();
                        }
                    });
                    final StringSink actual = new StringSink();
                    int rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final ResultBatch batches = i > 0 ? Objects.requireNonNull(ResultBatch.of(cursor)) : null;
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (true) {
                            try {
                                if (!(batches != null ? batches.advanceRow() : cursor.hasNext())) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                final TaskWait wait = pendingWait.getAndSet(null);
                                if (wait instanceof TaskWalWait) {
                                    Assert.assertEquals(sql, rowsBefore, rowCount);
                                    drainWalQueue();
                                    // a commit after the open does not move what the query waits for
                                    execute("INSERT INTO foo VALUES (0)");
                                } else if (wait != null) {
                                    final CountDownLatch fired = new CountDownLatch(1);
                                    wait.arm(fired::countDown);
                                    Assert.assertTrue(sql + " wait did not fire", fired.await(60, TimeUnit.SECONDS));
                                }
                                continue;
                            }
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            rowCount++;
                        }
                    } finally {
                        TaskWait.enter(previous);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql, waits, registered.get());
                    drainWalQueue();
                }
            }
        }
    }

    private static String expectedSequencePairRows(int... xs) {
        final StringSink sink = new StringSink();
        sink.put("x\ty\n");
        for (int x : xs) {
            sink.put(x).put('\t').put(x * 2.5).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSequenceRows(int... xs) {
        final StringSink sink = new StringSink();
        sink.put("x\n");
        for (int x : xs) {
            sink.put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSubqueryTableRows(int[] matching, boolean includeOne) {
        final StringSink sink = new StringSink();
        sink.put("x\tsym\tts\n");
        boolean hasOne = false;
        for (int x : matching) {
            if (x == 1) {
                hasOne = true;
                break;
            }
        }
        if (includeOne && !hasOne) {
            appendSubqueryTableRow(sink, 1);
        }
        for (int x : matching) {
            appendSubqueryTableRow(sink, x);
        }
        return sink.toString();
    }

    private static void appendSubqueryTableRow(StringSink sink, int x) {
        sink.put(x).put('\t');
        if (x % 5 > 0) {
            sink.put('s').put(x % 5);
        }
        sink.put('\t');
        MicrosTimestampDriver.INSTANCE.append(sink, -1_000_000L + (x - 1L) * 500_000L);
        sink.put('\n');
    }

    /**
     * How often {@code test_latched_counter()} ran as a consumer had read each of the first {@code maxRows} rows.
     */
    private static StringSink calls(RecordCursorFactory factory, SqlExecutionContext context, int maxRows) throws Exception {
        final StringSink calls = new StringSink();
        final StringSink row = new StringSink();
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursor cursor = factory.getCursor(context)) {
            for (int i = 0; i < maxRows && cursor.hasNext(); i++) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row);
                calls.put(TestLatchedCounterFunctionFactory.getCount()).put(' ');
            }
        }
        return calls;
    }

    private static void createWalTables() throws Exception {
        execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE bar (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static boolean hasParallelFilter(ExplainNode plan) {
        if (plan.getWorkers() > 1 && plan.hasPredicate() && ("Filter".equals(plan.getOperation()) || plan.getOperation().contains("Scan"))) {
            return true;
        }
        for (int i = 0; i < plan.getChildCount(); i++) {
            if (hasParallelFilter(plan.getChild(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasParallelFilter(RecordCursorFactory factory) {
        while (!(factory instanceof BatchRecordCursorFactory batch)) {
            factory = factory.getBaseFactory();
        }
        return hasParallelFilter(batch.getExplainRoot());
    }

    private static boolean hasParallelPredicate(ExplainNode plan) {
        if (plan.getWorkers() > 1 && plan.hasPredicate()) {
            return true;
        }
        for (int i = 0; i < plan.getChildCount(); i++) {
            if (hasParallelPredicate(plan.getChild(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasParallelPredicate(RecordCursorFactory factory) {
        while (!(factory instanceof BatchRecordCursorFactory batch)) {
            factory = factory.getBaseFactory();
        }
        return hasParallelPredicate(batch.getExplainRoot());
    }

    @FunctionalInterface
    private interface ParallelTest {
        void run(CairoEngine engine, SqlExecutionContext context) throws Exception;
    }
}
