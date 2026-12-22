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
import io.questdb.griffin.batch.ExplainNode;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Predicates of the batch engine that wait for WAL progress, in a sub-query or beside one. LEGACY, which waits in place,
 * is the reference of their rows.
 */
public class BatchWaitingPredicateTest extends AbstractCairoTest {
    private static final String WAITS = " FROM long_sequence(1) WHERE wait_wal_table('foo')";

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
            for (String predicate : new String[]{
                    // texts of a SYMBOL, a STRING and a VARCHAR column, with NULL, empty and long ones
                    "sym IN (SELECT sym FROM t WHERE x < 5)",
                    "sym IN (SELECT sym FROM t)",
                    "sym IN (SELECT sym::STRING FROM t WHERE x > 3)",
                    "sym IN (SELECT (CASE WHEN x = 2 THEN '' WHEN x = 3 THEN repeat_me ELSE sym::STRING END)::VARCHAR FROM (SELECT x, sym, rpad('s1', 100, 'z') repeat_me FROM t))",
                    "sym IN (SELECT sym FROM t WHERE x < 0)",
                    "sym IN (SELECT NULL FROM t)",
                    // scalars, also of no row and of NULL
                    "sym = (SELECT max(sym::STRING) FROM t WHERE x < 5)",
                    "x < (SELECT max(x) - 10 FROM t)",
                    "x > (SELECT 5.5 FROM long_sequence(1))",
                    "x >= (SELECT x FROM t WHERE x < 0)",
                    "x::DECIMAL(18, 1) <= (SELECT 9.5::DECIMAL(18, 1) FROM long_sequence(1))",
                    "ts > (SELECT '1970-01-01T00:00:00' FROM long_sequence(1))",
                    "ts BETWEEN (SELECT '1970-01-01T00:00:03'::VARCHAR FROM long_sequence(1)) AND (SELECT min(ts) FROM t)",
                    "(SELECT count() > 3 FROM t)",
            }) {
                assertWaitingRows("SELECT x, sym, ts FROM t WHERE " + predicate + waits, 0, 1);
                assertWaitingRows("SELECT x, sym, ts FROM t WHERE x = 1 OR " + predicate + waits, 0, 1);
            }
            final String failing = "SELECT x FROM t WHERE x < (SELECT x FROM t)" + waits;
            assertFailure(failing, failing.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
        });
    }

    @Test
    public void testWaitingSubqueriesWaitAtTheFirstRowThatReadsThem() throws Exception {
        assertMemoryLeak(() -> {
            createWalTables();
            for (String predicate : new String[]{
                    "x = (SELECT 2L" + WAITS + ")",
                    "x < (SELECT 3L" + WAITS + ")",
                    "x > (SELECT 2.5" + WAITS + ")",
                    "x <= (SELECT 2" + WAITS + ")",
                    "NOT (x >= (SELECT 3L" + WAITS + "))",
                    "x::STRING > (SELECT '2'" + WAITS + ")",
                    // no row, which compares as NULL
                    "x < (SELECT 3L" + WAITS + " AND x > 1)",
                    "(SELECT true" + WAITS + ")",
                    "x::TIMESTAMP = (SELECT 2::TIMESTAMP" + WAITS + ")",
                    "x::TIMESTAMP < (SELECT 3::TIMESTAMP" + WAITS + ")",
                    "x::TIMESTAMP >= (SELECT 2::TIMESTAMP::TIMESTAMP_NS" + WAITS + ")",
                    // a text finer than the column rounds up for < and down for >
                    "x::TIMESTAMP < (SELECT '1970-01-01T00:00:00.000002001'" + WAITS + ")",
                    "x::TIMESTAMP > (SELECT '1970-01-01T00:00:00.000002999'::VARCHAR" + WAITS + ")",
                    "x::TIMESTAMP <= (SELECT NULL::VARCHAR" + WAITS + ")",
                    "x::TIMESTAMP BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND 2::TIMESTAMP",
                    "x::TIMESTAMP BETWEEN 2::TIMESTAMP AND (SELECT '1970-01-01T00:00:00.000002'" + WAITS + ")",
                    "x::TIMESTAMP BETWEEN (x - 1)::TIMESTAMP AND (SELECT 2::TIMESTAMP" + WAITS + ")",
                    "x::TIMESTAMP NOT BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND (x + 1)::TIMESTAMP",
                    // the read goes on after the bound it read before the wait, and one wait for both commits is enough
                    "x::TIMESTAMP BETWEEN (SELECT 2::TIMESTAMP FROM long_sequence(1)) AND (SELECT 3::TIMESTAMP" + WAITS + ")",
                    "x::TIMESTAMP BETWEEN (SELECT 3::TIMESTAMP" + WAITS + ") AND (SELECT 2::TIMESTAMP FROM long_sequence(1) WHERE wait_wal_table('bar'))",
            }) {
                assertWaitingRows("SELECT x FROM long_sequence(4) WHERE x = 1 OR " + predicate, 1, 1);
                // a query that reads no such row does not wait
                assertWaitingRows("SELECT x FROM long_sequence(4) WHERE x > 0 OR " + predicate, 4, 0);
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

    /** Asserts that both engines fail to execute {@code sql} with {@code message} at {@code position}. */
    private static void assertFailure(String sql, int position, String message) throws Exception {
        for (QueryEngine queryEngine : QueryEngine.values()) {
            sqlExecutionContext.setQueryEngine(queryEngine);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                Assert.fail(sql);
            } catch (SqlException | CairoException e) {
                TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), message);
                Assert.assertEquals(sql, position, ((FlyweightMessageContainer) e).getPosition());
            } finally {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        }
    }

    /** Runs {@code test} on an engine whose queries run on four drivers, over 512 rows of {@code seq} in as many frames. */
    private static void assertParallel(ParallelTest test) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("waiting-predicate", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, _, context) -> {
            local.execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            local.execute("CREATE TABLE seq AS (SELECT x n, timestamp_sequence(0, 3_600_000_000L) ts FROM long_sequence(512)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            test.run(local, context);
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    /** Asserts the rows of {@code factory}, which waits for a commit to {@code foo} that applies once it waits. */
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
     * Asserts that BATCH returns LEGACY's rows of {@code sql} twice, waiting {@code waits} times, the first time after
     * {@code rowsBefore} rows.
     */
    private static void assertWaitingRows(String sql, int rowsBefore, int waits) throws Exception {
        drainWalQueue();
        final StringSink expected = new StringSink();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), expected);
        }
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql, context)) {
                for (int i = 0; i < 2; i++) {
                    execute("INSERT INTO foo VALUES (0)");
                    execute("INSERT INTO bar VALUES (0)");
                    final AtomicInteger registered = new AtomicInteger();
                    final TaskWait.Sink previous = TaskWait.enter(_ -> registered.incrementAndGet());
                    final StringSink actual = new StringSink();
                    int rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (true) {
                            try {
                                if (!cursor.hasNext()) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                Assert.assertEquals(sql, rowsBefore, rowCount);
                                drainWalQueue();
                                // a commit after the open does not move what the query waits for
                                execute("INSERT INTO foo VALUES (0)");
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

    private static void createWalTables() throws Exception {
        execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE bar (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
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
