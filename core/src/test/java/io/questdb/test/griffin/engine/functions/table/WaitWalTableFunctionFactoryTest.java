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

package io.questdb.test.griffin.engine.functions.table;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.functions.table.WaitWalTableFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class WaitWalTableFunctionFactoryTest extends AbstractCairoTest {

    @Test(timeout = 30_000)
    public void testEarlyControlWakeRechecksTheOriginalWalTarget() throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, "1ms");
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into foo values (1)");
            final var tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo"));
            final long bound = tracker.getSeqTxn();
            bindVariableService.setLong(0, bound);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(
                    sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, sqlExecutionContext.getCircuitBreaker()
            )) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("select wait_wal_table('foo',$1)", context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> pending = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(pending::set);
                    try {
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        final TaskWait first = pending.get();
                        final CountDownLatch control = new CountDownLatch(1);
                        first.arm(control::countDown);
                        Assert.assertTrue(control.await(5, TimeUnit.SECONDS));
                        Assert.assertEquals(FiberWaitCoordinator.REASON_TIMER, first.getReason());
                        Assert.assertTrue(tracker.getWriterTxn() < bound);
                        bindVariableService.setLong(0, bound + 1000);
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        final TaskWait next = pending.get();
                        drainWalQueue();
                        final AtomicInteger wakes = new AtomicInteger();
                        next.arm(wakes::incrementAndGet);
                        Assert.assertEquals(FiberWaitCoordinator.REASON_WAL, next.getReason());
                        Assert.assertEquals(1, wakes.get());
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(cursor.getRecord().getBool(0));
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSavedWalWaitKeepsInitialTargetAcrossApplyAndResume() throws Exception {
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, "1h");
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
            final var tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo"));
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(
                    sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, sqlExecutionContext.getCircuitBreaker()
            )) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (int applyTiming = 0; applyTiming < 3; applyTiming++) {
                    for (int argument = 0; argument < 4; argument++) {
                        drainWalQueue();
                        execute("insert into foo values (42)");
                        final long target = tracker.getSeqTxn();
                        bindVariableService.setLong(0, target);
                        final String suffix = switch (argument) {
                            case 0 -> "";
                            case 1 -> "," + target;
                            case 2 -> ",$1";
                            default -> ",null";
                        };
                        try (RecordCursorFactory factory = select("select wait_wal_table('foo'" + suffix + ")", context);
                             RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> pending = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(pending::set);
                            final FiberCancellationSignal old = SuspensionScope.getSupplementalCancellationSignal();
                            final long oldGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration();
                            final boolean duringRegistration = applyTiming == 1;
                            final AtomicInteger during = new AtomicInteger();
                            final FiberCancellationSignal signal = new FiberCancellationSignal(() -> {
                                if (duringRegistration) {
                                    // The coordinator is arming its sources and has not yet linked the WAL waiter.
                                    during.incrementAndGet();
                                    drainWalQueue();
                                }
                            });
                            try {
                                SuspensionScope.enterSupplementalCancellationSignal(signal, signal.getGeneration());
                                Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                final TaskWait notification = pending.get();
                                final AtomicInteger callbacks = new AtomicInteger();
                                if (applyTiming == 0) {
                                    drainWalQueue();
                                }
                                notification.arm(callbacks::incrementAndGet);
                                if (applyTiming == 2) {
                                    Assert.assertEquals(0, callbacks.get());
                                    drainWalQueue();
                                }
                                Assert.assertEquals(1, callbacks.get());
                                Assert.assertEquals(duringRegistration ? 1 : 0, during.get());
                                Assert.assertEquals(target, tracker.getWriterTxn());

                                // A commit and bind change after readiness must not move the target before resume.
                                execute("insert into foo values (84)");
                                bindVariableService.setLong(0, target + 1000);
                                Assert.assertTrue(tracker.getSeqTxn() > tracker.getWriterTxn());
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(cursor.getRecord().getBool(0));
                                Assert.assertFalse(cursor.hasNext());
                                Assert.assertSame(notification, pending.get());
                                drainWalQueue();
                                Assert.assertEquals(1, callbacks.get());
                            } finally {
                                SuspensionScope.enterSupplementalCancellationSignal(old, oldGeneration);
                                TaskWait.enter(previous);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSavedWalWaitReportsSuspensionAfterArming() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into foo values (0)");
            final var tracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo"));
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("select wait_wal_table('foo')", context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> pending = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(pending::set);
                    try {
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        final AtomicInteger wakes = new AtomicInteger();
                        pending.get().arm(wakes::incrementAndGet);
                        tracker.setSuspended(ErrorTag.NONE, "suspension while waiting");
                        Assert.assertEquals(1, wakes.get());
                        final CairoException error = Assert.assertThrows(CairoException.class, cursor::hasNext);
                        TestUtils.assertContains(error.getFlyweightMessage(), "table is suspended");
                        tracker.setSuspended(ErrorTag.NONE, "duplicate suspension");
                        Assert.assertEquals(1, wakes.get());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchDriverClonesBindWalTargetOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
            execute("insert into foo values(42)");
            drainWalQueue();
            final WaitWalFunction.Target target = new WaitWalFunction.Target();
            try (WaitWalFunction first = newWaitWalFunction("foo"); WaitWalFunction second = newWaitWalFunction("foo")) {
                first.enableSavedWait(target);
                second.enableSavedWait(target);
                first.init(null, sqlExecutionContext);
                execute("insert into foo values(84)");
                second.init(null, sqlExecutionContext);
                final AtomicReference<TaskWait> registration = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(registration::set);
                try {
                    Assert.assertTrue(first.getBool());
                    Assert.assertTrue(second.getBool());
                    Assert.assertNull(registration.get());
                    target.reset();
                    second.init(null, sqlExecutionContext);
                    Assert.assertThrows(QueryPendingException.class, second::getBool);
                    Assert.assertNotNull(registration.get());
                    drainWalQueue();
                    Assert.assertTrue(second.getBool());
                } finally {
                    TaskWait.enter(previous);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchParallelFilterWaitAndCancellation() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("parallel-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, compiler, context) -> {
            local.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal", context);
            local.execute("create table seq as (select x n, timestamp_sequence(0,3600000000L) ts from long_sequence(512)) timestamp(ts) partition by day", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(local);
            ((SqlExecutionContextImpl) context).with(breaker);
            final String filterQuery = "select count(), sum(n) from seq where n > 0 and wait_wal_table('foo')";
            final String scalarQuery = "select count(), sum(n) from seq where n % 2 = "
                    + "(select case when test_latched_counter() and wait_wal_table('foo') then 1L else 0L end)";
            for (String sql : new String[]{
                    filterQuery,
                    // one driver computes an aggregate argument that waits
                    "select count(), sum(case when n > 0 and wait_wal_table('foo') then n else 0L end) from seq",
                    scalarQuery
            }) {
                final boolean scalar = sql.equals(scalarQuery);
                final boolean isFilter = sql.equals(filterQuery);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertTrue(sql, hasBatchOperation(factory, scalar ? "Table Scan" : isFilter ? "Partial Group By" : "Group By", scalar || isFilter ? 4 : 1, scalar));
                    final var tracker = local.getTableSequencerAPI().getTxnTracker(local.verifyTableName("foo"));
                    for (boolean cancel : new boolean[]{false, true, false}) {
                        local.execute("insert into foo values(42)", context);
                        TestLatchedCounterFunctionFactory.reset(null);
                        final long previous = tracker.getWaiterRegistrationCount();
                        final CompletableFuture<Void> wake = CompletableFuture.runAsync(() -> {
                            try {
                                TestUtils.assertEventually(() -> Assert.assertTrue(tracker.getWaiterRegistrationCount() >= previous + (isFilter ? 2 : 1)), 5);
                                if (cancel) {
                                    breaker.cancel();
                                }
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            } finally {
                                try {
                                    TestUtils.drainWalQueue(local);
                                } finally {
                                    Path.clearThreadLocals();
                                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                                }
                            }
                        });
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            if (cancel) {
                                final CairoException failure = Assert.assertThrows(CairoException.class, cursor::hasNext);
                                Assert.assertTrue(failure.isCancellation());
                            } else {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(scalar ? 256 : 512, cursor.getRecord().getLong(0));
                                Assert.assertEquals(scalar ? 65536 : 131328, cursor.getRecord().getLong(1));
                                Assert.assertFalse(cursor.hasNext());
                            }
                        } finally {
                            wake.join();
                            breaker.reset();
                        }
                        if (scalar) {
                            Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                }
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    @Test(timeout = 30_000)
    public void testGroupResumesSelectedRowsAfterAsofSweep() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("partition-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            local.execute("create table targets(ts timestamp) timestamp(ts) partition by day wal", context);
            local.execute("create table l as (select x id, (x % 31)::int k, x::timestamp ts from long_sequence(26000)) timestamp(ts)", context);
            local.execute("create table r as (select x v, (x % 31)::int k, x::timestamp ts from long_sequence(200)) timestamp(ts)", context);
            final String sql = "select k, sum(case when id<=32 or wait_wal_table('targets',1) and (id<128 or wait_wal_table('targets',2)) then v else -1L end)"
                    + " from (select l.id id, l.k k, r.v v from l asof join ((select * from (r union all r) order by ts) timestamp(ts)) r on(k)) group by k order by k";
            final long[] sums = new long[31];
            for (int id = 1; id <= 26000; id++) {
                final int latest = Math.min(id, 200);
                sums[id % 31] += latest - Math.floorMod(latest - id, 31);
            }
            final var tracker = local.getTableSequencerAPI().getTxnTracker(local.verifyTableName("targets"));
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                Assert.assertTrue(sql, hasBatchOperation(factory, "Group By", 4, false));
                for (int execution = 0; execution < 3; execution++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            if (execution < 2) {
                                long registrations = tracker.getWaiterRegistrationCount();
                                for (int target = 1; target <= (execution == 0 ? 1 : 2); target++) {
                                    // two drivers wait before the target commits, whenever the second one gets there
                                    boolean isCommitDue = false;
                                    while (!isCommitDue) {
                                        wait.set(null);
                                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                        final TaskWait registration = wait.get();
                                        Assert.assertNotNull(registration);
                                        isCommitDue = tracker.getWaiterRegistrationCount() >= registrations + 2;
                                        if (isCommitDue) {
                                            if (execution == 0) {
                                                break;
                                            }
                                            // the drivers wait for the next target as soon as this one commits
                                            registrations = tracker.getWaiterRegistrationCount();
                                            local.execute("insert into targets values(1)", context);
                                            TestUtils.drainWalQueue(local);
                                        }
                                        final CountDownLatch ready = new CountDownLatch(1);
                                        registration.arm(ready::countDown);
                                        Assert.assertTrue(ready.await(5, TimeUnit.SECONDS));
                                        registration.close();
                                    }
                                }
                                if (execution == 0) {
                                    continue;
                                }
                            }
                        } finally {
                            TaskWait.enter(previous);
                        }
                        int count = 0;
                        while (cursor.hasNext()) {
                            final int key = cursor.getRecord().getInt(0);
                            Assert.assertEquals(count++, key);
                            Assert.assertEquals(sums[key], cursor.getRecord().getLong(1));
                        }
                        Assert.assertEquals(31, count);
                    }
                }
            }
            Assert.assertEquals(0, local.getBusyReaderCount());
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    @Test(timeout = 30_000)
    public void testBatchAggregateAndJoinKeepPreviouslyConsumedRows() throws Exception {
        // the test stages its WAL waits, which waits for asynchronous reads would precede
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(3))");
            final String[] queries = {
                    "SELECT first(CASE WHEN wait_wal_table('foo') THEN 6L ELSE x END) FROM long_sequence(3)",
                    "SELECT cast(corr(x, CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END) * 6 AS LONG) FROM seq",
                    "SELECT last(CASE WHEN x=1 OR wait_wal_table('foo') THEN 2L*x ELSE 0L END) FROM seq",
                    "SELECT length(string_agg(CASE WHEN x=1 OR wait_wal_table('foo') THEN cast(x as string) ELSE '' END, ','))+1L FROM seq",
                    "SELECT sum(v) FROM (SELECT x, first(CASE WHEN wait_wal_table('foo') THEN x ELSE 0L END) v FROM seq GROUP BY x)",
                    "SELECT sum(s) FROM (SELECT CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END k, sum(x) s FROM seq GROUP BY k)",
                    "SELECT sum(x) FROM long_sequence(3) WHERE x = 1 OR wait_wal_table('foo')",
                    "SELECT sum(CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END) FROM long_sequence(3)",
                    "SELECT sum(abs(CASE WHEN x=1 OR wait_wal_table('foo') THEN -x ELSE 0L END)) FROM seq",
                    "SELECT sum(v) FROM (SELECT x%2 k, sum(CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END) v FROM seq GROUP BY k)",
                    "SELECT sum(v) FROM (SELECT x, sum(CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END) v, max(x) FROM seq GROUP BY x)",
                    "SELECT sum(x) FROM (SELECT x FROM seq INTERSECT SELECT x FROM seq WHERE x=1 OR wait_wal_table('foo'))",
                    "SELECT sum(b.x) FROM seq a LEFT JOIN seq b ON a.x=b.x AND (a.x+b.x=2 OR wait_wal_table('foo'))",
                    "SELECT sum(a.x) FROM seq a JOIN (SELECT x FROM seq WHERE x = 1 OR wait_wal_table('foo')) b ON a.x = b.x"
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    execute("INSERT INTO foo VALUES (0)");
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull(sql, wait.get());
                            drainWalQueue();
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(sql, 6L, cursor.getRecord().getLong(0));
                            Assert.assertFalse(sql, cursor.hasNext());
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBatchAggregateThatCannotRepeatACallSuspends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(3))");
            final AtomicInteger polls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    polls.incrementAndGet();
                    drainWalQueue();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                // count_distinct does not declare that it reads its argument before it changes its set, but it reads it
                // for every row, so a stage ahead of the aggregate computes it and suspends on the wait
                for (String sql : new String[]{
                        "SELECT count_distinct(CASE WHEN x = 1 OR wait_wal_table('foo') THEN x END) FROM seq GROUP BY x % 1",
                        "SELECT count_distinct(CASE WHEN x = 1 OR wait_wal_table('foo') THEN x END) d FROM seq GROUP BY x % 1, x % 1 + 1"
                }) {
                    execute("INSERT INTO foo VALUES (0)");
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull(sql, wait.get());
                            drainWalQueue();
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(sql, 3, cursor.getRecord().getLong(0));
                            Assert.assertFalse(sql, cursor.hasNext());
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                    Assert.assertEquals(sql, 0, polls.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchFillAndLatestOnResumeAfterInputWaits() throws Exception {
        // the test stages its WAL waits, which waits for asynchronous reads would precede
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE pts AS (SELECT x, (x * 2_000_000)::timestamp ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[][] cases = {
                    // the winners of x % 2 are x = 5 and x = 6
                    {"SELECT sum(v) FROM ((SELECT x % 2 k, x v, ts FROM pts WHERE x = 1 OR wait_wal_table('foo')) timestamp(ts)) LATEST ON ts PARTITION BY k", "11"},
                    // eleven one-second buckets, each odd second repeating the even one before it: 1, 1, 2, 2, ..., 5, 5, 6
                    {"SELECT sum(s) FROM (SELECT ts, sum(x) s FROM pts WHERE x = 1 OR wait_wal_table('foo') SAMPLE BY 1s FILL(PREV))", "36"},
                    {"SELECT sum(s) FROM (SELECT ts, sum(x) s FROM pts WHERE x = 1 OR wait_wal_table('foo') SAMPLE BY 1s FILL(NULL))", "21"},
                    {"SELECT sum(s) FROM (SELECT ts, sum(x) s FROM pts WHERE x = 1 OR wait_wal_table('foo') SAMPLE BY 1s FILL(5))", "46"}
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] c : cases) {
                    final String sql = c[0];
                    execute("INSERT INTO foo VALUES (0)");
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(sql, QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull(sql, wait.get());
                            drainWalQueue();
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(sql, c[1], String.valueOf(cursor.getRecord().getLong(0)));
                            Assert.assertFalse(sql, cursor.hasNext());
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBatchSampleBySuspendsInsideAggregateArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE samples (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO samples VALUES (0, -3), (1000000, -5)");
            final AtomicInteger polls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    polls.incrementAndGet();
                    drainWalQueue();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                // sum repeats the call the wait interrupts, which the bucketed aggregation resumes, so the query suspends
                try (RecordCursorFactory factory = select("SELECT sum(abs(CASE WHEN wait_wal_table('foo') THEN v ELSE 0L END)) "
                        + "FROM samples SAMPLE BY 1s ALIGN TO FIRST OBSERVATION", context)) {
                    for (int i = 0; i < 2; i++) {
                        execute("INSERT INTO foo VALUES (0)");
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> wait = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                Assert.assertNotNull(wait.get());
                                drainWalQueue();
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(3, cursor.getRecord().getLong(0));
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(5, cursor.getRecord().getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            } finally {
                                TaskWait.enter(previous);
                            }
                        }
                    }
                }
                Assert.assertEquals(0, polls.get());
            }
        });
    }

    @Test
    public void testBatchCancellationAfterWalWake() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            final FiberCancellationSignal cancellation = new FiberCancellationSignal();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT wait_wal_table('foo')", context); RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(wait::set);
                    final FiberCancellationSignal old = SuspensionScope.getSupplementalCancellationSignal();
                    final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
                    try {
                        SuspensionScope.enterSupplementalCancellationSignal(cancellation, cancellation.getGeneration());
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        wait.get().arm(() -> {
                        });
                        drainWalQueue();
                        cancellation.cancel();
                        Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
                    } finally {
                        SuspensionScope.enterSupplementalCancellationSignal(old, generation);
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test
    public void testBatchFirstSkipsWalWaitOnLaterRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo")).setSuspended(ErrorTag.NONE, "test");
            final String sql = "SELECT first(CASE WHEN x=1 OR wait_wal_table('foo') THEN x ELSE 0L END) FROM long_sequence(3)";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchGroupingSetsKeepAggregateAndRandomPosition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String sql = "SELECT x, sum(rnd_long()%97L), sum(CASE WHEN x=1 OR wait_wal_table('foo') THEN rnd_long()%97L ELSE 0L END) "
                    + "FROM long_sequence(3) GROUP BY GROUPING SETS ((x),()) ORDER BY x";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context)) {
                    final long[] expected = new long[12];
                    context.setRandom(new Rnd(1, 2));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int row = 0; row < 4; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            for (int col = 0; col < 3; col++) {
                                expected[row * 3 + col] = cursor.getRecord().getLong(col);
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    execute("INSERT INTO foo VALUES (0)");
                    context.setRandom(new Rnd(1, 2));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        final TaskWait.Sink previous = TaskWait.enter(wait::set);
                        try {
                            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull(wait.get());
                            drainWalQueue();
                            for (int row = 0; row < 4; row++) {
                                Assert.assertTrue(cursor.hasNext());
                                for (int col = 0; col < 3; col++) {
                                    Assert.assertEquals(expected[row * 3 + col], cursor.getRecord().getLong(col));
                                }
                            }
                            Assert.assertFalse(cursor.hasNext());
                        } finally {
                            TaskWait.enter(previous);
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchWindowResumesAtFunctionPassAndRow() throws Exception {
        // the test stages its WAL waits, which waits for asynchronous reads would precede
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x, x%2 k, cast(x as timestamp) ts FROM long_sequence(6)) TIMESTAMP(ts)");
            final String argument = "CASE WHEN x!=3 OR (rnd_long(1,10000,0)!=0 AND wait_wal_table('foo')) THEN rnd_long(1,997,0) ELSE 0L END";
            final String decimal = "cast(" + argument + " as decimal(30,0))";
            final String rows = " OVER (PARTITION BY x/3 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
            final String range = " OVER (PARTITION BY x/3 ORDER BY ts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)";
            final String[] queries = {
                    "SELECT x, row_number() OVER (), max(" + argument + ") OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (ORDER BY x DESC), max(" + argument + ") OVER (ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), cast(sum(" + decimal + ")" + rows + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(avg(" + decimal + ")" + range + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(avg(" + decimal + ", 2)" + range + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(sum(cast(" + argument + " as decimal(50,0)))" + range + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument + ") IGNORE NULLS" + rows + " FROM seq",
                    "SELECT x, row_number() OVER (), cast(first_value(" + decimal + ") IGNORE NULLS" + range + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(nth_value(" + decimal + ", 1) OVER (PARTITION BY x/3 ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as long) FROM seq",
                    "SELECT x, row_number() OVER (), nth_value(" + argument + ", 3) OVER (PARTITION BY (x-1)/3 ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument + ") OVER (PARTITION BY x/3 ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), cast(min(" + decimal + ")" + range + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(max(" + decimal + ")" + rows + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument + ")" + rows + " FROM seq",
                    "SELECT x, row_number() OVER (), last_value(" + argument + ") IGNORE NULLS" + range + " FROM seq",
                    "SELECT x, row_number() OVER (), cast(nth_value(" + decimal + ", 2)" + rows + " as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(sum(" + argument + ") OVER (PARTITION BY k ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) as long) FROM seq",
                    "SELECT x, row_number() OVER (), lag(rnd_long(1,997,0), 1, " + argument + ") OVER (PARTITION BY x/3 ORDER BY ts) FROM seq",
                    "SELECT x, row_number() OVER (ORDER BY x DESC), lead(" + argument + ", 1, rnd_long(1,997,0)) OVER (PARTITION BY (x-1)/3 ORDER BY x) FROM seq",
                    "SELECT x, row_number() OVER (), cast(corr(rnd_long(1,997,0), " + argument + ") OVER (PARTITION BY x/3 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)*9999 as long) FROM seq",
                    "SELECT x, row_number() OVER (), cast(stddev_pop(" + argument + ") OVER (PARTITION BY x/3 ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as long) FROM seq",
                    "SELECT x, count(rnd_long(1,997,2)) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW), "
                            + "count(" + argument + ") OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), count(" + argument + ") OVER (PARTITION BY x/3 ORDER BY ts RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument + ") OVER (PARTITION BY x/3) FROM seq",
                    "SELECT x, row_number() OVER (), last_value(" + argument + ") OVER (PARTITION BY (x-1)/3) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument + ") IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), last_value(" + argument + ") IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), nth_value(" + argument + ", 3) OVER (PARTITION BY (x-1)/3) FROM seq",
                    "SELECT x, row_number() OVER (), nth_value(" + argument + ", 3) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), last_value(" + argument + ") OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (), first_value(" + argument.replace("x!=3", "x!=6") + ") OVER (ORDER BY x DESC) FROM seq",
                    "SELECT x, row_number() OVER (), percentile_disc(" + argument + ", 0.5) OVER (PARTITION BY k) FROM seq",
                    "SELECT x, row_number() OVER (), dense_rank() OVER (PARTITION BY CASE WHEN x!=3 OR wait_wal_table('foo') THEN k ELSE 0L END ORDER BY x) FROM seq",
                    "SELECT x, row_number() OVER (), cast(avg(" + argument + ") OVER (PARTITION BY k) as long) FROM seq",
                    "SELECT x, row_number() OVER (ORDER BY x DESC), min(" + argument + ") OVER (PARTITION BY k ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM seq",
                    "SELECT x, row_number() OVER (ORDER BY x DESC), max(" + argument + ") OVER (PARTITION BY k) FROM seq",
                    "SELECT x, row_number() OVER (), max(rnd_long(1,997,0)) OVER (PARTITION BY CASE WHEN x!=3 OR wait_wal_table('foo') THEN k ELSE 0L END) FROM seq",
                    "SELECT x, row_number() OVER (), max(CASE WHEN x=3 THEN null::long ELSE rnd_long(1,997,0) END) "
                            + "OVER (PARTITION BY CASE WHEN x!=3 OR wait_wal_table('foo') THEN k ELSE 0L END) FROM seq"
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql, context)) {
                        final long[] expected = new long[18];
                        context.setRandom(new Rnd(1, 2));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int i = 0; i < expected.length; i += 3) {
                                Assert.assertTrue(sql, cursor.hasNext());
                                for (int col = 0; col < 3; col++) {
                                    expected[i + col] = cursor.getRecord().getLong(col);
                                }
                            }
                            Assert.assertFalse(sql, cursor.hasNext());
                        }
                        final long nextRandom = context.getRandom().nextLong();
                        execute("INSERT INTO foo VALUES (0)");
                        context.setRandom(new Rnd(1, 2));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> wait = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                for (int i = 0; i < expected.length; i += 3) {
                                    assertHasNextAfterWait(sql, cursor, wait);
                                    for (int col = 0; col < 3; col++) {
                                        Assert.assertEquals(sql, expected[i + col], cursor.getRecord().getLong(col));
                                    }
                                }
                                Assert.assertNotNull(sql, wait.get());
                                Assert.assertFalse(sql, cursor.hasNext());
                                Assert.assertEquals(sql, nextRandom, context.getRandom().nextLong());
                            } finally {
                                TaskWait.enter(previous);
                            }
                        }
                    }
                }
                execute("INSERT INTO foo VALUES (0)");
                final TaskWait.Sink previous = TaskWait.enter(wait -> Assert.fail("streamed window read past LIMIT"));
                try (RecordCursorFactory factory = select(queries[0] + " LIMIT 2", context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    TaskWait.enter(previous);
                }
                final String first = "SELECT first_value(CASE WHEN x<=2 OR wait_wal_table('foo') THEN x ELSE 0L END) "
                        + "OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM seq";
                // the window computes the argument of every row, so it may wait for rows that first_value() does not need
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink old = TaskWait.enter(wait::set);
                try (RecordCursorFactory factory = select(first, context); RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < 6; i++) {
                        assertHasNextAfterWait(first, cursor, wait);
                        Assert.assertEquals(1 + i % 2, cursor.getRecord().getLong(0));
                    }
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    TaskWait.enter(old);
                }
            }
        });
    }

    @Test
    public void testBatchWindowDecimalRangeReadsArgumentOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq AS (SELECT x, cast(x as timestamp) ts FROM long_sequence(6)) TIMESTAMP(ts)");
            final String sample = "2*rnd_long(1,997,0)";
            final long[] values = new long[6];
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setRandom(new Rnd(1, 2));
                try (RecordCursorFactory factory = select("SELECT " + sample + " FROM seq", context); RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < values.length; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        values[i] = cursor.getRecord().getLong(0);
                    }
                }
                context.setRandom(new Rnd(1, 2));
                final String sql = "SELECT cast(avg(cast(" + sample + " as decimal(30,0))) "
                        + "OVER (PARTITION BY x%2 ORDER BY ts RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) as long) FROM seq";
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < values.length; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(i < 2 ? values[i] : (values[i - 2] + values[i]) / 2, cursor.getRecord().getLong(0));
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchWindowCancellationAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String argument = "CASE WHEN x!=3 OR wait_wal_table('foo') THEN x ELSE 0L END";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String expression : new String[]{
                        "max(" + argument + ") OVER (ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
                        "lead(" + argument + ", 1, 6L) OVER (ORDER BY x)"
                }) {
                    execute("INSERT INTO foo VALUES (0)");
                    final String sql = "SELECT " + expression + " FROM long_sequence(6)";
                    try (RecordCursorFactory factory = select(sql, context)) {
                        final FiberCancellationSignal cancellation = new FiberCancellationSignal();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> wait = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            final FiberCancellationSignal old = SuspensionScope.getSupplementalCancellationSignal();
                            final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
                            try {
                                SuspensionScope.enterSupplementalCancellationSignal(cancellation, cancellation.getGeneration());
                                Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                wait.get().arm(() -> {
                                });
                                cancellation.cancel();
                                Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
                            } finally {
                                SuspensionScope.enterSupplementalCancellationSignal(old, generation);
                                TaskWait.enter(previous);
                            }
                        }
                        drainWalQueue();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (long value : new long[]{2, 3, 4, 5, 6, 6}) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(value, cursor.getRecord().getLong(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchCursorPredicateCancellationAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String predicate : new String[]{
                        "x = (SELECT 2L FROM long_sequence(1) WHERE wait_wal_table('foo'))",
                        "x::timestamp BETWEEN (SELECT 2L::timestamp FROM long_sequence(1) WHERE wait_wal_table('foo')) AND 2L::timestamp"
                }) {
                    execute("INSERT INTO foo VALUES (0)");
                    try (RecordCursorFactory factory = select("SELECT x FROM long_sequence(3) WHERE x=1 OR " + predicate, context)) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> wait = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            final FiberCancellationSignal cancellation = new FiberCancellationSignal();
                            final FiberCancellationSignal old = SuspensionScope.getSupplementalCancellationSignal();
                            final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
                            try {
                                SuspensionScope.enterSupplementalCancellationSignal(cancellation, cancellation.getGeneration());
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1, cursor.getRecord().getLong(0));
                                Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                wait.get().arm(() -> {
                                });
                                drainWalQueue();
                                cancellation.cancel();
                                Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
                            } finally {
                                SuspensionScope.enterSupplementalCancellationSignal(old, generation);
                                TaskWait.enter(previous);
                            }
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchTimestampScalarWaitsOnDemand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            final String sql = "SELECT x FROM long_sequence(3) WHERE x=1 OR cast(x as timestamp)=(SELECT cast(2L as timestamp) FROM long_sequence(1) WHERE wait_wal_table('foo'))";
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    Assert.fail("timestamp scalar waited while opening the cursor");
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(wait::set);
                    try {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getLong(0));
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        Assert.assertNotNull(wait.get());
                        drainWalQueue();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchResumeAtSuccessiveScalarWaits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE bar (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            final String sql = "SELECT x FROM long_sequence(3) WHERE x=1 OR ((SELECT wait_wal_table('foo')) AND x = (SELECT CASE WHEN wait_wal_table('bar', 1L) THEN 2L ELSE 0L END))";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(wait::set);
                    try {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1L, cursor.getRecord().getLong(0));
                        Assert.assertNull(wait.get());
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        final TaskWait first = wait.getAndSet(null);
                        Assert.assertNotNull(first);
                        drainWalQueue();
                        Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                        Assert.assertNotNull(wait.get());
                        Assert.assertNotSame(first, wait.get());
                        execute("INSERT INTO bar VALUES (0)");
                        drainWalQueue();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testActionBeforeWalWaitRunsOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wal_events (ts timestamp) timestamp(ts) partition by day wal");
            final String query = "select x from long_sequence(2) where x=1 or "
                    + "(txid_current()>0 and wait_wal_table('wal_events') and pg_catalog.txid_current()>0)";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(query, context)) {
                    for (boolean abandon : new boolean[]{true, false}) {
                        execute("insert into wal_events values (1)");
                        final long before = TxIDCurrentFunctionFactory.getTxID();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final AtomicReference<TaskWait> wait = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1, cursor.getRecord().getLong(0));
                                for (int poll = 0; poll < 2; poll++) {
                                    Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                                    Assert.assertNotNull(wait.getAndSet(null));
                                    Assert.assertEquals(before + 1, TxIDCurrentFunctionFactory.getTxID());
                                }
                                if (!abandon) {
                                    drainWalQueue();
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(2, cursor.getRecord().getLong(0));
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            } finally {
                                TaskWait.enter(previous);
                            }
                        }
                        drainWalQueue();
                        Assert.assertEquals(abandon ? before + 1 : before + 2, TxIDCurrentFunctionFactory.getTxID());
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBatchResumeKeepsVolatileOperandsAndProjectedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String sql = "SELECT rnd_long(), CASE WHEN rnd_long() != 0 AND wait_wal_table('foo') THEN rnd_long() ELSE 0L END FROM long_sequence(2)";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String query : new String[]{
                        sql,
                        "SELECT rnd_long(), (rnd_long() != 0 AND wait_wal_table('foo'))::long + rnd_long() FROM long_sequence(2)"
                }) {
                    final long[] expected = new long[4];
                    try (RecordCursorFactory factory = select(query, context)) {
                        context.setRandom(new Rnd(1, 2));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int i = 0; i < 2; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                expected[i * 2] = cursor.getRecord().getLong(0);
                                expected[i * 2 + 1] = cursor.getRecord().getLong(1);
                            }
                        }
                        execute("INSERT INTO foo VALUES (0)");
                        context.setRandom(new Rnd(1, 2));
                        final AtomicReference<TaskWait> wait = new AtomicReference<>();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final TaskWait.Sink previous = TaskWait.enter(wait::set);
                            try {
                                Assert.assertSame(QueryPendingException.INSTANCE, Assert.assertThrows(QueryPendingException.class, cursor::hasNext));
                            } finally {
                                TaskWait.enter(previous);
                            }
                            Assert.assertNotNull(wait.get());
                            drainWalQueue();
                            for (int i = 0; i < 2; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(expected[i * 2], cursor.getRecord().getLong(0));
                                Assert.assertEquals(expected[i * 2 + 1], cursor.getRecord().getLong(1));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBatchLimitStopsBeforeNextWalWait() throws Exception {
        // the test counts the waits, to which waits for asynchronous reads would add
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(4097))");
            final AtomicInteger waits = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    waits.incrementAndGet();
                    drainWalQueue();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String source : new String[]{"long_sequence(4097)", "seq"}) {
                    execute("INSERT INTO foo VALUES (0)");
                    final int before = waits.get();
                    final String sql = "SELECT x FROM " + source + " WHERE x % 3 = 0 OR (x = 4096 AND wait_wal_table('foo'))";
                    try (RecordCursorFactory factory = select(sql + " LIMIT 1365", context)) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3, cursor.getRecord().getLong(0));
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            for (int expected = 3; expected <= 4095; expected += 3) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    Assert.assertEquals(source, before, waits.get());
                    try (RecordCursorFactory factory = select(sql + " LIMIT 1365, 1366", context); RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(4096, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(source, before + 1, waits.get());
                }
            }
        });
    }

    @Test
    public void testBatchLimitSkipsWalWaitInScalarScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(2))");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo")).setSuspended(ErrorTag.NONE, "test");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                final String sql = "SELECT x FROM seq WHERE x=1 OR x=(SELECT 2L FROM seq WHERE wait_wal_table('foo'))";
                try (RecordCursorFactory factory = select(sql + " LIMIT 1", context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    final CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("table is suspended"));
                }
            }
        });
    }

    @Test
    public void testBatchScalarWalSubqueryAuthorizationAndCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String sql = "SELECT x FROM long_sequence(2) WHERE x=1 OR x=(SELECT CASE WHEN wait_wal_table('foo') THEN x ELSE 0L END FROM long_sequence(2))";
            final AllowAllSecurityContext restricted = new AllowAllSecurityContext() {
                @Override
                public boolean isWalTableVisible(TableToken token) {
                    return !token.getTableName().contentEquals("foo");
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(restricted)) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql + " LIMIT 1", context)) {
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> factory.getCursor(context).close());
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("does not exist"));
                }
            }
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    final CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("scalar sub-query returned more than one row"));
                    Assert.assertEquals(sql.indexOf("SELECT CASE"), e.getPosition());
                }
            }
        });
    }

    @Test
    public void testBatchScalarSubqueryWaitIsBoundAtOpenAndReadOnDemand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger waits = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    waits.incrementAndGet();
                    drainWalQueue();
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String right : new String[]{
                        "x = (SELECT CASE WHEN wait_wal_table('foo') THEN 2L ELSE 0L END)",
                        "(SELECT wait_wal_table('foo'))"
                }) {
                    drainWalQueue();
                    final int before = waits.get();
                    final String select = "SELECT x FROM long_sequence(2) WHERE x = 1 OR " + right;
                    try (RecordCursorFactory factory = select(select, context)) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            execute("INSERT INTO foo VALUES (0)");
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(before, waits.get());
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(before, waits.get());
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(before + 1, waits.get());
                    }
                    execute("INSERT INTO foo VALUES (1)");
                    try (RecordCursorFactory factory = select(select + " LIMIT 1", context); RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(before + 1, waits.get());
                }
            }
        });
    }

    @Test
    public void testCancellationDuringWalApply() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                    drainWalQueue();
                    cancel();
                }
            };
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                            .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = select("SELECT wait_wal_table('foo')", context);
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                    Assert.assertTrue(cursor.hasNext());
                    cursor.getRecord().getBool(0);
                });
                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
            }
        });
    }

    @Test
    public void testNonWalUpdateRejectsLiveWalProgress() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE update_tab (v LONG)");
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab')";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    @Test
    public void testNonWalUpdateWithSeqTxnRejectsLiveWalProgress() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE update_tab (v LONG)");
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab', 1L)";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    @Test
    public void testWaitFunctionDoesNotDisableParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v LONG)");
            // the JIT compiles v > 0 and the Java filter re-checks wait_wal_table() on the rows it keeps
            final Class<?> parallelFilter = JitUtil.isJitSupported() ? AsyncJitFilteredRecordCursorFactory.class : AsyncFilteredRecordCursorFactory.class;
            // Batch ExplainNode reports workers = drivers - 1 (excluding the query thread), so 4 workers need 5 planned drivers.
            engine.getBatchTestHooks().setPlannedDrivers(5);
            try (SqlExecutionContextImpl context = planContext()) {
                for (String call : new String[]{"wait_wal_table('notwal')", "wait_wal_table('notwal', 1L)"}) {
                    try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE " + call, context)) {
                        if (context.getQueryEngine() == QueryEngine.BATCH) {
                            // The gate runs in the parallel segment above the 4-worker scan.
                            Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Filter", 4, true));
                            Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Table Scan", 4, false));
                        } else {
                            Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                            Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                            Assert.assertTrue(factory.supportsPageFrameCursor());
                        }
                    }
                    try (RecordCursorFactory factory = select("SELECT * FROM notwal WHERE " + call + " AND v > 0", context)) {
                        if (context.getQueryEngine() == QueryEngine.BATCH) {
                            // Top-level SELECT * evaluates waiting predicates at consumer demand above Gather while keeping Table Scan parallel.
                            Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Filter", 1, true));
                            Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Table Scan", 4, false));
                        } else {
                            Assert.assertTrue(containsFactory(factory, parallelFilter));
                            Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                        }
                    }
                    if (context.getQueryEngine() == QueryEngine.BATCH) {
                        // When an aggregate consumes every row, the waiting filter runs inside the parallel 4-worker scan.
                        try (RecordCursorFactory factory = select("SELECT count() FROM notwal WHERE " + call + " AND v > 0", context)) {
                            Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Table Scan", 4, true));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testTwoArgWaitInCompoundBoundaryDoesNotBlockWhenUnreached() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wal_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_tab VALUES (1, '2026-01-01T00:00:00.000000Z')");
            // Leave WAL unapplied so writerTxn (0) < seqTxn (1).

            execute("CREATE TABLE empty_wal_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE s (x INT)");
            execute("INSERT INTO s VALUES (0)");
            execute("CREATE TABLE s_match (x INT)");
            execute("INSERT INTO s_match VALUES (1)");
            execute("CREATE TABLE empty_s (x INT)");
            execute("CREATE TABLE sb (b BOOLEAN)");
            execute("INSERT INTO sb VALUES (false)");
            execute("CREATE TABLE empty_sb (b BOOLEAN)");

            final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                    engine,
                    new DefaultSqlExecutionCircuitBreakerConfiguration()
            ) {
                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            }) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try {
                    breaker.setTimeout(1_000);

                    // Unreached CASE branches: literal, NULL, real unapplied 1L, and bind variable.
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', NULL::LONG) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 1L) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    bindVariableService.clear();
                    bindVariableService.setLong(0, 999_999L);
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', $1) ELSE false END w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    // Empty table and LIMIT 0 (even on a matching row).
                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM empty_s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 999_999L) ELSE false END w FROM s_match LIMIT 0")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    // SWITCH, short-circuit AND/OR (SELECT and WHERE), equality, and COALESCE.
                    breaker.resetTimer();
                    assertQuery("SELECT SWITCH(x, 1, wait_wal_table('wal_tab', 999_999L), false) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) AND wait_wal_table('wal_tab', 999_999L) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT x FROM s WHERE x = 1 AND wait_wal_table('wal_tab', 999_999L)")
                            .noLeakCheck()
                            .returns("x\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 0) OR wait_wal_table('wal_tab', 999_999L) w FROM s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\ntrue\n");

                    breaker.resetTimer();
                    assertQuery("SELECT x FROM s WHERE x = 0 OR wait_wal_table('wal_tab', 999_999L)")
                            .noLeakCheck()
                            .returns("x\n0\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) = wait_wal_table('wal_tab', 999_999L) w FROM empty_s")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT (x = 1) = wait_wal_table('wal_tab', 999_999L) w FROM s LIMIT 0")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT coalesce(wait_wal_table('wal_tab', 999_999L), b) w FROM empty_sb")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\n");

                    breaker.resetTimer();
                    assertQuery("SELECT coalesce(b, wait_wal_table('wal_tab', 999_999L)) w FROM sb")
                            .noLeakCheck()
                            .expectSize()
                            .returns("w\nfalse\n");

                    // Practical triggers: guarded wal_tables() check and empty WAL table filter.
                    bindVariableService.clear();
                    bindVariableService.setLong(0, 999_999L);
                    breaker.resetTimer();
                    assertQuery(
                            "SELECT CASE WHEN sequencerTxn >= $1 THEN wait_wal_table('wal_tab', $1) ELSE false END w " +
                                    "FROM wal_tables() WHERE name = 'wal_tab'"
                    ).noLeakCheck().noRandomAccess().returns("w\nfalse\n");

                    breaker.resetTimer();
                    assertQuery("SELECT v FROM empty_wal_tab WHERE wait_wal_table('empty_wal_tab', $1) AND v > 0")
                            .noLeakCheck()
                            .returns("v\n");

                    // Positive control: when a row actually reaches the wait branch with writerTxn < seqTxn,
                    // the wait engages and trips the timeout breaker.
                    breaker.setTimeout(150);
                    breaker.resetTimer();
                    try (RecordCursorFactory factory = select(
                            "SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', 1L) ELSE false END w FROM s_match"
                    )) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            cursor.getRecord().getBool(0);
                            Assert.fail("expected timeout when wait branch is reached");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected timeout interruption: " + e.getMessage(), e.isInterruption());
                        }
                    }

                    // Once WAL applies txn 1, reusing one compiled factory across new rows and
                    // re-bound $1 values evaluates the wait only when a row reaches the branch.
                    drainWalQueue();
                    breaker.setTimeout(1_000);
                    try (RecordCursorFactory factory = select(
                            "SELECT CASE WHEN x = 1 THEN wait_wal_table('wal_tab', $1) ELSE false END w FROM s"
                    )) {
                        bindVariableService.clear();
                        bindVariableService.setLong(0, 999_999L);
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(cursor.getRecord().getBool(0));
                            Assert.assertFalse(cursor.hasNext());
                        }

                        execute("INSERT INTO s VALUES (1)");
                        bindVariableService.setLong(0, 1L);
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(cursor.getRecord().getBool(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(cursor.getRecord().getBool(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                }
            }
        });
    }

    @Test
    public void testWaitFunctionDoesNotDisableParallelGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v LONG)");
            // Batch ExplainNode reports workers = drivers - 1 (excluding the query thread), so 4 workers need 5 planned drivers.
            engine.getBatchTestHooks().setPlannedDrivers(5);
            try (SqlExecutionContextImpl context = planContext();
                 RecordCursorFactory factory = select("SELECT first(wait_wal_table('notwal')) FROM notwal", context)) {
                if (context.getQueryEngine() == QueryEngine.BATCH) {
                    // EndpointLimit pushes Limit(1) below Group By for unkeyed first(), keeping Table Scan parallel without a 2-phase Partial Group By.
                    Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Group By", 1, false));
                    Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Limit", 1, false));
                    Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Table Scan", 4, false));
                } else {
                    Assert.assertTrue(containsFactory(factory, AsyncGroupByNotKeyedRecordCursorFactory.class)
                            || containsFactory(factory, AsyncGroupByRecordCursorFactory.class));
                }
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testWaitFunctionInScalarSubQueryDoesNotDisableParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal (v INT)");
            execute("insert into notwal values(0),(1),(2)");
            // Batch ExplainNode reports workers = drivers - 1 (excluding the query thread), so 4 workers need 5 planned drivers.
            engine.getBatchTestHooks().setPlannedDrivers(5);
            try (
                    SqlExecutionContextImpl context = planContext();
                    RecordCursorFactory factory = select("""
                            SELECT *
                            FROM notwal
                            WHERE v = (
                                SELECT CASE
                                    WHEN wait_wal_table('notwal') THEN 1
                                    ELSE 0
                                END
                            )
                            """, context)
            ) {
                if (context.getQueryEngine() == QueryEngine.BATCH) {
                    // Top-level SELECT * keeps the waiting scalar-subquery filter at consumer demand above Gather while Table Scan stays parallel.
                    Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Filter", 1, true));
                    Assert.assertTrue(describeBatchPlan(factory), hasBatchOperation(factory, "Table Scan", 4, false));
                    // When an aggregate consumes all rows, the waiting scalar-subquery filter pushes into the parallel 4-worker scan.
                    try (RecordCursorFactory aggFactory = select("""
                            SELECT count()
                            FROM notwal
                            WHERE v = (
                                SELECT CASE
                                    WHEN wait_wal_table('notwal') THEN 1
                                    ELSE 0
                                END
                            )
                            """, context)) {
                        Assert.assertTrue(describeBatchPlan(aggFactory), hasBatchOperation(aggFactory, "Table Scan", 4, true));
                    }
                } else {
                    Assert.assertTrue(containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    Assert.assertFalse(containsFactory(factory, FilteredRecordCursorFactory.class));
                }
                try (RecordCursor result = factory.getCursor(context)) {
                    Assert.assertTrue(result.hasNext());
                    Assert.assertEquals(1, result.getRecord().getInt(0));
                    Assert.assertFalse(result.hasNext());
                }
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testNonExistentTable() throws Exception {
        // verifyTableName throws during init() for a table that was never created.
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("select wait_wal_table('does_not_exist')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected CairoException");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage(), e.getMessage().contains("does not exist"));
                }
            }
        });
    }

    @Test
    public void testNonWalTableReturnsTrueImmediately() throws Exception {
        // On a non-WAL table init() leaves seqTxnTracker null, so getBool returns true
        // without ever parking.
        assertMemoryLeak(() -> {
            execute("create table notwal (v long)");
            try (RecordCursorFactory factory = select("select wait_wal_table('notwal')")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getBool(0));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testNullCharTableName() throws Exception {
        assertMemoryLeak(() -> assertException("select wait_wal_table(null::char)", 26, "table name cannot be NULL"));
    }

    @Test
    public void testNullTableNameOneArg() throws Exception {
        assertMemoryLeak(() -> {
            try {
                select("select wait_wal_table(null::string)").close();
                Assert.fail("expected SqlException");
            } catch (SqlException e) {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("table name cannot be NULL"));
            }
        });
    }

    @Test
    public void testNullTableNameTwoArg() throws Exception {
        assertMemoryLeak(() -> {
            try {
                select("select wait_wal_table(null::string, 1)").close();
                Assert.fail("expected SqlException");
            } catch (SqlException e) {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("table name cannot be NULL"));
            }
        });
    }

    @Test
    public void testSeqTxnAsColumnReferenceIsRejected() throws Exception {
        // A plain column reference is neither a constant nor a runtime constant. Overload resolution
        // admits it (the seq_txn slot is declared non-constant), so the factory's own guard rejects it
        // at compile time.
        assertMemoryLeak(() -> {
            execute("create table x (v long)");
            assertQuery("select wait_wal_table('x', v) from x")
                    .noLeakCheck()
                    .failsWith("seq_txn argument must be a constant or runtime constant");
        });
    }

    @Test
    public void testSeqTxnAsRuntimeConstantBindVariable() throws Exception {
        // $1 is a runtime constant (LONG bind variable), not a compile-time constant. Before the
        // seq_txn slot was declared non-constant, overload resolution rejected it as an unknown
        // signature; it must now reach newInstance() and pass the constant-or-runtime-constant guard.
        // A non-WAL table leaves seqTxnTracker null, so the function returns immediately and the wait
        // can never park -- the test verifies acceptance of the bind variable, not the wait mechanics.
        assertMemoryLeak(() -> {
            execute("create table notwal (v long)");
            bindVariableService.setLong(0, 42);
            assertQuery("select wait_wal_table('notwal', $1) waited")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            waited
                            true
                            """);
        });
    }

    @Test
    public void testSeqTxnFromSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE notwal AS (SELECT x v FROM long_sequence(1_000))");
            execute("CREATE TABLE t2 (k INT, y INT)");
            execute("INSERT INTO t2 VALUES (1, 300), (2, 100)");
            assertQuery("SELECT count() FROM notwal WHERE wait_wal_table('notwal', CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 1 ELSE 2 END) AND v > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withBatchPlanContaining("filter: wait_wal_table('notwal', case((subquery #1), 1, 2)) AND v > 0")
                    .withPlanContaining("Async JIT Filter", "[state-shared]")
                    .returns("""
                            count
                            1000
                            """);
            assertQuery("SELECT wait_wal_table('notwal', CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 1 ELSE 2 END) w, count() FROM notwal GROUP BY w")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlanContaining("Group By", "keys: [wait_wal_table('notwal', case((subquery #1), 1, 2)) AS w]")
                    .withPlanContaining("Async Group By", "[state-shared]")
                    .returns("""
                            w\tcount
                            true\t1000
                            """);
        });
    }

    @Test
    public void testSkippedWaitInRuntimeConstantSubtree() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO foo VALUES (0)");
            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("foo")).setSuspended(ErrorTag.NONE, "test");
            final String sql = """
                    SELECT CASE WHEN x < 0 THEN NOT wait_wal_table('foo') ELSE true END,
                           x > 0 OR (wait_wal_table('foo', 10) AND wait_wal_table('foo'))
                    FROM long_sequence(1)
                    """;
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                // legacy folds a subtree fixed for the execution as the cursor opens, whether or not a row reads its wait
                context.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select(sql, context)) {
                    try (RecordCursor _ = factory.getCursor(context)) {
                        Assert.fail("legacy must evaluate the wait as the cursor opens");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "table is suspended [tableName=foo]");
                    }
                }
                // the batch engine waits only where a row reads the wait
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.getRecord().getBool(0));
                    Assert.assertTrue(cursor.getRecord().getBool(1));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testWalUpdateRejectsLiveWalProgress() throws Exception {
        // Leak-checked like its two non-WAL siblings: this is the variant that reaches furthest
        // into generateUpdate, so it is the one that exercises the recordCursorFactory.close()
        // on the rejection path.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE update_tab (ts TIMESTAMP, v LONG)
                    TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            final String sql = "UPDATE update_tab SET v = v + 1 WHERE wait_wal_table('update_tab')";
            assertException(
                    sql,
                    sql.indexOf("wait_wal_table"),
                    "UPDATE cannot require live WAL progress"
            );
        });
    }

    @Test(timeout = 30_000)
    public void testWithSeqTxnIsStableWithinExecutionAndAllowsParallelGroupBy() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("parallel-wait-seqtxn", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (local, compiler, context) -> {
            local.execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            local.execute("INSERT INTO foo VALUES (1)", context);
            TestUtils.drainWalQueue(local);
            final long seqTxn = local.getTableSequencerAPI().getTxnTracker(local.verifyTableName("foo")).getSeqTxn();

            final ObjList<Function> args = new ObjList<>(2);
            args.add(StrConstant.fromValue("foo"));
            args.add(LongConstant.newInstance(seqTxn));
            final IntList positions = new IntList(2);
            positions.add(0);
            positions.add(6);
            try (Function fn = new WaitWalTableFunctionFactory().newInstance(0, args, positions, local.getConfiguration(), context)) {
                Assert.assertTrue(fn.isNonDeterministic());
                Assert.assertTrue(fn.isStableWithinExecution());
            }

            local.execute("""
                    CREATE TABLE seq AS (
                        SELECT (x % 4)::INT k, x n, timestamp_sequence(0, 3_600_000_000L) ts
                        FROM long_sequence(512)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final String gatedSql = "SELECT k, count() c, sum(n) s FROM seq WHERE wait_wal_table('foo', " + seqTxn + ") GROUP BY k ORDER BY k";
            final String filteredSql = "SELECT k, count() c, sum(n) s FROM seq WHERE n > 0 AND wait_wal_table('foo', " + seqTxn + ") GROUP BY k ORDER BY k";
            final String expected = """
                    k\tc\ts
                    0\t128\t33024
                    1\t128\t32640
                    2\t128\t32768
                    3\t128\t32896
                    """;
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                context.setQueryEngine(mode);
                try (RecordCursorFactory factory = compiler.compile(gatedSql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    if (mode == QueryEngine.LEGACY) {
                        Assert.assertTrue(containsFactory(factory, RuntimeConstGateRecordCursorFactory.class));
                    }
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
                try (RecordCursorFactory factory = compiler.compile(filteredSql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    if (mode == QueryEngine.BATCH) {
                        Assert.assertTrue(hasBatchOperation(factory, "Partial Group By", 4, false));
                    }
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }

    private static void assertHasNextAfterWait(String sql, RecordCursor cursor, AtomicReference<TaskWait> wait) {
        try {
            Assert.assertTrue(sql, cursor.hasNext());
        } catch (QueryPendingException pending) {
            Assert.assertNotNull(sql, wait.get());
            drainWalQueue();
            Assert.assertTrue(sql, cursor.hasNext());
        }
    }

    private static String describeBatchPlan(RecordCursorFactory factory) {
        RecordCursorFactory f = factory;
        while (f != null && !(f instanceof BatchRecordCursorFactory)) {
            f = f.getBaseFactory();
        }
        if (!(f instanceof BatchRecordCursorFactory batch)) {
            return "not BatchRecordCursorFactory: " + (factory == null ? "null" : factory.getClass().getName());
        }
        final StringBuilder sb = new StringBuilder();
        describeExplainNode(batch.getExplainRoot(), sb);
        return sb.toString();
    }

    private static void describeExplainNode(ExplainNode plan, StringBuilder sb) {
        sb.append(plan.getOperation()).append("(w=").append(plan.getWorkers()).append(",pred=").append(plan.hasPredicate()).append(')');
        if (plan.getChildCount() > 0) {
            sb.append('[');
            for (int i = 0; i < plan.getChildCount(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                describeExplainNode(plan.getChild(i), sb);
            }
            sb.append(']');
        }
    }

    private static boolean hasBatchOperation(RecordCursorFactory factory, String operation, int workers, boolean predicate) {
        while (factory != null && !(factory instanceof BatchRecordCursorFactory)) {
            factory = factory.getBaseFactory();
        }
        return factory instanceof BatchRecordCursorFactory batch && hasBatchOperation(batch.getExplainRoot(), operation, workers, predicate);
    }

    private static boolean hasBatchOperation(ExplainNode plan, String operation, int workers, boolean predicate) {
        if (operation.equals(plan.getOperation()) && plan.getWorkers() == workers && plan.hasPredicate() == predicate) {
            return true;
        }
        for (int i = 0; i < plan.getChildCount(); i++) {
            if (hasBatchOperation(plan.getChild(i), operation, workers, predicate)) {
                return true;
            }
        }
        return false;
    }

    private static WaitWalFunction newWaitWalFunction(CharSequence tableName) throws SqlException {
        final ObjList<Function> args = new ObjList<>(1);
        args.add(StrConstant.fromValue(tableName));
        final IntList positions = new IntList(1);
        positions.add(0);
        return (WaitWalFunction) new WaitWalTableFunctionFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
    }

    private static SqlExecutionContextImpl planContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext());
        context.setQueryEngine(sqlExecutionContext.getQueryEngine());
        return context;
    }

    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }
}
