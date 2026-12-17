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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * A PostgreSQL client that reads a query through a portal in batches, as pgjdbc does with autocommit
 * off and a fetch size, sends an Execute message for each batch, and the PG wire re-arms the query's
 * circuit breaker at each one, so that the client's time between batches does not count toward the
 * query timeout. The parallel hash join and the fused GROUP BY over a hash join do their work in
 * whichever Execute reaches them: probe frames, continuation chunks and counts, and, when a parent
 * reads the operator first in a later Execute, the builds' rounds, the payload copy and the fused
 * GROUP BY's frames. Each call of their cursors that dispatches or checks their tasks moves the
 * start that the tasks measure the timeout from up to the breaker's latest arm first.
 * <p>
 * The tests stand in for the PG wire. The context's breaker is a NetworkSqlExecutionCircuitBreaker
 * on a clock that the test moves, which the workers' breakers and the owner's work-stealing breakers
 * share, and its resetTimer() stands for an Execute. A pause between two batches moves the clock by
 * twice the server's default query timeout once no task of the read is in flight: with a query
 * pool, the owner first waits for the tasks that the pool runs. Without one, nothing runs a published
 * task before the owner's next call. The clock goes back once a read closes, so that the sequences,
 * which take their open time from the Cairo clock, and the breaker agree again. Every read returns
 * the rows that the ordinary plan returns, read before the clock first moved, in order; a GROUP BY's
 * groups are those that plain arithmetic over the tables gives.
 * <p>
 * Tables: f holds 8,000 rows over 40 HOUR partitions, one probe frame each, with k = x % 100,
 * l = x % 41 and s = 's' || x % 13; fp holds the same rows, its first 39 partitions in Parquet; g
 * holds 20,000 rows in one probe frame, whose first task joins the frame's first 4,096 rows and
 * whose rest the consumer continues in chunks. d holds one row for each k, with l = k % 41, dh one
 * for each even k, d2 one for each l and ds one for each s. dr holds 1,000 rows over 10
 * partitions, one for each key from 0 to 999, and builds in rounds, with a payload copy; drr holds
 * 4,000 rows in one partition, 20 for each key from 0 to 199; dm holds 300 rows over 3 partitions,
 * with k = x % 100, w = x and s = 's' || x.
 */
public class AsyncHashJoinTimerRearmTest extends AbstractCairoTest {
    // What the clock that the test moves adds to the Cairo clock.
    private static final AtomicLong CLOCK_OFFSET = new AtomicLong();
    private static final MillisecondClock CLOCK = () -> testMicrosClock.getTicks() / 1_000 + CLOCK_OFFSET.get();
    private static final String FRAMES = "SELECT f.k, f.v, d.w FROM f JOIN d ON f.k = d.k";
    // The work that Portal counts: probe frames dispatched, continuation chunks, and rounds of the
    // builds, concurrent ones and payload copies included.
    private static final int WORK_CONTINUATIONS = 1;
    private static final int WORK_FRAMES = 0;
    private static final int WORK_ROUNDS = 2;
    private static final Log LOG = LogFactory.getLog(AsyncHashJoinTimerRearmTest.class);
    // The server's default query.timeout.
    private static final long QUERY_TIMEOUT_MILLIS = 60_000;
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        // Builds of 500 rows or more, and filtered builds over several frames whose filter the JIT
        // does not compile, build in rounds of partitions of 64 rows, and copy their payload whatever
        // the probe's size.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 500);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, 0);
        // A window of 32 frames, the reduce queue's capacity in tests, on every machine: the default
        // follows the CPU count, and the first window of the LIMIT that assertEveryPosition() reads
        // holds 16 frames, which a narrower window sends out uncapped.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 32);
        super.setUp();
        CLOCK_OFFSET.set(0);
        circuitBreakerConfiguration = newBreakerConfiguration(QUERY_TIMEOUT_MILLIS);
    }

    @After
    public void tearDownLatch() {
        TestLatchedCounterFunctionFactory.reset(null);
        CLOCK_OFFSET.set(0);
    }

    @Test
    public void testCancelBetweenReads() throws Exception {
        // A cancel between two batches fails the next one as cancelled, and moves no start: the
        // cancelled breaker has no timer to follow. The cancel flips the flag that the query
        // registry binds to the breaker while the cursor is open, which the workers' breakers copy.
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            createTables(db, context);
            final String expected = ordinaryRowsAtOffsetZero(FRAMES, context, breaker);
            Assert.assertTrue(expected.length() > 0);
            try (RecordCursorFactory factory = parallelFactory(db, FRAMES, context)) {
                final AsyncHashJoinRecordCursorFactory join = findAll(factory, context).getQuick(0);
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < 1_000; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    context.awaitPageFrameSequences();
                    final long startBefore = join.getProbeStartTime();
                    final AtomicBoolean cancelledFlag = breaker.getCancelledFlag();
                    Assert.assertNotNull(cancelledFlag);
                    breaker.cancel();
                    Assert.assertTrue(cancelledFlag.get());
                    try {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected the cancellation");
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    }
                    Assert.assertEquals(startBefore, join.getProbeStartTime());
                } finally {
                    breaker.clearCancelSentinel();
                }
                // The factory reads every row again.
                TestUtils.assertEquals(expected, new Portal(context, breaker, true).read(factory, 1_000, false));
            }
        }));
    }

    @Test
    public void testFiberQueryPool() throws Exception {
        assertEveryPosition(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testLegacyQueryPool() throws Exception {
        assertEveryPosition(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testNoQueryPool() throws Exception {
        assertEveryPosition(null);
    }

    @Test
    public void testNoRearmTimesOut() throws Exception {
        // The clock moves past the timeout between two batches, and the breaker does not re-arm: the
        // next batch times out, as the serial join's does; only a re-arm excuses the pause.
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            createTables(db, context);
            try (RecordCursorFactory factory = parallelFactory(db, FRAMES, context)) {
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < 1_000; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    context.awaitPageFrameSequences();
                    CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    assertTimesOut(cursor);
                } finally {
                    CLOCK_OFFSET.set(0);
                }
            }
        }));
    }

    @Test
    public void testRearmWithoutPauseKeepsEveryRow() throws Exception {
        // A re-arm without a pause moves the start by the time a batch took, and every row comes.
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            createTables(db, context);
            final String expected = ordinaryRowsAtOffsetZero(FRAMES, context, breaker);
            try (RecordCursorFactory factory = parallelFactory(db, FRAMES, context)) {
                final StringSink actual = new StringSink();
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    final RecordMetadata metadata = factory.getMetadata();
                    long rows = 0;
                    while (cursor.hasNext()) {
                        CursorPrinter.println(record, metadata, actual, true);
                        if (++rows % 1_000 == 0) {
                            context.awaitPageFrameSequences();
                            breaker.resetTimer();
                        }
                    }
                }
                TestUtils.assertEquals(expected, actual);
            }
        }));
    }

    @Test
    public void testServerTimeWithinLaterExecuteTimesOut() throws Exception {
        // The re-arm excuses the client's pause, not the server's time: a batch whose own work takes
        // longer than the timeout after its Execute's arm times out. The refresh moves the start to
        // the arm, not to the moment of the refresh: the read refreshes half a timeout after the
        // arm, and times out 0.6 of a timeout later, 1.1 timeouts after the arm.
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            createTables(db, context);
            try (RecordCursorFactory factory = parallelFactory(db, FRAMES, context)) {
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int i = 0; i < 1_000; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    context.awaitPageFrameSequences();
                    CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    breaker.resetTimer();
                    CLOCK_OFFSET.addAndGet(QUERY_TIMEOUT_MILLIS / 2);
                    // One frame's rows and more: the read takes the next frame, which refreshes.
                    for (int i = 0; i < 300; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    context.awaitPageFrameSequences();
                    CLOCK_OFFSET.addAndGet(QUERY_TIMEOUT_MILLIS * 6 / 10);
                    assertTimesOut(cursor);
                } finally {
                    CLOCK_OFFSET.set(0);
                }
            }
        }));
    }

    @Test
    public void testTaskInFlightAcrossRearm() throws Exception {
        // A worker holds frame 1's task, which the owner dispatched ahead when it took frame 0, while
        // the clock moves and the breaker re-arms; it resumes once the owner's next call moved the
        // probe's start to the arm, and its next checks read that start: every row comes.
        assertTaskInFlightAcrossRearm(true);
    }

    @Test
    public void testTaskInFlightPastTimeoutBeforeRefreshTimesOut() throws Exception {
        // The residual that the fix leaves, filed as deferred: the held task resumes after the clock
        // moved and before the owner's next call, so its next check reads the start of the Execute
        // that dispatched it, past the timeout, and the read times out.
        assertTaskInFlightAcrossRearm(false);
    }

    @Test
    public void testTimeoutDisabled() throws Exception {
        // Without a query timeout, the refreshes change nothing and every row comes.
        circuitBreakerConfiguration = newBreakerConfiguration(0);
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            createTables(db, context);
            Assert.assertEquals(Long.MAX_VALUE, breaker.getTimeout());
            final String expected = ordinaryRowsAtOffsetZero(FRAMES, context, breaker);
            try (RecordCursorFactory factory = parallelFactory(db, FRAMES, context)) {
                final Portal portal = new Portal(context, breaker, true);
                TestUtils.assertEquals(expected, portal.read(factory, 1_000, false));
                Assert.assertEquals(8, portal.pauseCount);
            }
        }));
    }

    private static void assertTimesOut(RecordCursor cursor) {
        try {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.fail("expected the timeout");
        } catch (CairoException e) {
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, e.getInterruptionReason());
            TestUtils.assertContains(e.getFlyweightMessage(), "timeout, query aborted");
        }
    }

    private static void createTables(CairoEngine db, SqlExecutionContextImpl context) throws SqlException {
        db.execute("""
                CREATE TABLE f AS (
                    SELECT (x % 100)::INT k, x v, (x % 41)::LONG l, ('s' || (x % 13))::SYMBOL s,
                        ((x - 1) * 18_000_000)::TIMESTAMP ts
                    FROM long_sequence(8_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """, context);
        db.execute("""
                CREATE TABLE fp AS (
                    SELECT (x % 100)::INT k, x v, (x % 41)::LONG l, ('s' || (x % 13))::SYMBOL s,
                        ((x - 1) * 18_000_000)::TIMESTAMP ts
                    FROM long_sequence(8_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """, context);
        db.execute("ALTER TABLE fp CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02T15:00:00.000000Z'", context);
        db.execute("CREATE TABLE g AS (SELECT (x % 100)::INT k, x v FROM long_sequence(20_000))", context);
        db.execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, x * 10 w, ((x - 1) % 41)::LONG l FROM long_sequence(100))", context);
        db.execute("CREATE TABLE dh AS (SELECT (2 * x - 2)::INT k, x * 10 w FROM long_sequence(50))", context);
        db.execute("CREATE TABLE d2 AS (SELECT (x - 1)::LONG l, x * 100 w2 FROM long_sequence(41))", context);
        db.execute("CREATE TABLE ds AS (SELECT ('s' || (x - 1))::SYMBOL s, x * 1_000 w3 FROM long_sequence(13))", context);
        db.execute("""
                CREATE TABLE dr AS (
                    SELECT (x - 1)::INT k, x wr, ((x - 1) * 36_000_000)::TIMESTAMP ts FROM long_sequence(1_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """, context);
        db.execute("CREATE TABLE drr AS (SELECT (x % 200)::INT k, x wr FROM long_sequence(4_000))", context);
        db.execute("""
                CREATE TABLE dm AS (
                    SELECT (x % 100)::INT k, x w, ('s' || x)::STRING s, ((x - 1) * 36_000_000)::TIMESTAMP ts
                    FROM long_sequence(300)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """, context);
    }

    private static void execute(@Nullable WorkerPoolMode mode, ExecutionCode code) throws Exception {
        TestUtils.execute(mode == null ? null : new TestWorkerPool(WORKER_COUNT, mode), (db, ignore, ignore2) -> {
            Assert.assertEquals(mode == WorkerPoolMode.FIBER_HOST, db.getMessageBus().getPageFrameReduceDispatcher() != null);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(db, circuitBreakerConfiguration);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, WORKER_COUNT)
                            .with(AllowAllSecurityContext.INSTANCE, null, null, -1, breaker)
            ) {
                context.setParallelHashJoinEnabled(true);
                code.run(db, context, breaker);
            }
        }, configuration, LOG);
    }

    // The fused GROUP BY of the query: the query's own factory, which a progress wrapper may hide from
    // the plan, or one under another operator.
    private static AsyncHashJoinGroupByRecordCursorFactory findFused(RecordCursorFactory factory, SqlExecutionContextImpl context) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (current instanceof AsyncHashJoinGroupByRecordCursorFactory fused) {
                return fused;
            }
        }
        final ObjList<AsyncHashJoinGroupByRecordCursorFactory> found = findAll(factory, context, AsyncHashJoinGroupByRecordCursorFactory.class);
        Assert.assertEquals(1, found.size());
        return found.getQuick(0);
    }

    // The groups of f JOIN (dm WHERE s LIKE 's1%') ON k, by f.k: count(*) and sum(dm.w), one line
    // per group in CursorPrinter's typed form, sorted. f holds 80 rows for each k.
    private static String fusedGroups() {
        final long[] counts = new long[100];
        final long[] sums = new long[100];
        for (long x = 1; x <= 300; x++) {
            if (Long.toString(x).startsWith("1")) {
                final int k = (int) (x % 100);
                counts[k] += 80;
                sums[k] += 80 * x;
            }
        }
        final ObjList<String> lines = new ObjList<>();
        for (int k = 0; k < 100; k++) {
            if (counts[k] > 0) {
                lines.add(k + ":INT\t" + counts[k] + ":LONG\t" + sums[k] + ":LONG");
            }
        }
        return sortedLines(lines);
    }

    private static SqlExecutionCircuitBreakerConfiguration newBreakerConfiguration(long queryTimeout) {
        return new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public @NotNull MillisecondClock getClock() {
                return CLOCK;
            }

            @Override
            public long getQueryTimeout() {
                return queryTimeout;
            }
        };
    }

    // The ordinary plan's rows, read while the clock stands at the Cairo clock's time.
    private static String ordinaryRowsAtOffsetZero(String sql, SqlExecutionContextImpl context, NetworkSqlExecutionCircuitBreaker breaker) throws SqlException {
        Assert.assertEquals(0, CLOCK_OFFSET.get());
        breaker.resetTimer();
        return ordinaryRows(sql, context);
    }

    private static RecordCursorFactory parallelFactory(CairoEngine db, String sql, SqlExecutionContextImpl context) throws SqlException {
        final RecordCursorFactory factory = db.select(sql, context);
        final String plan = plan(factory, context);
        if (!plan.contains("Hash Join workers:") && !plan.contains("Async Hash Join Group By")) {
            factory.close();
            Assert.fail(sql + '\n' + plan);
        }
        return factory;
    }

    private static String sortedLines(ObjList<String> lines) {
        final String[] sorted = new String[lines.size()];
        for (int i = 0, n = lines.size(); i < n; i++) {
            sorted[i] = lines.getQuick(i);
        }
        Arrays.sort(sorted);
        final StringSink sink = new StringSink();
        for (String line : sorted) {
            sink.put(line).put('\n');
        }
        return sink.toString();
    }

    private static String sortedLines(CharSequence text) {
        final ObjList<String> lines = new ObjList<>();
        for (String line : text.toString().split("\n")) {
            if (!line.isEmpty()) {
                lines.add(line);
            }
        }
        return sortedLines(lines);
    }

    private void assertEveryPosition(@Nullable WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> execute(mode, (db, context, breaker) -> {
            createTables(db, context);
            final Portal portal = new Portal(context, breaker, mode != null);
            final String branchA = "SELECT (-x)::INT k, -x v, -x w FROM long_sequence(5_000)";
            // Each join, and the work of its own that it does after the first pause of a read that
            // first reads it in a later Execute: probe frames for all, and, for some, continuation
            // chunks or rounds of its builds.
            final Object[][] joins = {
                    // Frames past the first window go out in later Executes.
                    {FRAMES, WORK_FRAMES},
                    {"SELECT f.k, f.v, dh.w FROM f LEFT JOIN dh ON f.k = dh.k", WORK_FRAMES},
                    {"SELECT fp.k, fp.v, d.w FROM fp JOIN d ON fp.k = d.k", WORK_FRAMES},
                    // One frame, which the consumer continues in chunks in later Executes.
                    {"SELECT g.k, g.v, d.w FROM g JOIN d ON g.k = d.k", WORK_CONTINUATIONS},
                    // The first window cut by the LIMIT: frame 15 capped at 50 rows, which the
                    // consumer continues in a later Execute, as half of f's keys meet no row of dh.
                    {"SELECT f.k, f.v, dh.w FROM f JOIN dh ON f.k = dh.k LIMIT 3_050", WORK_CONTINUATIONS},
                    // A stack whose first stage swaps, d being the smaller input, and whose second
                    // stage reads its key off the first stage's payload.
                    {"SELECT f.k, f.v, d.w + d2.w2 w FROM d JOIN f ON d.k = f.k JOIN d2 ON d.l = d2.l", WORK_ROUNDS},
                    // A stack whose second stage's SYMBOL key translation widens in a later Execute.
                    {"SELECT f.k, f.v, d.w + ds.w3 w FROM f JOIN d ON f.k = d.k JOIN ds ON f.s = ds.s", WORK_ROUNDS},
                    // A build in rounds, with a round that copies the payload.
                    {"SELECT f.k, f.v, dr.wr w FROM f JOIN dr ON f.k = dr.k", WORK_ROUNDS},
                    // Two small stages, which build in a round of their own.
                    {"SELECT f.k, f.v, d.w + d2.w2 w FROM f JOIN d ON f.k = d.k JOIN d2 ON f.l = d2.l", WORK_ROUNDS},
            };
            for (Object[] join : joins) {
                assertPositions(db, context, breaker, portal, (String) join[0], (Integer) join[1], branchA);
            }
            // A probe filter, which the JIT compiles or not, over native and Parquet frames.
            for (String table : new String[]{"f", "fp"}) {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(jitMode);
                    final String sql = "SELECT " + table + ".k, " + table + ".v, d.w FROM " + table + " JOIN d ON "
                            + table + ".k = d.k WHERE " + table + ".v > 100";
                    assertRead(db, context, breaker, portal, sql, sql, 1_000, false);
                    assertRead(db, context, breaker, portal, branchA + " UNION ALL " + sql, sql, 1_000, false);
                    Assert.assertTrue(sql, portal.workAfterFirstPause[WORK_FRAMES] > 0);
                }
            }
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertFusedGroupBy(db, context, portal);
        }));
    }

    // The fused GROUP BY over a hash join whose build runs in rounds: first read in a later
    // Execute, its rounds, and the frames of a build that keeps rows, run then.
    private void assertFusedGroupBy(CairoEngine db, SqlExecutionContextImpl context, Portal portal) throws SqlException {
        final String branchA = "SELECT (-x)::INT k, -x c, -x w FROM long_sequence(5_000)";
        final StringSink branchARows = new StringSink();
        for (long x = 1; x <= 5_000; x++) {
            branchARows.put(-x).put(":INT\t").put(-x).put(":LONG\t").put(-x).put(":LONG\n");
        }
        final String noRows = "SELECT f.k, count(*) c, sum(dm.w) w FROM f JOIN (SELECT * FROM dm WHERE s LIKE 'zzz%') dm ON f.k = dm.k";
        final String someRows = "SELECT f.k, count(*) c, sum(dm.w) w FROM f JOIN (SELECT * FROM dm WHERE s LIKE 's1%') dm ON f.k = dm.k";
        final String groups = fusedGroups();
        for (boolean isKept : new boolean[]{false, true}) {
            final String sql = isKept ? someRows : noRows;
            final String expected = isKept ? groups : "";
            try (RecordCursorFactory factory = parallelFactory(db, sql, context)) {
                final AsyncHashJoinGroupByRecordCursorFactory fused = findFused(factory, context);
                final String actual = portal.read(factory, 1_000, true, () -> Assert.assertTrue(fused.getAtom().isBuiltInRounds()));
                TestUtils.assertEquals(sql, expected, sortedLines(actual));
            }
            final String union = branchA + " UNION ALL " + sql;
            try (RecordCursorFactory factory = parallelFactory(db, union, context)) {
                final AsyncHashJoinGroupByRecordCursorFactory fused = findFused(factory, context);
                final int pausesBefore = portal.pauseCount;
                final String actual = portal.read(factory, 1_000, false, () -> Assert.assertTrue(fused.getAtom().isBuiltInRounds()));
                TestUtils.assertEquals(union, sortedLines(branchARows + expected), sortedLines(actual));
                Assert.assertEquals(5, portal.pauseCount - pausesBefore);
            }
        }
        // count(*) alone over a build in rounds that repeats keys: the key row counts run in rounds,
        // a task for each partition of a filtered build. Each row of f meets 20 rows of drr.
        final String count = "SELECT count(*) c FROM f JOIN (SELECT * FROM drr WHERE wr > 0) drr ON f.k = drr.k";
        final String countUnion = "SELECT x c FROM long_sequence(5_000) UNION ALL " + count;
        final StringSink countUnionRows = new StringSink();
        for (long x = 1; x <= 5_000; x++) {
            countUnionRows.put(x).put(":LONG\n");
        }
        countUnionRows.put(160_000).put(":LONG\n");
        try (RecordCursorFactory factory = parallelFactory(db, countUnion, context)) {
            final AsyncHashJoinGroupByRecordCursorFactory fused = findFused(factory, context);
            TestUtils.assertEquals(countUnion, countUnionRows, portal.read(factory, 1_000, false, () -> Assert.assertTrue(fused.getAtom().isCountedInRounds())));
        }
    }

    // Reads the join, and the queries that read it first in a later Execute, in batches with a pause
    // after each, and compares each with the ordinary plan's rows.
    private void assertPositions(
            CairoEngine db,
            SqlExecutionContextImpl context,
            NetworkSqlExecutionCircuitBreaker breaker,
            Portal portal,
            String join,
            int work,
            String branchA
    ) throws Exception {
        // Each join with two ON keys stacks them into one operator.
        if (join.indexOf(" JOIN ") != join.lastIndexOf(" JOIN ")) {
            assertQuery(join).withEngine(db).withContext(context).noLeakCheck().assertsPlanContaining("stages: 2");
        } else {
            assertQuery(join).withEngine(db).withContext(context).noLeakCheck().assertsPlanNotContaining("stages: 2");
        }
        // At the top, with a pause before the first row too, which a join first read in a later
        // Execute meets: its builds then run after the pause.
        assertRead(db, context, breaker, portal, join, join, 1_000, false);
        assertRead(db, context, breaker, portal, join, join, 1_000, true);
        Assert.assertTrue(join, portal.workAfterFirstPause[work] > 0);
        // The branches and sides read through a sub-query, so that a LIMIT stays the join's.
        final String sub = "SELECT * FROM (" + join + ")";
        assertRead(db, context, breaker, portal, branchA + " UNION ALL " + sub, join, 1_000, false);
        Assert.assertTrue(join, portal.workAfterFirstPause[work] > 0);
        if (join.contains(" dr ")) {
            // The build in rounds copied its payload, in a round, after the pause.
            try (RecordCursorFactory factory = parallelFactory(db, branchA + " UNION ALL " + sub, context)) {
                final AsyncHashJoinRecordCursorFactory union = findAll(factory, context).getQuick(0);
                portal.read(factory, 1_000, false, () -> Assert.assertTrue(union.getAtom().getStage(0).getPayloadCopySize() > 0));
            }
        }
        assertRead(db, context, breaker, portal, branchA + " UNION " + sub, join, 1_000, false);
        Assert.assertTrue(join, portal.workAfterFirstPause[work] > 0);
        // EXCEPT and INTERSECT hash side B in their first call, and stream side A, the join.
        assertRead(db, context, breaker, portal, sub + " EXCEPT SELECT (-x)::INT k, -x v, -x w FROM long_sequence(5)", join, 1_000, false);
        assertRead(db, context, breaker, portal, sub + " INTERSECT " + sub, join, 1_000, false);
        // The slave of a CROSS JOIN, which the join reads again from the top for each master row,
        // in a later Execute.
        assertRead(db, context, breaker, portal, "SELECT a.x, j.k, j.v, j.w FROM long_sequence(3) a CROSS JOIN (" + join + ") j", join, 1_000, false);
        // A count that is the first demand for rows, and one after some rows; then the rest.
        assertCount(db, context, breaker, portal, join);
        // A negative LIMIT, which counts the rows, then goes back to the top, after the pause.
        assertRead(db, context, breaker, portal, sub + " LIMIT -10", join, 1_000, true);
    }

    private void assertCount(CairoEngine db, SqlExecutionContextImpl context, NetworkSqlExecutionCircuitBreaker breaker, Portal portal, String join) throws SqlException {
        final long expected = ordinaryRowCountAtOffsetZero(join, context, breaker);
        try (RecordCursorFactory factory = parallelFactory(db, join, context)) {
            for (long rowsBefore : new long[]{0, 1_000}) {
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (long i = 0; i < rowsBefore; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    portal.pause();
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(breaker, counter);
                    Assert.assertEquals(join, expected - rowsBefore, counter.get());
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    CLOCK_OFFSET.set(0);
                }
            }
        }
    }

    // Reads the query with the parallel hash join, in batches with a pause after each, and compares
    // it with the ordinary plan's rows, read first.
    private void assertRead(
            CairoEngine db,
            SqlExecutionContextImpl context,
            NetworkSqlExecutionCircuitBreaker breaker,
            Portal portal,
            String sql,
            String join,
            long batchRows,
            boolean isPausedBeforeFirstRow
    ) throws SqlException {
        final String expected = ordinaryRowsAtOffsetZero(sql, context, breaker);
        Assert.assertTrue(sql, expected.length() > 0);
        try (RecordCursorFactory factory = parallelFactory(db, sql, context)) {
            final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
            Assert.assertTrue(sql, joins.size() > 0);
            final int pausesBefore = portal.pauseCount;
            TestUtils.assertEquals(sql + " [join=" + join + ']', expected, portal.read(factory, batchRows, isPausedBeforeFirstRow));
            Assert.assertTrue(sql, portal.pauseCount > pausesBefore);
            // The joins dispatched tasks, or continued a frame, after the first pause. A CROSS JOIN
            // reads its slave again from the top, which starts the counts over.
            if (!sql.contains(" CROSS JOIN ")) {
                Assert.assertTrue(sql, portal.workAfterFirstPause[WORK_FRAMES] + portal.workAfterFirstPause[WORK_CONTINUATIONS]
                        + portal.workAfterFirstPause[WORK_ROUNDS] > 0);
            }
        }
    }

    private long ordinaryRowCountAtOffsetZero(String sql, SqlExecutionContextImpl context, NetworkSqlExecutionCircuitBreaker breaker) throws SqlException {
        Assert.assertEquals(0, CLOCK_OFFSET.get());
        breaker.resetTimer();
        return ordinaryRowCount(sql, context);
    }

    // The worker that joins frame 1 holds its task at its first pair, which frame 1's task, published
    // ahead when the owner took frame 0, reaches while the owner reads frame 0. The clock moves, the
    // breaker re-arms and the owner reads on. When isResumedAfterRefresh, the held task resumes once
    // the probe's start reached the arm, which only the owner's next call moves, and every row comes;
    // the wait gives up after a bound, so a start that never moves fails the read rather than hangs it.
    // Otherwise, the task resumes once the clock moved, and the test waits until its next check
    // cancelled the execution before the breaker re-arms: the read times out.
    private void assertTaskInFlightAcrossRearm(boolean isResumedAfterRefresh) throws Exception {
        // Two frames in flight, the one the consumer holds included: once the owner took frame 0,
        // frame 1's task is the only one that runs.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 2);
        assertMemoryLeak(() -> execute(WorkerPoolMode.LEGACY, (db, context, breaker) -> {
            // Frames of 100 rows, and a check every 100 pairs.
            context.changePageFrameSizes(100, 100);
            // v, the first column of the joined record, tells a probe row and its frame.
            db.execute("CREATE TABLE t AS (SELECT x v, (x % 20)::INT k FROM long_sequence(1_000))", context);
            // Ten rows for each key: each probe row meets ten pairs, which the ON residual runs over.
            db.execute("CREATE TABLE e AS (SELECT (x % 20)::INT k, x w FROM long_sequence(200))", context);
            // The residual reads both inputs, so that it runs over the pairs rather than in the build.
            final String sql = "SELECT t.v, e.w FROM t JOIN e ON t.k = e.k AND (test_latched_counter() OR t.v < e.w)";
            final AtomicBoolean isHeld = new AtomicBoolean();
            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch moved = new CountDownLatch(1);
            final AtomicLong armFloor = new AtomicLong(Long.MAX_VALUE);
            final AtomicBoolean isWaitTimedOut = new AtomicBoolean();
            final Thread owner = Thread.currentThread();
            final AsyncHashJoinRecordCursorFactory[] join = new AsyncHashJoinRecordCursorFactory[1];
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    // v = 101 is frame 1's first probe row.
                    if (Thread.currentThread() != owner && rec.getLong(0) == 101 && isHeld.compareAndSet(false, true)) {
                        held.countDown();
                        try {
                            Assert.assertTrue(moved.await(60, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        if (isResumedAfterRefresh) {
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                            while (join[0].getProbeStartTime() < armFloor.get()) {
                                if (System.nanoTime() > deadline) {
                                    isWaitTimedOut.set(true);
                                    break;
                                }
                                Os.pause();
                            }
                        }
                    }
                    return true;
                }
            });
            final String expected = ordinaryRowsAtOffsetZero(sql, context, breaker);
            Assert.assertEquals(10_000, expected.split("\n").length);
            try (RecordCursorFactory factory = parallelFactory(db, sql, context)) {
                join[0] = findAll(factory, context).getQuick(0);
                final StringSink actual = new StringSink();
                breaker.resetTimer();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    final RecordMetadata metadata = factory.getMetadata();
                    Assert.assertTrue(cursor.hasNext());
                    CursorPrinter.println(record, metadata, actual, true);
                    Assert.assertTrue(held.await(60, TimeUnit.SECONDS));
                    Assert.assertEquals(2, join[0].getDispatchedFrameCount());
                    CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    armFloor.set(CLOCK.getTicks());
                    if (isResumedAfterRefresh) {
                        breaker.resetTimer();
                        moved.countDown();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(record, metadata, actual, true);
                        }
                        Assert.assertFalse(isWaitTimedOut.get());
                        Assert.assertTrue(join[0].getProbeStartTime() >= armFloor.get());
                        TestUtils.assertEquals(expected, actual);
                    } else {
                        moved.countDown();
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                        while (join[0].isExecutionActive()) {
                            Assert.assertTrue("the held task did not check the breaker", System.nanoTime() < deadline);
                            Os.pause();
                        }
                        breaker.resetTimer();
                        assertTimesOut(cursor);
                    }
                } finally {
                    CLOCK_OFFSET.set(0);
                }
                Assert.assertTrue(isHeld.get());
            }
        }));
    }

    @FunctionalInterface
    private interface ExecutionCode {
        void run(CairoEngine db, SqlExecutionContextImpl context, NetworkSqlExecutionCircuitBreaker breaker) throws Exception;
    }

    /**
     * The PG wire's portal: Execute 1 arms the breaker, opens the cursor and reads a batch; each later
     * batch follows the client's pause, see {@link #pause()}.
     */
    private static final class Portal {
        private final NetworkSqlExecutionCircuitBreaker breaker;
        private final SqlExecutionContextImpl context;
        private final boolean hasQueryPool;
        // The work of the last read's joins, see WORK_FRAMES, after its first pause, and the joins'
        // work up to that pause.
        private final long[] workAfterFirstPause = new long[3];
        private final long[] workBeforeFirstPause = new long[3];
        private int pauseCount;

        private Portal(SqlExecutionContextImpl context, NetworkSqlExecutionCircuitBreaker breaker, boolean hasQueryPool) {
            this.context = context;
            this.breaker = breaker;
            this.hasQueryPool = hasQueryPool;
        }

        // Adds the work of the joins' open executions, see WORK_FRAMES, to the counts.
        private static void addWork(ObjList<AsyncHashJoinRecordCursorFactory> joins, long[] counts) {
            for (int i = 0, n = joins.size(); i < n; i++) {
                final AsyncHashJoinRecordCursorFactory join = joins.getQuick(i);
                counts[WORK_FRAMES] += join.getDispatchedFrameCount();
                counts[WORK_CONTINUATIONS] += join.getAtom().getContinuationCount();
                counts[WORK_ROUNDS] += join.getBuildRoundAtom().getConcurrentBuildRoundCount();
                for (int k = 0, m = join.getSpec().getStageCount(); k < m; k++) {
                    counts[WORK_ROUNDS] += join.getAtom().getStage(k).getRoundCount();
                }
            }
        }

        // The client's pause, then the next Execute: once no task of the read runs, the clock moves
        // by twice the timeout, and the breaker re-arms.
        void pause() {
            if (hasQueryPool) {
                context.awaitPageFrameSequences();
            }
            CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
            breaker.resetTimer();
            pauseCount++;
        }

        String read(RecordCursorFactory factory, long batchRows, boolean isPausedBeforeFirstRow) throws SqlException {
            return read(factory, batchRows, isPausedBeforeFirstRow, null);
        }

        // Reads every row, with a pause after each batch, and, when asked, after the cursor opened and
        // before its first row. The check runs once the last row was read, before the cursor closes.
        String read(RecordCursorFactory factory, long batchRows, boolean isPausedBeforeFirstRow, @Nullable Runnable checkBeforeClose) throws SqlException {
            final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, context);
            final StringSink sink = new StringSink();
            final int pausesBefore = pauseCount;
            Arrays.fill(workBeforeFirstPause, 0);
            Arrays.fill(workAfterFirstPause, 0);
            breaker.resetTimer();
            try (RecordCursor cursor = factory.getCursor(context)) {
                if (isPausedBeforeFirstRow) {
                    pause(joins, pausesBefore);
                }
                final Record record = cursor.getRecord();
                final RecordMetadata metadata = factory.getMetadata();
                long rows = 0;
                while (cursor.hasNext()) {
                    CursorPrinter.println(record, metadata, sink, true);
                    if (++rows % batchRows == 0) {
                        pause(joins, pausesBefore);
                    }
                }
                if (pauseCount > pausesBefore) {
                    addWork(joins, workAfterFirstPause);
                    for (int i = 0; i < workAfterFirstPause.length; i++) {
                        workAfterFirstPause[i] -= workBeforeFirstPause[i];
                    }
                }
                if (checkBeforeClose != null) {
                    checkBeforeClose.run();
                }
            } finally {
                CLOCK_OFFSET.set(0);
            }
            return sink.toString();
        }

        // A pause of a read: the first one of the read counts the joins' work before it.
        private void pause(ObjList<AsyncHashJoinRecordCursorFactory> joins, int pausesBefore) {
            if (pauseCount == pausesBefore) {
                addWork(joins, workBeforeFirstPause);
            }
            pause();
        }
    }
}
