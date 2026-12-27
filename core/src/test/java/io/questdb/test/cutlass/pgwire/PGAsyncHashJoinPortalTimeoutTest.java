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

package io.questdb.test.cutlass.pgwire;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.pgwire.DefaultPGCircuitBreakerRegistry;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A PostgreSQL client that reads a query through a portal in batches, here pgjdbc with autocommit
 * off and a fetch size, sends an Execute message for each batch, and the PG wire re-arms the
 * query's circuit breaker at each one, as PostgreSQL does with statement_timeout, so that the
 * client's time between batches does not count toward the query timeout. The serial hash join
 * checks that breaker's timer and returns every row however long the client takes between
 * batches. The parallel hash join and the fused GROUP BY over a hash join return every row too:
 * each call of their cursors that dispatches or checks their tasks first moves the start that the
 * tasks measure the timeout from up to the breaker's latest arm.
 * <p>
 * The server's breakers, its query workers' and the owners' work-stealing breakers share a clock
 * that the test moves: a client's pause moves it by twice the server's default query timeout after
 * each batch, and the clock goes back once a read ends, so that the frame sequences, which take
 * their open time from the Cairo clock, and the breakers agree again. The join keeps one probe
 * frame in flight, cairo.sql.parallel.filter.dispatch.limit=1, so that no task of the read runs
 * while the client pauses: the PG wire waits at each Execute for the tasks that the portal's
 * frame sequences published, which only query workers run, so a server without a query pool, whose
 * owner runs every task, could not start the next Execute with frames published ahead. Every read
 * returns the rows that a server whose connections run the ordinary plan returns, read without
 * pauses, in order; a GROUP BY's groups are those that plain arithmetic over the tables gives.
 * <p>
 * Tables: f holds 20,000 rows over 40 HOUR partitions, a probe frame each, with k = x % 100,
 * l = x % 41 and s = 's' || x % 13; g holds 20,000 rows in one partition. d holds one row for each
 * k, with l = k % 41, dh one for each even k, d3 three for each k, d2 one for each l and ds one for each s. dr holds
 * 1,000 rows over 10 partitions, one for each key from 0 to 999, and builds in rounds with a payload
 * copy; drr holds 4,000 rows, 20 for each key from 0 to 199; dm holds 300 rows over 3 partitions,
 * with k = x % 100, w = x and s = 's' || x. A task joins at most 1,000 tuples, so the frames of g,
 * whose rows meet three rows of d3 each, leave most of their rows to the consumer's continuation.
 */
public class PGAsyncHashJoinPortalTimeoutTest extends BasePGTest {
    private static final String BRANCH_A = "SELECT (-x)::INT k, -x v, -x w FROM long_sequence(5_000)";
    // What the clock that the test moves adds to the Cairo clock.
    private static final AtomicLong CLOCK_OFFSET = new AtomicLong();
    private static final MillisecondClock CLOCK = () -> testMicrosClock.getTicks() / 1_000 + CLOCK_OFFSET.get();
    // The key row counts of a filtered build run in rounds, a task for each partition.
    private static final String COUNT_SQL = "SELECT count(*) c FROM f JOIN (SELECT * FROM drr WHERE wr > 0) drr ON f.k = drr.k";
    private static final String FRAMES_SQL = "SELECT f.k, f.v, d.w FROM f JOIN d ON f.k = d.k";
    private static final String FUSED_KEPT_SQL = "SELECT f.k, count(*) c, sum(dm.w) w FROM f JOIN (SELECT * FROM dm WHERE s LIKE 's1%') dm ON f.k = dm.k";
    private static final String FUSED_NONE_SQL = "SELECT f.k, count(*) c, sum(dm.w) w FROM f JOIN (SELECT * FROM dm WHERE s LIKE 'zzz%') dm ON f.k = dm.k";
    // The server's default query.timeout.
    private static final long QUERY_TIMEOUT_MILLIS = 60_000;
    private static final SqlExecutionCircuitBreakerConfiguration BREAKER_CONFIGURATION = new DefaultSqlExecutionCircuitBreakerConfiguration() {
        @Override
        public @NotNull MillisecondClock getClock() {
            return CLOCK;
        }

        @Override
        public long getQueryTimeout() {
            return QUERY_TIMEOUT_MILLIS;
        }
    };
    // The ON residual runs test_latched_counter() over the pairs: it reads both inputs.
    private static final String RESIDUAL_SQL = "SELECT f.k, f.v, d.w FROM f JOIN d ON f.k = d.k AND (test_latched_counter() OR f.v < d.w)";
    private static final int WORKER_COUNT = 4;
    // Each query that a portal reads in batches of 1,000 rows, with the join where a parent reads
    // it, and the plan's operator that runs the join.
    private static final String[][] QUERIES = {
            // Frames past the first window go out in later Executes.
            {FRAMES_SQL, "Hash Join workers:"},
            {"SELECT f.k, f.v, dh.w FROM f LEFT JOIN dh ON f.k = dh.k", "Hash Join workers:"},
            // A probe filter.
            {"SELECT f.k, f.v, d.w FROM f JOIN d ON f.k = d.k WHERE f.v > 100", "Hash Join workers:"},
            // Frames that the consumer continues in later Executes.
            {"SELECT g.k, g.v, d3.w FROM g JOIN d3 ON g.k = d3.k", "Hash Join workers:"},
            // The first window cut by the LIMIT, and the frames after it.
            {"SELECT f.k, f.v, dh.w FROM f JOIN dh ON f.k = dh.k LIMIT 15_000", "Hash Join workers:"},
            // A stack whose first stage swaps, d being the smaller input, and whose second stage reads
            // its key off the first stage's payload; and a stack whose second stage's SYMBOL key
            // translation widens in a later Execute.
            {"SELECT f.k, f.v, d.w + d2.w2 w FROM d JOIN f ON d.k = f.k JOIN d2 ON d.l = d2.l", "stages: 2"},
            {"SELECT f.k, f.v, d.w + ds.w3 w FROM f JOIN d ON f.k = d.k JOIN ds ON f.s = ds.s", "stages: 2"},
            // A streaming window function, which reads one row of the join per row it returns.
            {"SELECT row_number() OVER () n, f.v, d.w FROM f JOIN d ON f.k = d.k", "Hash Join workers:"},
            // The join first read in a later Execute: a small build on the owner, two small builds
            // in a round of their own, and a build in rounds with a payload copy round.
            {BRANCH_A + " UNION ALL " + FRAMES_SQL, "Hash Join workers:"},
            {BRANCH_A + " UNION ALL SELECT f.k, f.v, d.w + d2.w2 w FROM f JOIN d ON f.k = d.k JOIN d2 ON f.l = d2.l", "stages: 2"},
            {BRANCH_A + " UNION ALL SELECT f.k, f.v, dr.wr w FROM f JOIN dr ON f.k = dr.k", "Hash Join workers:"},
            {BRANCH_A + " UNION " + FRAMES_SQL, "Hash Join workers:"},
            // EXCEPT and INTERSECT hash side B in their first call, and stream side A, the join.
            {FRAMES_SQL + " EXCEPT SELECT (-x)::INT k, -x v, -x w FROM long_sequence(5)", "Hash Join workers:"},
            {FRAMES_SQL + " INTERSECT " + FRAMES_SQL, "Hash Join workers:"},
            // The slave of a CROSS JOIN, which the join reads again from the top, after a pause, for
            // each master row.
            {"SELECT a.x, j.k, j.v, j.w FROM long_sequence(3) a CROSS JOIN (" + FRAMES_SQL + ") j", "Hash Join workers:"},
            // A count, a negative LIMIT and a sort over the join, first read in a later Execute. The
            // negative LIMIT counts the rows and goes back to the top when its parent rewinds it, as
            // UNION ALL does with its branches when it opens, so a sort, which does not, stands
            // between them.
            {"SELECT x c FROM long_sequence(5_000) UNION ALL SELECT count(*) c FROM (" + FRAMES_SQL + ")", "Hash Join"},
            {BRANCH_A + " UNION ALL SELECT * FROM (SELECT * FROM (SELECT * FROM (" + FRAMES_SQL + ") LIMIT -10) ORDER BY v)", "Hash Join workers:"},
            {BRANCH_A + " UNION ALL SELECT * FROM (" + FRAMES_SQL + " ORDER BY f.v DESC)", "Hash Join workers:"},
    };

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        // Builds of 500 rows or more, and filtered builds over several frames whose filter the JIT
        // does not compile, build in rounds of partitions of 64 rows, and copy their payload
        // whatever the probe's size. A task joins at most 1,000 tuples.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 500);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 64);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, 0);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        super.setUp();
        CLOCK_OFFSET.set(0);
        // The query workers' and the owners' work-stealing breakers take the server's clock.
        circuitBreakerConfiguration = BREAKER_CONFIGURATION;
    }

    @After
    public void tearDownClock() {
        CLOCK_OFFSET.set(0);
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @Test
    public void testFiberOwnerWithFiberQueryPool() throws Exception {
        assertPausedReads(true, WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testFiberOwnerWithLegacyQueryPool() throws Exception {
        assertPausedReads(true, WorkerPoolMode.LEGACY);
    }

    @Test
    public void testFiberOwnerWithoutQueryPool() throws Exception {
        assertPausedReads(true, null);
    }

    @Test
    public void testServerTimeWithinLaterExecuteTimesOutOnFiberOwner() throws Exception {
        assertServerTimeWithinLaterExecuteTimesOut(true, WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testServerTimeWithinLaterExecuteTimesOutOnThreadOwner() throws Exception {
        assertServerTimeWithinLaterExecuteTimesOut(false, WorkerPoolMode.LEGACY);
    }

    @Test
    public void testServerTimeWithinSingleExecuteTimesOut() throws Exception {
        // A read in one Execute arms the breaker once: server time past the timeout inside a task
        // times the query out, as it does at the PR's base. The frames after the third one check
        // the breaker when their tasks start.
        assertMemoryLeak(() -> {
            createTables();
            final AtomicBoolean isMoved = new AtomicBoolean();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    // Inside the task of the third frame.
                    if (rec.getLong(1) == 1_001 && isMoved.compareAndSet(false, true)) {
                        CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    }
                    return true;
                }
            });
            withServer(true, false, WorkerPoolMode.LEGACY, port -> {
                try (Connection connection = getConnection(Mode.EXTENDED, port, true, 1)) {
                    assertPlan(connection, RESIDUAL_SQL, "Hash Join workers:");
                    try (PreparedStatement statement = connection.prepareStatement(RESIDUAL_SQL)) {
                        try (ResultSet resultSet = statement.executeQuery()) {
                            //noinspection StatementWithEmptyBody
                            while (resultSet.next()) {
                            }
                            Assert.fail("expected the timeout");
                        } catch (PSQLException e) {
                            TestUtils.assertContains(e.getMessage(), "timeout, query aborted");
                        } finally {
                            CLOCK_OFFSET.set(0);
                        }
                    }
                    Assert.assertTrue(isMoved.get());
                }
                TestUtils.assertEventually(() -> Assert.assertEquals(0, engine.getBusyReaderCount()));
            });
        });
    }

    @Test
    public void testThreadOwnerWithFiberQueryPool() throws Exception {
        assertPausedReads(false, WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testThreadOwnerWithLegacyQueryPool() throws Exception {
        assertPausedReads(false, WorkerPoolMode.LEGACY);
    }

    @Test
    public void testThreadOwnerWithoutQueryPool() throws Exception {
        assertPausedReads(false, null);
    }

    private static void assertPlan(Connection connection, String sql, String operator) throws SQLException {
        try (
                PreparedStatement statement = connection.prepareStatement("EXPLAIN " + sql);
                ResultSet resultSet = statement.executeQuery()
        ) {
            final StringSink plan = new StringSink();
            while (resultSet.next()) {
                plan.put(resultSet.getString(1)).put('\n');
            }
            TestUtils.assertContains(plan, operator);
        }
    }

    private static String fusedKeptGroups() {
        // f holds 200 rows for each k; dm's kept rows are those whose s starts with 's1'.
        final long[] counts = new long[100];
        final long[] sums = new long[100];
        for (long x = 1; x <= 300; x++) {
            if (Long.toString(x).startsWith("1")) {
                final int k = (int) (x % 100);
                counts[k] += 200;
                sums[k] += 200 * x;
            }
        }
        final StringSink groups = new StringSink();
        for (int k = 0; k < 100; k++) {
            if (counts[k] > 0) {
                groups.put(k).put(',').put(counts[k]).put(',').put(sums[k]).put('\n');
            }
        }
        return groups.toString();
    }

    private static String negatedRows(int count) {
        final StringSink rows = new StringSink();
        for (long x = 1; x <= count; x++) {
            rows.put(-x).put(',').put(-x).put(',').put(-x).put('\n');
        }
        return rows.toString();
    }

    private static Connection openPortalConnection(int port) throws SQLException {
        final Connection connection = getConnection(Mode.EXTENDED, port, true, 1);
        connection.setAutoCommit(false);
        return connection;
    }

    // Reads the statement's rows through a portal in batches of fetchSize rows; the client pauses
    // after each batch.
    private static String readPaused(PreparedStatement statement, int fetchSize) throws SQLException {
        statement.setFetchSize(fetchSize);
        final StringSink rows = new StringSink();
        try (ResultSet resultSet = statement.executeQuery()) {
            final int columnCount = resultSet.getMetaData().getColumnCount();
            long count = 0;
            while (resultSet.next()) {
                for (int c = 1; c <= columnCount; c++) {
                    if (c > 1) {
                        rows.put(',');
                    }
                    rows.put(resultSet.getString(c));
                }
                rows.put('\n');
                if (++count % fetchSize == 0) {
                    CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                }
            }
        } finally {
            CLOCK_OFFSET.set(0);
        }
        return rows.toString();
    }

    private static String readPaused(Connection connection, String sql, int fetchSize) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            final String rows = readPaused(statement, fetchSize);
            connection.commit();
            return rows;
        }
    }

    private static String sortedLines(CharSequence text) {
        final String[] lines = text.toString().split("\n");
        Arrays.sort(lines);
        final StringSink sorted = new StringSink();
        for (String line : lines) {
            if (!line.isEmpty()) {
                sorted.put(line).put('\n');
            }
        }
        return sorted.toString();
    }

    private void assertPausedReads(boolean isFiber, @Nullable WorkerPoolMode queryPoolMode) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final ObjList<String> expected = new ObjList<>();
            withServer(false, isFiber, queryPoolMode, port -> {
                try (Connection connection = getConnection(Mode.EXTENDED, port, true, 1)) {
                    for (String[] query : QUERIES) {
                        try (PreparedStatement statement = connection.prepareStatement(query[0])) {
                            expected.add(readPaused(statement, Integer.MAX_VALUE));
                        }
                    }
                }
            });
            final String frames = expected.getQuick(0);
            Assert.assertEquals(20_000, frames.split("\n").length);
            final String fusedKept = fusedKeptGroups();
            withServer(true, isFiber, queryPoolMode, port -> {
                try (Connection connection = openPortalConnection(port)) {
                    for (int i = 0; i < QUERIES.length; i++) {
                        assertPlan(connection, QUERIES[i][0], QUERIES[i][1]);
                        TestUtils.assertEquals(QUERIES[i][0], expected.getQuick(i), readPaused(connection, QUERIES[i][0], 1_000));
                    }
                    // The fused GROUP BY first read in a later Execute: its build's rounds, over a
                    // filter that keeps no row, and then those of one that keeps rows and its frames;
                    // and count(*) alone, whose key row counts run in rounds.
                    for (String sql : new String[]{FUSED_NONE_SQL, FUSED_KEPT_SQL}) {
                        assertPlan(connection, sql, "Hash Join Group By");
                        final String union = BRANCH_A + " UNION ALL " + sql;
                        final String groups = sql.equals(FUSED_KEPT_SQL) ? fusedKept : "";
                        TestUtils.assertEquals(union, sortedLines(negatedRows(5_000) + groups), sortedLines(readPaused(connection, union, 1_000)));
                    }
                    final StringSink counts = new StringSink();
                    for (long x = 1; x <= 5_000; x++) {
                        counts.put(x).put('\n');
                    }
                    // Each row of f meets 20 rows of drr.
                    counts.put(400_000).put('\n');
                    assertPlan(connection, COUNT_SQL, "Hash Join Group By");
                    TestUtils.assertEquals(counts, readPaused(connection, "SELECT x c FROM long_sequence(5_000) UNION ALL " + COUNT_SQL, 1_000));
                    // A read whose last frame went out before the first pause.
                    TestUtils.assertEquals(frames, readPaused(connection, FRAMES_SQL, 19_900));
                    // One statement executed twice, each read paused, and with a bind variable in
                    // the probe filter.
                    try (PreparedStatement statement = connection.prepareStatement("SELECT f.k, f.v, d.w FROM f JOIN d ON f.k = d.k WHERE f.v > ?")) {
                        for (int run = 0; run < 2; run++) {
                            statement.setLong(1, 100);
                            TestUtils.assertEquals(expected.getQuick(2), readPaused(statement, 1_000));
                            connection.commit();
                        }
                    }
                    assertCancelBetweenBatches(connection, port);
                    TestUtils.assertEquals(frames, readPaused(connection, FRAMES_SQL, 1_000));
                }
                if (queryPoolMode != null) {
                    assertInterleavedPortals(port, frames, expected.getQuick(3));
                }
                assertDisconnectWithSuspendedPortal(port);
            });
        });
    }

    // A CANCEL QUERY from another connection while the portal waits between two batches: the next
    // batch fails with the cancellation, and the connection works after a rollback.
    private void assertCancelBetweenBatches(Connection connection, int port) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(FRAMES_SQL)) {
            statement.setFetchSize(1_000);
            try (ResultSet resultSet = statement.executeQuery()) {
                for (int i = 0; i < 1_000; i++) {
                    Assert.assertTrue(resultSet.next());
                }
                try (
                        Connection other = getConnection(Mode.EXTENDED, port, true, 1);
                        Statement otherStatement = other.createStatement()
                ) {
                    final long queryId;
                    try (ResultSet activity = otherStatement.executeQuery("SELECT query_id FROM query_activity() WHERE query = '" + FRAMES_SQL + "'")) {
                        Assert.assertTrue(activity.next());
                        queryId = activity.getLong(1);
                        Assert.assertFalse(activity.next());
                    }
                    otherStatement.execute("CANCEL QUERY " + queryId);
                }
                try {
                    //noinspection StatementWithEmptyBody
                    while (resultSet.next()) {
                    }
                    Assert.fail("expected the cancellation");
                } catch (PSQLException e) {
                    TestUtils.assertContains(e.getMessage(), "cancelled by user");
                }
            }
        }
        connection.rollback();
    }

    // A client that drops its connection while the portal waits between two batches, past the
    // timeout, leaves no reader busy.
    private void assertDisconnectWithSuspendedPortal(int port) throws Exception {
        final Connection connection = openPortalConnection(port);
        final PreparedStatement statement = connection.prepareStatement(FRAMES_SQL);
        statement.setFetchSize(1_000);
        final ResultSet resultSet = statement.executeQuery();
        for (int i = 0; i < 1_000; i++) {
            Assert.assertTrue(resultSet.next());
        }
        CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
        try {
            connection.abort(Runnable::run);
            TestUtils.assertEventually(() -> Assert.assertEquals(0, engine.getBusyReaderCount()));
        } finally {
            CLOCK_OFFSET.set(0);
        }
    }

    // Two connections read their portals a batch at a time, in turn, with a pause after each batch:
    // each portal follows the re-arms of its own connection.
    private void assertInterleavedPortals(int port, String expectedFrames, String expectedContinued) throws Exception {
        try (
                Connection first = openPortalConnection(port);
                Connection second = openPortalConnection(port);
                PreparedStatement firstStatement = first.prepareStatement(FRAMES_SQL);
                PreparedStatement secondStatement = second.prepareStatement("SELECT g.k, g.v, d3.w FROM g JOIN d3 ON g.k = d3.k")
        ) {
            firstStatement.setFetchSize(1_000);
            secondStatement.setFetchSize(1_000);
            final StringSink firstRows = new StringSink();
            final StringSink secondRows = new StringSink();
            try (
                    ResultSet firstResult = firstStatement.executeQuery();
                    ResultSet secondResult = secondStatement.executeQuery()
            ) {
                boolean isFirstOpen = true;
                boolean isSecondOpen = true;
                while (isFirstOpen || isSecondOpen) {
                    if (isFirstOpen) {
                        isFirstOpen = readBatch(firstResult, 3, 1_000, firstRows);
                        CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    }
                    if (isSecondOpen) {
                        isSecondOpen = readBatch(secondResult, 3, 1_000, secondRows);
                        CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    }
                }
            } finally {
                CLOCK_OFFSET.set(0);
            }
            first.commit();
            second.commit();
            TestUtils.assertEquals(expectedFrames, firstRows);
            TestUtils.assertEquals(expectedContinued, secondRows);
        }
    }

    // Server time past the timeout within the third Execute: the latched function moves the clock
    // inside the first task of that Execute, and the next task's check times the query out, as the
    // serial join times out at its next check. The rollback leaves the connection usable, and the
    // statement reads every row again.
    private void assertServerTimeWithinLaterExecuteTimesOut(boolean isFiber, WorkerPoolMode queryPoolMode) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] expected = new String[1];
            withServer(false, isFiber, queryPoolMode, port -> {
                try (
                        Connection connection = getConnection(Mode.EXTENDED, port, true, 1);
                        PreparedStatement statement = connection.prepareStatement(RESIDUAL_SQL)
                ) {
                    expected[0] = readPaused(statement, Integer.MAX_VALUE);
                }
            });
            final AtomicBoolean isArmed = new AtomicBoolean();
            final AtomicBoolean isMoved = new AtomicBoolean();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isArmed.get() && isMoved.compareAndSet(false, true)) {
                        CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                    }
                    return true;
                }
            });
            withServer(true, isFiber, queryPoolMode, port -> {
                try (
                        Connection connection = openPortalConnection(port);
                        PreparedStatement statement = connection.prepareStatement(RESIDUAL_SQL)
                ) {
                    assertPlan(connection, RESIDUAL_SQL, "Hash Join workers:");
                    statement.setFetchSize(1_000);
                    long rows = 0;
                    try (ResultSet resultSet = statement.executeQuery()) {
                        // Two batches, with a pause after each; the third Execute then runs two
                        // frames' tasks.
                        while (rows < 2_000 && resultSet.next()) {
                            if (++rows % 1_000 == 0) {
                                CLOCK_OFFSET.addAndGet(2 * QUERY_TIMEOUT_MILLIS);
                            }
                        }
                        isArmed.set(true);
                        //noinspection StatementWithEmptyBody
                        while (resultSet.next()) {
                            rows++;
                        }
                        Assert.fail("expected the timeout");
                    } catch (PSQLException e) {
                        TestUtils.assertContains(e.getMessage(), "timeout, query aborted");
                    } finally {
                        CLOCK_OFFSET.set(0);
                    }
                    Assert.assertTrue(isMoved.get());
                    Assert.assertEquals(2_000, rows);
                    connection.rollback();
                    isArmed.set(false);
                    TestUtils.assertEquals(expected[0], readPaused(statement, 1_000));
                    connection.commit();
                }
                TestUtils.assertEventually(() -> Assert.assertEquals(0, engine.getBusyReaderCount()));
            });
        });
    }

    private void createTables() throws Exception {
        execute("""
                CREATE TABLE f AS (
                    SELECT (x % 100)::INT k, x v, (x % 41)::LONG l, ('s' || (x % 13))::SYMBOL s,
                        ((x - 1) * 7_200_000)::TIMESTAMP ts
                    FROM long_sequence(20_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("CREATE TABLE g AS (SELECT (x % 100)::INT k, x v FROM long_sequence(20_000))");
        execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, x * 10 w, ((x - 1) % 41)::LONG l FROM long_sequence(100))");
        execute("CREATE TABLE dh AS (SELECT (2 * x - 2)::INT k, x * 10 w FROM long_sequence(50))");
        execute("CREATE TABLE d3 AS (SELECT (x % 100)::INT k, x w FROM long_sequence(300))");
        execute("CREATE TABLE d2 AS (SELECT (x - 1)::LONG l, x * 100 w2 FROM long_sequence(41))");
        execute("CREATE TABLE ds AS (SELECT ('s' || (x - 1))::SYMBOL s, x * 1_000 w3 FROM long_sequence(13))");
        execute("""
                CREATE TABLE dr AS (
                    SELECT (x - 1)::INT k, x wr, ((x - 1) * 36_000_000)::TIMESTAMP ts FROM long_sequence(1_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("CREATE TABLE drr AS (SELECT (x % 200)::INT k, x wr FROM long_sequence(4_000))");
        execute("""
                CREATE TABLE dm AS (
                    SELECT (x % 100)::INT k, x w, ('s' || x)::STRING s, ((x - 1) * 36_000_000)::TIMESTAMP ts
                    FROM long_sequence(300)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
    }

    // Reads up to batches batches of batchRows rows, and returns false once the rows ran out.
    private boolean readBatch(ResultSet resultSet, int columnCount, int batchRows, StringSink rows) throws SQLException {
        for (int i = 0; i < batchRows; i++) {
            if (!resultSet.next()) {
                return false;
            }
            for (int c = 1; c <= columnCount; c++) {
                if (c > 1) {
                    rows.put(',');
                }
                rows.put(resultSet.getString(c));
            }
            rows.put('\n');
        }
        return true;
    }

    /**
     * Runs the code against a PG server whose connections run the parallel hash join or not, on
     * fibers of the network pool when asked, with a query pool of their own when asked; without one
     * the owner runs every task. The server's breakers take the clock that the test moves.
     */
    private void withServer(boolean isParallel, boolean isFiber, @Nullable WorkerPoolMode queryPoolMode, ServerCode code) throws Exception {
        final Port0PGConfiguration configuration = new Port0PGConfiguration() {
            @Override
            public SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
                return BREAKER_CONFIGURATION;
            }

            @Override
            public int getWorkerCount() {
                return 2;
            }

            @Override
            public boolean isFiberEnabled() {
                return isFiber;
            }
        };
        final TestWorkerPool queryPool = queryPoolMode == null
                ? null
                : new TestWorkerPool("query", WORKER_COUNT, Metrics.DISABLED, queryPoolMode);
        try {
            if (queryPool != null) {
                WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
                queryPool.start(LOG);
            }
            final TestWorkerPool networkPool = new TestWorkerPool(configuration);
            Assert.assertEquals(isFiber, networkPool.isFiberHost());
            try (
                    PGServer server = createPGWireServer(
                            configuration,
                            engine,
                            networkPool,
                            new DefaultPGCircuitBreakerRegistry(configuration, engine.getConfiguration()),
                            () -> {
                                final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT);
                                context.setParallelHashJoinEnabled(isParallel);
                                return context;
                            }
                    );
                    WorkerPool ignore = networkPool
            ) {
                Assert.assertNotNull(server);
                networkPool.start(LOG);
                for (int i = 0; i < 60_000 && !server.isListening(); i++) {
                    Os.sleep(1);
                }
                code.run(server.getPort());
            }
        } finally {
            if (queryPool != null) {
                queryPool.halt();
            }
        }
    }

    @FunctionalInterface
    private interface ServerCode {
        void run(int port) throws Exception;
    }
}
