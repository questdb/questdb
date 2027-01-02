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

package io.questdb.test;

import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.cutlass.http.client.Fragment;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.cutlass.http.client.Response;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cutlass.SqlConnectionFiberTask;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.mp.QueryDispatchGate;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.PGStatement;
import org.postgresql.util.PSQLException;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.tools.TestUtils.unchecked;

/**
 * Exercises the {@code wait_wal_table} function over PGWire and HTTP under
 * conditions where it MUST park its worker continuation: the engine's WAL apply
 * job is disabled at boot, so writerTxn cannot advance until
 * {@link TestUtils#drainWalQueue} drives a private apply job from the test thread.
 *
 * <p>Two scenarios per protocol:
 * <ul>
 *     <li>tiny query timeout; the wait never gets to apply, so the breaker trips
 *         on the next wake interval and the client sees an error.</li>
 *     <li>generous query timeout; another thread drives a manual WAL apply, which
 *         advances writerTxn, fires the waiter, the body resumes on a peer worker
 *         and returns true.</li>
 * </ul>
 */
public class ServerMainWaitWalTableTest extends AbstractBootstrapTest {
    private static final Log LOG = LogFactory.getLog(ServerMainWaitWalTableTest.class);

    @Before
    public void setUp() {
        super.setUp();
        unchecked(() -> createDummyConfiguration(
                PropertyKey.SHARED_WORKER_COUNT + "=1",
                PropertyKey.PG_WORKER_COUNT + "=1",
                // Tighter than the 1s production default: tests that rely on a
                // wake-cycle to observe timeout/disconnect should not stretch
                // out to a full second per cycle.
                PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL + "=100"
        ));
        dbPath.parent().$();
    }

    @Test
    public void testHashBuildDependencyReleasesOnlyPgSlot() throws Exception {
        assertBuildDependency("SELECT count(*) FROM (SELECT /*+ leading(a b) */ a.x, b.x FROM (SELECT x, x % 65536 k FROM long_sequence(8192)) a "
                + "LEFT JOIN (SELECT x, x % 65536 k FROM long_sequence(262144)) b ON a.k = b.k)", 32_768);
    }

    @Test
    public void testJoinChainSerialBuildSeesCancellationWhenItsOwnerResumes() throws Exception {
        // the random ON condition keeps the probe on one driver, the connection's owner, which waits with saved state
        // until the drivers of the build completed it, and a cancel reaches it when it resumes
        assertBuildDependency("SELECT count(*) FROM (SELECT a.x, b.x FROM (SELECT x, x % 65536 k FROM long_sequence(8192)) a "
                + "LEFT JOIN (SELECT x, x % 65536 k FROM long_sequence(262144)) b ON a.k = b.k AND a.x >= rnd_long(0, 1, 0))", 32_768);
    }

    @Test
    public void testSetBuildDependencyReleasesOnlyPgSlot() throws Exception {
        // the EXCEPT ALL awaits the build of its right side, which holds more copies of each key below 65_536 than its left
        assertBuildDependency("SELECT count(*), first(k) FROM (SELECT x % 131072 k FROM long_sequence(300000) "
                + "EXCEPT ALL SELECT x % 65536 k FROM long_sequence(262144))", 131_072, 65_536);
    }

    /**
     * Holds a worker of the shared query pool in the merge of the build of {@code sql}, so that the owner of the
     * connection waits for it, and asserts that the only slot of the PG workers serves another connection meanwhile and
     * that a cancel and a disconnect reach the waiting owner.
     */
    private void assertBuildDependency(String sql, int... expected) throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.PG_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
                put(PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "2");
                put(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "8");
                put(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "8");
            }})) {
                Assert.assertEquals(1, server.getConfiguration().getPGWireConfiguration().getWorkerCount());
                Assert.assertEquals(1, server.getConfiguration().getPGWireConfiguration().getFiberMaxLiveCount());
                final Set<SqlConnectionFiberTask<?>> owners = ConcurrentHashMap.newKeySet();
                QueryDispatchGate.install(server, request -> {
                    if (request.getTask() instanceof SqlConnectionFiberTask<?> owner) {
                        owners.add(owner);
                    }
                    return false;
                });
                server.start();
                final AtomicReference<HeldMerge> merge = new AtomicReference<>();
                final BatchTestHooks hooks = server.getEngine().getBatchTestHooks();
                hooks.setMergeObserver((build, task, tasks) -> {
                    final HeldMerge held = merge.get();
                    if (held != null) {
                        held.onMerge(tasks);
                    }
                });
                // the stop of a cancelled execution waits for the worker, which leaves then
                hooks.setStopWaitObserver(() -> {
                    final HeldMerge held = merge.get();
                    if (held != null) {
                        held.release.countDown();
                    }
                });
                try (Connection first = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                     Connection second = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                     Statement join = first.createStatement();
                     Statement other = second.createStatement();
                     ExecutorService clients = Executors.newFixedThreadPool(2)) {
                    try {
                        merge.set(new HeldMerge());
                        final Future<?> build = clients.submit(() -> {
                            try (ResultSet result = join.executeQuery(sql)) {
                                Assert.fail("expected cancelled build");
                            } catch (SQLException ex) {
                                TestUtils.assertContains(ex.getMessage(), "cancel");
                            }
                        });
                        final SqlConnectionFiberTask<?> waiting = awaitBuildWait(merge.get(), owners);
                        final Future<Integer> independent = clients.submit(() -> {
                            try (ResultSet result = other.executeQuery("SELECT 19")) {
                                Assert.assertTrue(result.next());
                                return result.getInt(1);
                            }
                        });
                        Assert.assertEquals(19, (int) independent.get(5, TimeUnit.SECONDS));
                        // the wait wakes at each interval to check the circuit breaker, which finds the disconnect
                        // below, and registers again while its build is held: read it as one that comes back
                        TestUtils.assertEventually(() -> Assert.assertTrue("build dependency still pending", waiting.hasTaskWait()), 5);
                        Assert.assertFalse(build.isDone());
                        join.cancel();
                        build.get(5, TimeUnit.SECONDS);
                        Assert.assertFalse(waiting.hasTaskWait());
                        try (Connection dropped = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES)) {
                            merge.set(new HeldMerge());
                            final Future<?> disconnected = clients.submit(() -> {
                                try (Statement statement = dropped.createStatement(); ResultSet result = statement.executeQuery(sql)) {
                                    Assert.fail("expected disconnected build");
                                } catch (SQLException ignored) {
                                    Assert.assertTrue(dropped.isClosed());
                                }
                                return null;
                            });
                            final SqlConnectionFiberTask<?> dropping = awaitBuildWait(merge.get(), owners);
                            final var registry = server.getEngine().getQueryRegistry();
                            final LongList ids = new LongList();
                            registry.getEntryIds(ids);
                            long queryId = -1;
                            for (int i = 0; i < ids.size(); i++) {
                                final var entry = registry.getEntry(ids.getQuick(i));
                                if (entry != null && Chars.equals(sql, entry.getQuery())) {
                                    queryId = ids.getQuick(i);
                                    break;
                                }
                            }
                            Assert.assertTrue(queryId >= 0);
                            final long id = queryId;
                            dropped.abort(Runnable::run);
                            disconnected.get(5, TimeUnit.SECONDS);
                            TestUtils.assertEventually(() -> Assert.assertNull(registry.getEntry(id)), 5);
                            Assert.assertFalse(dropping.hasTaskWait());
                        }
                    } finally {
                        merge.getAndSet(null).release.countDown();
                    }
                    try (ResultSet result = join.executeQuery(sql)) {
                        Assert.assertTrue(result.next());
                        for (int i = 0; i < expected.length; i++) {
                            Assert.assertEquals(expected[i], result.getInt(i + 1));
                        }
                        Assert.assertFalse(result.next());
                    }
                }
            }
        });
    }

    /**
     * Waits for the owner that awaits its build and returns it. The owner's wait clears for a moment at each wake
     * interval, so the owner found waiting is the one the same check returns.
     */
    private static SqlConnectionFiberTask<?> awaitBuildWait(HeldMerge merge, Set<SqlConnectionFiberTask<?>> owners) throws Exception {
        Assert.assertTrue("no driver merges the build", merge.held.await(10, TimeUnit.SECONDS));
        final AtomicReference<SqlConnectionFiberTask<?>> waiting = new AtomicReference<>();
        TestUtils.assertEventually(() -> {
            waiting.set(owners.stream().filter(SqlConnectionFiberTask::hasTaskWait).findFirst().orElse(null));
            Assert.assertNotNull("connection owner must await its build", waiting.get());
        }, 5);
        return waiting.get();
    }

    @Test
    public void testBatchNestedOpenWaitSuspends() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
            }})) {
                server.start();
                try (
                        Connection connection = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement setup = connection.createStatement();
                        ExecutorService clients = Executors.newFixedThreadPool(1)
                ) {
                    setup.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    setup.execute("insert into foo values (0)");
                    final SeqTxnTracker tracker = server.getEngine().getTableSequencerAPI().getTxnTracker(server.getEngine().verifyTableName("foo"));
                    final long registered = tracker.getWaiterRegistrationCount();
                    // a scalar sub-query reads its own cursor, whose open waits: the reader passes the wait to the
                    // connection, which resumes the query once the WAL target is applied
                    final Future<String> waiting = clients.submit(() -> batchQuery("pg", connection, "select x from long_sequence(5) "
                            + "where x <= (select max(x) from (select x from long_sequence(5) limit case when wait_wal_table('foo') then 3 else 1 end))"));
                    awaitWaiterRegistered(server, "foo", registered + 1);
                    Assert.assertFalse(waiting.isDone());
                    TestUtils.drainWalQueue(server.getEngine());
                    Assert.assertEquals("1,2,3,", waiting.get(10, TimeUnit.SECONDS));
                }
            }
        });
    }

    @Test
    public void testBatchOpenWaitKeepsPipelineOrder() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
            }})) {
                server.start();
                final Properties simple = new Properties();
                simple.putAll(PG_CONNECTION_PROPERTIES);
                simple.setProperty("preferQueryMode", "simple");
                try (
                        Connection setupConnection = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement setup = setupConnection.createStatement();
                        ExecutorService clients = Executors.newFixedThreadPool(1)
                ) {
                    setup.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    setup.execute("create table t as (select x id, timestamp_sequence(0, 1000000) ts from long_sequence(5)) timestamp(ts) partition by day bypass wal");
                    final SeqTxnTracker tracker = server.getEngine().getTableSequencerAPI().getTxnTracker(server.getEngine().verifyTableName("foo"));
                    // the first statement's open waits before it opens t: the statements after it in the pipeline run once
                    // its open completes, as legacy's do, so it reads t without their rows, and now() is its own; the
                    // second input waits for a sub-query that its scan's bound reads, whose own open waits
                    final String[] waitingInputs = {
                            "(select x from long_sequence(1) limit case when wait_wal_table('foo') then 1 end) a",
                            "(select id from t where ts >= (select max(ts) from t where id in (case when wait_wal_table('foo') then 1 else 9 end, 2)) limit 1) a"
                    };
                    long rowCount = 5;
                    for (Properties properties : new Properties[]{PG_CONNECTION_PROPERTIES, simple}) {
                        try (Connection connection = DriverManager.getConnection(PG_CONNECTION_URI, properties)) {
                            for (int i = 0; i < 2 * waitingInputs.length; i++) {
                                setup.execute("insert into foo values (0)");
                                final long registered = tracker.getWaiterRegistrationCount();
                                final String waiting = waitingInputs[i / 2];
                                final boolean isInsert = i % 2 == 0;
                                final String sql = isInsert
                                        ? "select count() from " + waiting + " cross join t b; insert into t values (100, '1970-01-02')"
                                        : "select now() from " + waiting + "; select now() from long_sequence(1)";
                                final Future<long[]> results = clients.submit(() -> {
                                    try (Statement statement = connection.createStatement()) {
                                        Assert.assertTrue(statement.execute(sql));
                                        final long[] values = new long[2];
                                        try (ResultSet result = statement.getResultSet()) {
                                            Assert.assertTrue(result.next());
                                            values[0] = isInsert ? result.getLong(1) : result.getTimestamp(1).getTime();
                                        }
                                        if (isInsert) {
                                            Assert.assertFalse(statement.getMoreResults());
                                            values[1] = statement.getUpdateCount();
                                        } else {
                                            Assert.assertTrue(statement.getMoreResults());
                                            try (ResultSet result = statement.getResultSet()) {
                                                Assert.assertTrue(result.next());
                                                values[1] = result.getTimestamp(1).getTime();
                                            }
                                        }
                                        return values;
                                    }
                                });
                                awaitWaiterRegistered(server, "foo", registered + 1);
                                // a millisecond passes while the open waits, so the next statement's time differs
                                final long waitStart = System.currentTimeMillis();
                                TestUtils.assertEventually(() -> Assert.assertTrue(System.currentTimeMillis() > waitStart + 1), 10);
                                TestUtils.drainWalQueue(server.getEngine());
                                final long[] values = results.get(10, TimeUnit.SECONDS);
                                if (isInsert) {
                                    Assert.assertEquals(rowCount++, values[0]);
                                    Assert.assertEquals(1, values[1]);
                                } else if (properties == simple) {
                                    // a simple query fixes now() once for all its statements
                                    Assert.assertEquals(values[0], values[1]);
                                } else {
                                    // each Execute fixes now() for its statement, the second one's after the first one's open
                                    Assert.assertTrue(values[0] + " < " + values[1], values[0] < values[1]);
                                }
                            }
                            // an open that fails after its wait fails its Execute with the error the same open raises
                            // without a wait, and the connection serves the next query
                            final String failing = "select x from long_sequence(5) limit case when wait_wal_table('foo') then -3 end, 5";
                            final String expected = failure(connection, failing);
                            TestUtils.assertContains(expected, "LIMIT <negative>, <positive> is not allowed");
                            setup.execute("insert into foo values (0)");
                            final long registered = tracker.getWaiterRegistrationCount();
                            final Future<String> failed = clients.submit(() -> failure(connection, failing));
                            awaitWaiterRegistered(server, "foo", registered + 1);
                            TestUtils.drainWalQueue(server.getEngine());
                            Assert.assertEquals(expected, failed.get(10, TimeUnit.SECONDS));
                            Assert.assertEquals("19,", batchQuery("pg", connection, "select 19L x"));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBatchOpenWaitReleasesOnlyConnectionSlot() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
                put(PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
            }})) {
                server.start();
                final Properties simple = new Properties();
                simple.putAll(PG_CONNECTION_PROPERTIES);
                simple.setProperty("preferQueryMode", "simple");
                try (
                        Connection first = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Connection second = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Connection simpleFirst = DriverManager.getConnection(PG_CONNECTION_URI, simple);
                        Statement setup = second.createStatement();
                        ExecutorService clients = Executors.newFixedThreadPool(2)
                ) {
                    setup.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    setup.execute("create table days as (select x id, timestamp_sequence(0, 86400000000L) ts from long_sequence(5))"
                            + " timestamp(ts) partition by day bypass wal");
                    setup.execute("create table keyed as (select x id, ('k' || x)::symbol k, timestamp_sequence(0, 86400000000L) ts"
                            + " from long_sequence(5)), index(k) timestamp(ts) partition by day bypass wal");
                    final SeqTxnTracker tracker = server.getEngine().getTableSequencerAPI().getTxnTracker(server.getEngine().verifyTableName("foo"));
                    final String waits = "case when wait_wal_table('foo') then ";
                    // each query returns 1 to 5 once the WAL of foo is applied, and waits for it when its cursor opens
                    final String limit = "select x from long_sequence(5) limit " + waits + "5 else 3 end";
                    final String in = "select x from long_sequence(5) where x in (" + waits + "1 else 9 end, 2, 3, 4, 5)";
                    final String interval = "select id from days where ts >= " + waits + "0::timestamp end";
                    final String sampleBy = "select id from (select ts, max(id) id from days sample by 1d from " + waits + "0::timestamp end)";
                    // a SYMBOL column, whose symbol table QWP reads before the rows of each batch
                    final String symbols = "select x, ('s' || x)::symbol s from long_sequence(5) limit " + waits + "5 end";
                    final String window = "select x + first_value(" + waits + "0L end) over (order by x rows between current row and 1 following) "
                            + "from long_sequence(5)";
                    // the build input of a join opens as a step of the cursor's open
                    final String crossJoin = "select a.x from long_sequence(5) a cross join (select x from long_sequence(5) limit " + waits + "1 end) b";
                    // a table function's argument, an open that reads a sub-query, a sub-query whose own open waits, a
                    // join's ON residual and the order-sensitive chain an aggregate reads
                    final String argument = "select x from long_sequence(" + waits + "5 end)";
                    final String subquery = "select x from long_sequence(5) where x <= (select max(x) from long_sequence(5)) and x in ("
                            + waits + "1 else 9 end, 2, 3, 4, 5)";
                    final String nested = "select x from long_sequence(5) where x <= (select max(x) from long_sequence(5) where x in ("
                            + waits + "1 else 9 end, 2, 3, 4, 5))";
                    final String residual = "select a.x from long_sequence(5) a left join long_sequence(5) b on a.x = b.x and a.x + b.x in ("
                            + waits + "2 else 0 end, 4, 6, 8, 10) order by a.x";
                    final String fused = "select count() + 4 from (select rnd_int(1, 2, 0) * 0 + x r from long_sequence(5)) where r in ("
                            + waits + "1 else 9 end, 2, 3, 4, 5)";
                    // a scan's sub-query bound and the keys of an index read, which read a sub-query whose own open waits
                    // and keep no row of it
                    final String scanBound = "select id from days where ts >= (select min(ts) from days where id in (" + waits + "1 else 9 end, 2, 3, 4, 5))";
                    final String keys = "select id from keyed where k in (select k from keyed where id in (" + waits + "1 else 9 end, 2, 3, 4, 5))";
                    for (String[] query : new String[][]{{"pg", limit}, {"pg", in}, {"pg", interval}, {"pg", sampleBy}, {"pg", window}, {"pg", crossJoin},
                            {"pg", argument}, {"pg", subquery}, {"pg", nested}, {"pg", residual}, {"pg", fused, "9,"}, {"pg", scanBound}, {"pg", keys},
                            {"simple", limit}, {"simple", scanBound}, {"/exec", limit}, {"/exec", interval}, {"/exec", argument}, {"/exec", subquery},
                            {"/exec", residual}, {"/exec", scanBound}, {"/exec", keys}, {"/exp", limit}, {"/exp", in}, {"/exp", nested}, {"/exp", keys},
                            {"qwp", limit}, {"qwp", sampleBy}, {"qwp", symbols}, {"qwp", argument}, {"qwp", subquery}, {"qwp", nested},
                            {"qwp", residual}, {"qwp", fused, "9,"}, {"qwp", scanBound}, {"qwp", keys}}) {
                        final String protocol = query[0];
                        setup.execute("insert into foo values (0)");
                        final long registered = tracker.getWaiterRegistrationCount();
                        final Future<String> waiting = clients.submit(() -> protocol.equals("simple")
                                ? batchQuery("pg", simpleFirst, query[1]) : batchQuery(protocol, first, query[1]));
                        try {
                            awaitWaiterRegistered(server, "foo", registered + 1);
                            final Future<String> probe = clients.submit(() -> batchQuery(protocol.equals("simple") ? "pg" : protocol, second, "select 19L x"));
                            TestUtils.assertContains(probe.get(5, TimeUnit.SECONDS), "19");
                            Assert.assertFalse(waiting.isDone());
                        } finally {
                            TestUtils.drainWalQueue(server.getEngine());
                        }
                        final String rows = waiting.get(10, TimeUnit.SECONDS);
                        switch (protocol) {
                            case "/exec" -> TestUtils.assertContains(rows, "\"dataset\":[[1],[2],[3],[4],[5]]");
                            case "/exp" -> TestUtils.assertContains(rows.replace("\r", ""), "1\n2\n3\n4\n5\n");
                            default -> Assert.assertEquals(query[1], query.length > 2 ? query[2] : "1,2,3,4,5,", rows);
                        }
                    }
                    // a prepared statement executed twice waits at each execution's open, with the bind values of each
                    try (PreparedStatement statement = first.prepareStatement("select x from long_sequence(5) limit " + waits + "? else 3 end")) {
                        statement.unwrap(PGStatement.class).setPrepareThreshold(1);
                        for (int bound = 4; bound <= 5; bound++) {
                            setup.execute("insert into foo values (0)");
                            final long registered = tracker.getWaiterRegistrationCount();
                            statement.setLong(1, bound);
                            final Future<String> waiting = clients.submit(() -> {
                                final StringBuilder rows = new StringBuilder();
                                try (ResultSet result = statement.executeQuery()) {
                                    while (result.next()) {
                                        rows.append(result.getLong(1)).append(',');
                                    }
                                }
                                return rows.toString();
                            });
                            try {
                                awaitWaiterRegistered(server, "foo", registered + 1);
                                TestUtils.assertContains(clients.submit(() -> batchQuery("pg", second, "select 19L x")).get(5, TimeUnit.SECONDS), "19");
                                Assert.assertFalse(waiting.isDone());
                            } finally {
                                TestUtils.drainWalQueue(server.getEngine());
                            }
                            Assert.assertEquals(bound == 4 ? "1,2,3,4," : "1,2,3,4,5,", waiting.get(10, TimeUnit.SECONDS));
                        }
                    }
                    // a sleep the open waits for releases the slot too
                    final Future<String> sleeping = clients.submit(() -> batchQuery("pg", first, "select x from long_sequence(5) cross join sleep(2)"));
                    TestUtils.assertEventually(() -> Assert.assertTrue(server.getEngine().getTimerShards().size() > 0), 10);
                    TestUtils.assertContains(clients.submit(() -> batchQuery("pg", second, "select 19L x")).get(5, TimeUnit.SECONDS), "19");
                    Assert.assertFalse(sleeping.isDone());
                    Assert.assertEquals("1,2,3,4,5,", sleeping.get(10, TimeUnit.SECONDS));
                    // cancelling a pending open fails the query and releases it, and the connection serves the next query
                    for (String sql : new String[]{limit, argument, nested, scanBound, keys}) {
                        setup.execute("insert into foo values (0)");
                        final long registered = tracker.getWaiterRegistrationCount();
                        try (Statement statement = first.createStatement()) {
                            final Future<String> cancelled = clients.submit(() -> {
                                try (ResultSet ignore = statement.executeQuery(sql)) {
                                    return "completed";
                                } catch (PSQLException e) {
                                    return e.getMessage();
                                }
                            });
                            awaitWaiterRegistered(server, "foo", registered + 1);
                            statement.cancel();
                            TestUtils.assertContains(sql, cancelled.get(10, TimeUnit.SECONDS), "cancelled by user");
                        }
                        Assert.assertEquals("19,", batchQuery("pg", first, "select 19L x"));
                        TestUtils.drainWalQueue(server.getEngine());
                        Assert.assertEquals(sql, "1,2,3,4,5,", batchQuery("pg", first, sql));
                    }
                    // a QWP CANCEL of a pending open ends its query, and the connection serves the next one
                    for (String sql : new String[]{limit, scanBound, keys}) {
                        setup.execute("insert into foo values (0)");
                        final long qwpRegistered = tracker.getWaiterRegistrationCount();
                        try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                            client.connect();
                            final Future<Byte> status = clients.submit(() -> {
                                final byte[] code = {-1};
                                client.execute(sql, new QwpColumnBatchHandler() {
                                    @Override
                                    public void onBatch(QwpColumnBatch batch) {
                                    }

                                    @Override
                                    public void onEnd(long total) {
                                        Assert.fail("cancelled query reached RESULT_END");
                                    }

                                    @Override
                                    public void onError(byte error, String message) {
                                        code[0] = error;
                                    }
                                });
                                return code[0];
                            });
                            try {
                                awaitWaiterRegistered(server, "foo", qwpRegistered + 1);
                                client.cancel();
                                Assert.assertEquals(sql, QwpConstants.STATUS_CANCELLED, status.get(5, TimeUnit.SECONDS).byteValue());
                                Assert.assertEquals("19,", qwpRows(client, "select 19L x"));
                            } finally {
                                TestUtils.drainWalQueue(server.getEngine());
                            }
                            Assert.assertEquals(sql, "1,2,3,4,5,", qwpRows(client, sql));
                        }
                    }
                    // a client that disconnects while the open waits for the sub-query's open releases the query, the
                    // sub-query's cursor that the open holds and the table it reads, and the server serves the next query
                    for (String sql : new String[]{scanBound, keys}) {
                        for (String protocol : new String[]{"pg", "/exec", "qwp"}) {
                            setup.execute("insert into foo values (0)");
                            final long registered = tracker.getWaiterRegistrationCount();
                            disconnectPendingOpen(server, protocol, sql, clients, registered + 1);
                            Assert.assertEquals(sql, "19,", batchQuery("pg", second, "select 19L x"));
                            TestUtils.drainWalQueue(server.getEngine());
                            Assert.assertEquals(sql, "1,2,3,4,5,", batchQuery(protocol.equals("/exec") ? "pg" : protocol, first, sql));
                        }
                    }
                }
                Assert.assertEquals(0, server.getEngine().getTimerShards().size());
            }
        });
    }

    @Test
    public void testBatchOpenWaitTimesOut() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "300ms");
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
            }})) {
                server.start();
                try (
                        Connection first = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Connection second = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement setup = second.createStatement();
                        ExecutorService clients = Executors.newFixedThreadPool(2)
                ) {
                    setup.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    setup.execute("insert into foo values (0)");
                    final SeqTxnTracker tracker = server.getEngine().getTableSequencerAPI().getTxnTracker(server.getEngine().verifyTableName("foo"));
                    final long registered = tracker.getWaiterRegistrationCount();
                    final String sql = "select x from long_sequence(5) limit case when wait_wal_table('foo') then 5 else 3 end";
                    final long started = System.currentTimeMillis();
                    final Future<String> timedOut = clients.submit(() -> {
                        try (Statement statement = first.createStatement(); ResultSet ignore = statement.executeQuery(sql)) {
                            return "completed";
                        } catch (PSQLException e) {
                            return e.getMessage();
                        }
                    });
                    awaitWaiterRegistered(server, "foo", registered + 1);
                    // the breaker's timeout applies while the open is pending, and the wait holds no slot meanwhile
                    TestUtils.assertContains(clients.submit(() -> batchQuery("pg", second, "select 19L x")).get(5, TimeUnit.SECONDS), "19");
                    TestUtils.assertContains(timedOut.get(10, TimeUnit.SECONDS), "timeout, query aborted");
                    Assert.assertTrue(System.currentTimeMillis() - started >= 300);
                    Assert.assertEquals("19,", batchQuery("pg", first, "select 19L x"));
                    TestUtils.drainWalQueue(server.getEngine());
                    Assert.assertEquals("1,2,3,4,5,", batchQuery("pg", first, sql));
                }
            }
        });
    }

    @Test
    public void testBatchWalWaitReleasesOnlyConnectionSlot() throws Exception {
        assertMemoryLeak(() -> {
            try (ServerMain server = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
                put(PropertyKey.HTTP_WORKER_FIBER_MAX_RETAINED.getEnvVarName(), "1");
                put(PropertyKey.SHARED_QUERY_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_LIVE.getEnvVarName(), "1");
            }})) {
                server.start();
                Assert.assertEquals(1, server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime().getMaxLiveFiberCount());
                try (
                        Connection first = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Connection second = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement setup = second.createStatement();
                        ExecutorService clients = Executors.newFixedThreadPool(2)
                ) {
                    setup.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    final SeqTxnTracker tracker = server.getEngine().getTableSequencerAPI().getTxnTracker(server.getEngine().verifyTableName("foo"));
                    final String sql = "select x from long_sequence(5) where x != 3 or wait_wal_table('foo')";
                    setup.execute("create table sweep_l as (select x id,timestamp_sequence(0,86400000000L) ts from long_sequence(5))"
                            + " timestamp(ts) partition by day bypass wal");
                    setup.execute("create table sweep_r as (select x id,timestamp_sequence(0,86400000000L) ts from long_sequence(5))"
                            + " timestamp(ts) partition by day bypass wal");
                    final String sweep = "select l.id*s.v x from sweep_l l asof join "
                            + "(select ts,1L+id%1 v from sweep_r where id<3 or wait_wal_table('foo')) s";
                    final String scalar = "select x from long_sequence(5) where x!=3 or "
                            + "cast(x as timestamp)=(select cast(3L as timestamp) from long_sequence(1) where wait_wal_table('foo'))";
                    final String shared = "select o.total from (select x, sum(x) total from long_sequence(5)"
                            + " where wait_wal_table('foo') group by x) o"
                            + " join lateral (select count() c from long_sequence(5) k where k.x<=o.total) l on true"
                            + " join lateral (select count() c from long_sequence(5) k where k.x<o.total) r on true"
                            + " where l.c+r.c>0 order by o.total";
                    try (ResultSet plan = setup.executeQuery("explain " + shared)) {
                        final StringBuilder text = new StringBuilder();
                        while (plan.next()) {
                            text.append(plan.getString(1)).append('\n');
                        }
                        TestUtils.assertContains(text, "Shared Result #1");
                        TestUtils.assertContains(text, "Shared Read #1");
                    }
                    final String aggregate = "select sum(case when x=1 or wait_wal_table('foo') then x else 0L end) from long_sequence(5) group by x order by 1";
                    final String window = "select max(case when x!=3 or wait_wal_table('foo') then x else 0L end) "
                            + "over (order by x rows between unbounded preceding and current row) from long_sequence(5)";
                    final String lag = "select lag(case when x!=3 or wait_wal_table('foo') then x+1 else 0L end, 1, 1L) "
                            + "over (order by x) from long_sequence(5)";
                    final String decimalWindow = "select cast(max(cast(case when x!=3 or wait_wal_table('foo') then x else 0L end as decimal(30,0))) "
                            + "over (partition by x/3 order by x rows between 1 preceding and current row) as long) from long_sequence(5)";
                    final String movingValue = "select last_value(case when x!=3 or wait_wal_table('foo') then x else 0L end) "
                            + "over (partition by x/3 order by x rows between 1 preceding and current row) from long_sequence(5)";
                    // positions whose operators cannot repeat a call that waits: a stage ahead of the window computes the
                    // arguments that wait, and the aggregates and the window join repeat the call
                    final String distinct = "select x + count_distinct(case when x!=3 or wait_wal_table('foo') then x end) - 1 "
                            + "from long_sequence(5) group by x order by 1";
                    final String bucketed = "select sum(case when x!=3 or wait_wal_table('foo') then x else 0L end) "
                            + "from (select x, x::timestamp ts from long_sequence(5)) timestamp(ts) sample by 1U align to first observation";
                    final String partitioned = "select row_number() over (partition by case when x!=3 or wait_wal_table('foo') then x else 0L end % 1 "
                            + "order by x) from long_sequence(5)";
                    final String following = "select case when s > 0 then f end from (select x, sum(case when x!=3 or wait_wal_table('foo') then x else 0L end) "
                            + "over (order by x) s, first_value(x) over (order by x rows between current row and 1 following) f from long_sequence(5))";
                    final String windowJoin = "select l.id, sum(case when l.id!=3 or wait_wal_table('foo') then s.id end) from sweep_l l "
                            + "window join sweep_r s on (id) range between 1 hour preceding and 1 hour following";
                    // aggregates that repeat the call a wait interrupts: over grouping sets, under a key that waits, in
                    // buckets, over an order-sensitive chain and in a window join; a key fixed for the execution groups
                    // nothing, so the projection above the aggregate computes it, and waits
                    final String groupingSets = "select x from (select x, last(case when x!=3 or wait_wal_table('foo') then x::varchar end) l "
                            + "from long_sequence(5) group by grouping sets ((x), ())) where l::long = x order by x";
                    final String waitingKey = "select x from (select x>0 and wait_wal_table('foo') b, x, count() c from long_sequence(5) group by b, x) order by x";
                    final String fixedKey = "select case when b then x end from (select wait_wal_table('foo') b, x, count() c from long_sequence(5) group by b, x) order by 1";
                    final String firstText = "select first(case when x!=3 or wait_wal_table('foo') then x::varchar end)::long "
                            + "from (select x, x::timestamp ts from long_sequence(5)) timestamp(ts) sample by 1U align to first observation";
                    final String lazy = "select x, last(r) from (select x, case when x!=3 or wait_wal_table('foo') then rnd_int() end r "
                            + "from long_sequence(5)) group by x order by x";
                    final String windowJoinText = "select last(case when l.id!=3 or wait_wal_table('foo') then s.id::varchar end)::long from sweep_l l "
                            + "window join sweep_r s on (id) range between 1 hour preceding and 1 hour following";
                    for (String[] query : new String[][]{{"pg", shared}, {"pg", sql}, {"/exec", sql}, {"/exp", sql}, {"qwp", sql},
                            {"pg", sweep}, {"pg", scalar}, {"pg", aggregate}, {"pg", window}, {"pg", lag}, {"/exec", lag}, {"qwp", lag}, {"pg", decimalWindow}, {"pg", movingValue},
                            {"pg", distinct}, {"pg", bucketed}, {"pg", partitioned}, {"pg", following}, {"pg", windowJoin},
                            {"pg", groupingSets}, {"pg", waitingKey}, {"pg", fixedKey}, {"pg", firstText}, {"pg", lazy}, {"pg", windowJoinText}}) {
                        final String protocol = query[0];
                        setup.execute("insert into foo values (0)");
                        final long registered = tracker.getWaiterRegistrationCount();
                        final Future<String> waiting = clients.submit(() -> batchQuery(protocol, first, query[1]));
                        try {
                            awaitWaiterRegistered(server, "foo", registered + 1);
                            final Future<String> probe = clients.submit(() -> batchQuery(protocol, second, "select 19L x"));
                            TestUtils.assertContains(probe.get(5, TimeUnit.SECONDS), "19");
                            Assert.assertFalse(waiting.isDone());
                        } finally {
                            TestUtils.drainWalQueue(server.getEngine());
                        }
                        final String rows = waiting.get(10, TimeUnit.SECONDS);
                        switch (protocol) {
                            case "/exec" -> TestUtils.assertContains(rows, "\"dataset\":[[1],[2],[3],[4],[5]]");
                            case "/exp" -> TestUtils.assertContains(rows.replace("\r", ""), "1\n2\n3\n4\n5\n");
                            default -> Assert.assertEquals("1,2,3,4,5,", rows);
                        }
                    }
                    for (String limit : new String[]{"4,5", "1,2"}) {
                        setup.execute("insert into foo values (0)");
                        final long registered = tracker.getWaiterRegistrationCount();
                        final Future<String> waiting = clients.submit(() -> httpRows("/exec", sql, limit));
                        try {
                            awaitWaiterRegistered(server, "foo", registered + 1);
                            Assert.assertFalse(waiting.isDone());
                        } finally {
                            TestUtils.drainWalQueue(server.getEngine());
                        }
                        final String expected = limit.equals("4,5") ? "[[4],[5]]" : "[[1],[2]]";
                        TestUtils.assertContains(waiting.get(5, TimeUnit.SECONDS), "\"dataset\":" + expected + ",\"count\":5");
                    }
                    for (String cancelSql : new String[]{sql, shared}) {
                        setup.execute("insert into foo values (0)");
                        final long registered = tracker.getWaiterRegistrationCount();
                        try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                            client.connect();
                            final Future<Byte> cancelled = clients.submit(() -> {
                                final byte[] status = {-1};
                                client.execute(cancelSql, new QwpColumnBatchHandler() {
                                    @Override
                                    public void onBatch(QwpColumnBatch batch) {
                                    }

                                    @Override
                                    public void onEnd(long total) {
                                        Assert.fail("cancelled query reached RESULT_END");
                                    }

                                    @Override
                                    public void onError(byte code, String message) {
                                        status[0] = code;
                                    }
                                });
                                return status[0];
                            });
                            try {
                                awaitWaiterRegistered(server, "foo", registered + 1);
                                client.cancel();
                                Assert.assertEquals(QwpConstants.STATUS_CANCELLED, cancelled.get(5, TimeUnit.SECONDS).byteValue());
                                Assert.assertEquals("19,", qwpRows(client, "select 19L x"));
                            } finally {
                                TestUtils.drainWalQueue(server.getEngine());
                            }
                            Assert.assertEquals("1,2,3,4,5,", qwpRows(client, cancelSql));
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 240_000)
    public void testFuzzConcurrentWaitWalTable() throws Exception {
        assertMemoryLeak(() -> {
            // Concurrency / load test for wait_wal_table. Spawns many client threads
            // against a server with multiple workers and timer shards, each running
            // a randomly-chosen scenario:
            //   - happy wait that resolves via the periodic drainWalQueue;
            //   - fast path: wait_wal_table('t', N) with N <= writerTxn (no waiter
            //     registered);
            //   - stmt.cancel mid-wait (PG cancel request trips the breaker);
            //   - connection drop mid-wait (broken FD trips the breaker);
            //   - HTTP /exec happy wait;
            //   - multi-waiter notifyOnDrop terminal: K helpers parked, then DROP;
            //   - multi-waiter setSuspended terminal: K helpers parked, then suspend.
            // Background drainer + inserter threads keep the shared tracker hot, so
            // concurrent fireWaiters vs registerWaiter races and the fiber
            // run queue are exercised throughout. The shard
            // count is set to >= 2 so register() distribution and concurrent timer
            // threads contend on different shards; the worker count is >= 2 so two
            // parked waits can each be on a different carrier.
            // The two terminal scenarios are the explicit gap closures: until now,
            // notifyOnDrop / setSuspended were only validated with a single waiter.
            Rnd rnd = TestUtils.generateRandom(LOG);
            long seed1 = rnd.getSeed1();
            long seed0 = rnd.getSeed0();

            final int workerCount = 2;
            final int timerShardCount = 2;
            final int clientThreads = 24;
            final int iterationsPerThread = 4;

            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.SHARED_WORKER_COUNT.getEnvVarName(), String.valueOf(workerCount));
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), String.valueOf(workerCount));
                put(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), String.valueOf(workerCount));
                put(PropertyKey.CAIRO_TIMER_SHARDS.getEnvVarName(), String.valueOf(timerShardCount));
                // WAL apply disabled: writerTxn only advances via the drainer thread
                // below, so wait_wal_table actually parks rather than fast-pathing.
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                // Sanity: server bootstrapped the requested number of timer shards.
                Assert.assertNotNull(serverMain.getEngine().getTimerShards());

                // Bootstrap the shared table that the bulk of the scenarios target.
                try (
                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = conn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE shared (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO shared VALUES ('2024-01-01T00:00:00.000000Z', 0)");
                }

                final AtomicBoolean stopBackground = new AtomicBoolean();
                // Drainer: periodically advance writerTxn via a manual apply. Without
                // this the implicit-target wait would only end via the wake-cycle
                // breaker check (timeout / cancel / disconnect).
                Thread drainer = new Thread(() -> {
                    try {
                        while (!stopBackground.get()) {
                            try {
                                TestUtils.drainWalQueue(serverMain.getEngine());
                                Thread.sleep(20);
                            } catch (Throwable ignored) {
                            }
                        }
                    } finally {
                        Path.clearThreadLocals();
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    }
                }, "wait-fuzz-drainer");
                drainer.setDaemon(true);
                drainer.start();

                // Inserter: continually advance seqTxn on the shared table. Combined
                // with the drainer this yields a moving target: implicit-form waits
                // capture seqTxn at compile time, then race the drainer's
                // updateWriterTxns -> fireWaiters against their own registerWaiter.
                Thread inserter = new Thread(() -> {
                    int rowId = 1;
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        while (!stopBackground.get()) {
                            try {
                                stmt.execute("INSERT INTO shared VALUES ('2024-01-01T00:00:00.000000Z', " + (rowId++) + ")");
                                Thread.sleep(10);
                            } catch (Throwable ignored) {
                            }
                        }
                    } catch (Throwable ignored) {
                    }
                }, "wait-fuzz-inserter");
                inserter.setDaemon(true);
                inserter.start();

                final CyclicBarrier startGate = new CyclicBarrier(clientThreads);
                final CountDownLatch doneLatch = new CountDownLatch(clientThreads);
                final AtomicInteger happyCount = new AtomicInteger();
                final AtomicInteger fastPathCount = new AtomicInteger();
                final AtomicInteger cancelledCount = new AtomicInteger();
                final AtomicInteger droppedCount = new AtomicInteger();
                final AtomicInteger httpCount = new AtomicInteger();
                final AtomicInteger dropTerminalCount = new AtomicInteger();
                final AtomicInteger suspendTerminalCount = new AtomicInteger();
                final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

                for (int i = 0; i < clientThreads; i++) {
                    final long threadSeed1 = rnd.nextLong();
                    final long threadSeed2 = rnd.nextLong();
                    final int threadId = i;
                    Thread t = new Thread(() -> {
                        Rnd tr = new Rnd(threadSeed1, threadSeed2);
                        try {
                            startGate.await();
                            for (int j = 0; j < iterationsPerThread; j++) {
                                int scenario = tr.nextInt(7);
                                try {
                                    switch (scenario) {
                                        case 0:
                                            runHappyWaitFuzz(happyCount);
                                            break;
                                        case 1:
                                            runFastPathSeqTxnFuzz(fastPathCount);
                                            break;
                                        case 2:
                                            runCancelledWaitFuzz(tr, cancelledCount);
                                            break;
                                        case 3:
                                            runDroppedConnectionWaitFuzz(tr, droppedCount);
                                            break;
                                        case 4:
                                            runHttpHappyWaitFuzz(httpCount);
                                            break;
                                        case 5:
                                            runMultiWaiterDropFuzz(serverMain, threadId, j, dropTerminalCount);
                                            break;
                                        case 6:
                                            runMultiWaiterSuspendFuzz(serverMain, threadId, j, suspendTerminalCount);
                                            break;
                                    }
                                } catch (Throwable iterError) {
                                    failures.add(new AssertionError(
                                            "thread=" + threadId + " iter=" + j + " scenario=" + scenario
                                                    + "; " + iterError.getMessage(),
                                            iterError
                                    ));
                                }
                            }
                        } catch (Throwable outer) {
                            failures.add(outer);
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                            doneLatch.countDown();
                        }
                    }, "wait-wal-fuzz-" + threadId);
                    // Platform threads (not virtual): isolates the framework under test
                    // from JEP 491 / virtual-thread monitor-handoff interactions.
                    t.setDaemon(true);
                    t.start();
                }

                Assert.assertTrue(
                        "fuzz did not complete in time, seeds=" + seed0 + "L, " + seed1 + "L",
                        doneLatch.await(180, TimeUnit.SECONDS)
                );
                stopBackground.set(true);
                drainer.join(2_000);
                inserter.join(2_000);

                if (!failures.isEmpty()) {
                    Throwable head = failures.peek();
                    throw new AssertionError(
                            "fuzz produced " + failures.size() + " failures (seeds=" + seed0 + "L, " + seed1 + "L; first: "
                                    + head.getMessage(),
                            head);
                }

                // Final liveness check: server must still serve a query promptly
                // after the load of cancellations, drops, suspends, and concurrent
                // waits.
                long probeStart = System.currentTimeMillis();
                try (
                        Connection probeConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement probeStmt = probeConn.createStatement();
                        ResultSet rs = probeStmt.executeQuery("SELECT 1")
                ) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1, rs.getInt(1));
                }
                long probeElapsed = System.currentTimeMillis() - probeStart;
                Assert.assertTrue(
                        "post-fuzz SELECT 1 took too long: " + probeElapsed + " ms (seeds=" + seed0 + "L, " + seed1 + "L)",
                        probeElapsed < 2_000
                );

                LOG.info().$("wait_wal_table fuzz completed [happy=").$(happyCount.get())
                        .$(", fastPath=").$(fastPathCount.get())
                        .$(", cancelled=").$(cancelledCount.get())
                        .$(", dropped=").$(droppedCount.get())
                        .$(", http=").$(httpCount.get())
                        .$(", dropTerminal=").$(dropTerminalCount.get())
                        .$(", suspendTerminal=").$(suspendTerminalCount.get())
                        .$(", failures=").$(failures.size())
                        .$(", seeds=").$(seed0).$("L, ").$(seed1).$("L")
                        .$(']').$();

                // Probabilistic coverage: with 24*4=96 iterations across 7 buckets
                // each path is expected to fire several times. The terminal-state
                // scenarios are the load-bearing additions; fail loudly if either
                // never ran -- it would mean the gap closure is silently inactive.
                Assert.assertTrue("no happy waits ran (seeds=" + seed0 + "L, " + seed1 + "L)", happyCount.get() > 0);
                Assert.assertTrue("no cancelled waits ran (seeds=" + seed0 + "L, " + seed1 + "L)", cancelledCount.get() > 0);
                Assert.assertTrue("no dropped-connection waits ran (seeds=" + seed0 + "L, " + seed1 + "L)", droppedCount.get() > 0);
                Assert.assertTrue("no multi-waiter drop terminal ran (seeds=" + seed0 + "L, " + seed1 + "L)", dropTerminalCount.get() > 0);
                Assert.assertTrue("no multi-waiter suspend terminal ran (seeds=" + seed0 + "L, " + seed1 + "L)", suspendTerminalCount.get() > 0);
            }
        });
    }

    @Test
    public void testServerCloseAbandonsOpenWaits() throws Exception {
        assertMemoryLeak(() -> {
            // the server shuts down under an open that waits at its consumer and one that waits in place on a fiber:
            // close abandons both and the clients see the shutdown instead of a WAL progress that never comes
            final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), "batch");
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "120s");
            }});
            boolean isServerClosed = false;
            try {
                serverMain.start();
                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("create table foo (ts timestamp) timestamp(ts) partition by day wal");
                    stmt.execute("insert into foo values (0)");
                }
                final String[] queries = {
                        "select x from long_sequence(5) limit case when wait_wal_table('foo') then 5 else 3 end",
                        "select x from long_sequence(5) where x <= (select max(x) from (select x from long_sequence(5) "
                                + "limit case when wait_wal_table('foo') then 3 else 1 end))",
                        // the filter of the sub-query reads the value as it initializes, and initializes again after the wait
                        "select x from long_sequence(5) where x <= (select max(x) from long_sequence(5) "
                                + "where x in (case when wait_wal_table('foo') then 3 else 1 end, 2))"
                };
                final CountDownLatch clientsDone = new CountDownLatch(queries.length);
                final ConcurrentLinkedQueue<Throwable> outcomes = new ConcurrentLinkedQueue<>();
                final Thread[] waiters = new Thread[queries.length];
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    waiters[i] = new Thread(() -> {
                        try (
                                Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                                Statement stmt = conn.createStatement()
                        ) {
                            stmt.executeQuery(sql);
                        } catch (Throwable th) {
                            outcomes.add(th);
                        } finally {
                            clientsDone.countDown();
                        }
                    }, "open-wait-at-shutdown-" + i);
                    waiters[i].setDaemon(true);
                    waiters[i].start();
                    awaitWaiterRegistered(serverMain, "foo", i + 1);
                }
                final long closeStartMs = System.currentTimeMillis();
                serverMain.close();
                isServerClosed = true;
                final long closeMs = System.currentTimeMillis() - closeStartMs;
                Assert.assertTrue("server close blocked on a waiting open: took " + closeMs + " ms", closeMs < 30_000);
                Assert.assertTrue("waiting clients did not observe shutdown", clientsDone.await(10, TimeUnit.SECONDS));
                for (Thread waiter : waiters) {
                    waiter.join(5_000);
                    Assert.assertFalse("waiter thread did not terminate", waiter.isAlive());
                }
                Assert.assertEquals("a client completed its query against a closed server", queries.length, outcomes.size());
            } finally {
                if (!isServerClosed) {
                    serverMain.close();
                }
            }
        });
    }

    @Test
    public void testServerCloseAbandonsParkedWaitWalTable() throws Exception {
        assertMemoryLeak(() -> {
            // Composition guard: wait_wal_table() parks a fiber on the WAL wait queue,
            // then the server shuts down underneath it. Close must abandon the parked
            // fiber and disconnect the client instead of waiting for WAL progress that
            // never comes (apply is disabled). query.timeout sits far above the close
            // bound so a timeout cannot fake a prompt close.
            final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "120s");
            }});
            boolean isServerClosed = false;
            try {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                final CountDownLatch clientDone = new CountDownLatch(1);
                final AtomicReference<Throwable> clientOutcome = new AtomicReference<>();
                final Thread waiter = new Thread(() -> {
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        stmt.executeQuery("SELECT wait_wal_table('foo')");
                    } catch (Throwable th) {
                        clientOutcome.set(th);
                    } finally {
                        clientDone.countDown();
                    }
                }, "wait-wal-table-at-shutdown");
                waiter.setDaemon(true);
                waiter.start();

                awaitWaiterRegistered(serverMain);

                final long closeStartMs = System.currentTimeMillis();
                serverMain.close();
                isServerClosed = true;
                final long closeMs = System.currentTimeMillis() - closeStartMs;
                Assert.assertTrue(
                        "server close blocked on a parked wait_wal_table: took " + closeMs + " ms",
                        closeMs < 30_000
                );
                Assert.assertTrue("waiting client did not observe shutdown", clientDone.await(10, TimeUnit.SECONDS));
                waiter.join(5_000);
                Assert.assertFalse("waiter thread did not terminate", waiter.isAlive());
                Assert.assertNotNull("client completed wait_wal_table against a closed server", clientOutcome.get());
            } finally {
                if (!isServerClosed) {
                    serverMain.close();
                }
            }
        });
    }

    @Test
    public void testServerCloseErrorsOnFoldedWaitWalTable() throws Exception {
        // RuntimeConstFunction folds composite wait_wal_table subtrees and evaluates them in
        // init(). WaitWalFunction.abortedException() carries STATE_BROKEN_CONNECTION so
        // RuntimeConstFunction.isDeferrableRuntimeError() propagates shutdown aborts instead of
        // swallowing them into empty HTTP 200 / PGWire results or morphing non-empty scans into
        // "cancelled by user".
        assertServerCloseAbortsFoldedWait(
                "SELECT CASE WHEN x = 1 THEN NOT wait_wal_table('foo') ELSE false END FROM s_empty",
                true
        );
        assertServerCloseAbortsFoldedWait(
                "SELECT CASE WHEN x = 1 THEN NOT wait_wal_table('foo') ELSE false END FROM s_nonempty",
                true
        );
        assertServerCloseAbortsFoldedWait(
                "SELECT v > 0 AND NOT wait_wal_table('foo', 1) FROM foo",
                true
        );
        assertServerCloseAbortsFoldedWait(
                "SELECT * FROM foo WHERE NOT wait_wal_table('foo') AND v > 0",
                false
        );
    }

    @Test
    public void testWaitWalTableErrorsOnDroppedTable() throws Exception {
        assertMemoryLeak(() -> {
            // WAL apply disabled, very long query timeout: the only way the wait can
            // end is if the function notices the table has been dropped. With a
            // long timeout we'd otherwise burn CPU until the breaker trips. The
            // wait must instead see the dropped flag, abandon the wait and throw a
            // table-does-not-exist error promptly.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "120s");
            }})) {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<Throwable> waitOutcome = new AtomicReference<>();
                AtomicReference<String> errorMessage = new AtomicReference<>();
                AtomicReference<Long> waitElapsed = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    long t0 = System.currentTimeMillis();
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        waitStarted.countDown();
                        stmt.executeQuery("SELECT wait_wal_table('foo')");
                        waitOutcome.set(new AssertionError("expected table-does-not-exist error"));
                    } catch (PSQLException expected) {
                        errorMessage.set(expected.getMessage());
                    } catch (Throwable t) {
                        waitOutcome.set(t);
                    } finally {
                        waitElapsed.set(System.currentTimeMillis() - t0);
                    }
                }, "wait-wal-table-drop-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                // Drop the table while the wait is parked. notifyOnDrop sets the
                // dropped flag and fires waiters; the resumed cont must observe
                // dropped on its next loop top and throw, rather than re-registering
                // a waiter (which would fire immediately on the dropped tracker
                // and turn into a CPU-burning busy loop until query_timeout).
                try (
                        Connection dropConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = dropConn.createStatement()
                ) {
                    stmt.execute("DROP TABLE foo");
                }

                waiter.join(5_000);
                if (waitOutcome.get() != null) {
                    throw new AssertionError("wait_wal_table thread failed", waitOutcome.get());
                }
                String msg = errorMessage.get();
                Assert.assertNotNull("expected an error from the parked wait", msg);
                Assert.assertTrue(
                        "expected table-does-not-exist error, got: " + msg,
                        msg.contains("does not exist")
                );
                Long elapsed = waitElapsed.get();
                Assert.assertNotNull(elapsed);
                // Must finish well within the 120s query timeout. The drop should
                // wake the parked cont within a wake-interval (~200ms) at most.
                Assert.assertTrue(
                        "wait took too long after drop: " + elapsed + " ms (expected near-instant resolution)",
                        elapsed < 5_000
                );
            }
        });
    }

    @Test
    public void testWaitWalTableErrorsOnSuspendedTableWhenFolded() throws Exception {
        // WaitWalFunction.throwIfTerminated() raises CairoException.tableSuspended(tableName)
        // (errno TABLE_SUSPENDED, not NON_CRITICAL), so RuntimeConstFunction propagates the
        // suspension error on an empty scan instead of returning HTTP 200 / empty PGWire rows.
        final String sql = "SELECT CASE WHEN x = 1 THEN NOT wait_wal_table('foo') ELSE false END FROM s_empty";
        for (boolean useHttp : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                resetDbDirectory();
                try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                    // Batch intentionally leaves requiresLiveWalProgress calls unfolded instead of folding into RuntimeConstFunction during init().
                    put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), QueryEngine.LEGACY.getName());
                    put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                    put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "120s");
                }})) {
                    serverMain.start();
                    setupFoldedWaitTables();

                    final CountDownLatch clientDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> pgError = new AtomicReference<>();
                    final AtomicReference<String> httpStatus = new AtomicReference<>();
                    final AtomicReference<String> httpBody = new AtomicReference<>();
                    final AtomicReference<Throwable> unexpectedFailure = new AtomicReference<>();
                    final Thread waiter = new Thread(() -> {
                        try {
                            if (useHttp) {
                                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
                                    HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                                    request.GET().url("/exec").query("query", sql);
                                    try (HttpClient.ResponseHeaders headers = request.send()) {
                                        headers.await();
                                        httpStatus.set(headers.getStatusCode().toString());
                                        StringSink sink = new StringSink();
                                        drainResponse(headers.getResponse(), sink);
                                        httpBody.set(sink.toString());
                                    }
                                }
                            } else {
                                try (
                                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                                        Statement stmt = conn.createStatement();
                                        ResultSet rs = stmt.executeQuery(sql)
                                ) {
                                    while (rs.next()) {
                                        // drain
                                    }
                                }
                            }
                        } catch (PSQLException e) {
                            pgError.set(e);
                        } catch (Throwable th) {
                            unexpectedFailure.set(th);
                        } finally {
                            clientDone.countDown();
                        }
                    }, "wait-wal-table-suspended-folded-" + (useHttp ? "http" : "pg"));
                    waiter.setDaemon(true);
                    waiter.start();

                    awaitWaiterRegistered(serverMain);
                    final TableToken fooToken = serverMain.getEngine().verifyTableName("foo");
                    serverMain.getEngine().getTableSequencerAPI().suspendTable(fooToken, ErrorTag.NONE, "test suspend");

                    Assert.assertTrue("waiting client did not finish after suspend", clientDone.await(10, TimeUnit.SECONDS));
                    waiter.join(5_000);
                    Assert.assertFalse("waiter thread did not terminate", waiter.isAlive());
                    if (unexpectedFailure.get() != null) {
                        throw new AssertionError("unexpected waiter failure", unexpectedFailure.get());
                    }

                    if (useHttp) {
                        Assert.assertEquals("400", httpStatus.get());
                        TestUtils.assertContains(httpBody.get(), "table is suspended [tableName=foo]");
                    } else {
                        Assert.assertNotNull("expected PSQLException on suspended table", pgError.get());
                        TestUtils.assertContains(pgError.get().getMessage(), "table is suspended [tableName=foo]");
                    }

                    // Server and connections stay healthy after the failure.
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement();
                            ResultSet rs = stmt.executeQuery("SELECT 1")
                    ) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(1, rs.getInt(1));
                    }
                }
            });
        }
    }

    @Test
    public void testWaitWalTableSucceedsAfterManualApply() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                // Long enough that the wait shouldn't time out before our manual drain.
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                // Setup: create the table and insert via a separate session that
                // doesn't suspend (wait_wal_table not called here).
                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                // Run wait_wal_table on a separate thread. With WAL apply disabled,
                // writerTxn < seqTxn, so the function parks the worker's cont.
                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<Boolean> result = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        waitStarted.countDown();
                        try (ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('foo')")) {
                            Assert.assertTrue(rs.next());
                            result.set(rs.getBoolean(1));
                        }
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                }, "wait-wal-table-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                // Drive WAL apply manually. This advances writerTxn, which fires the
                // waiter and schedules the parked cont onto the network pool's
                // resume queue. A network worker remounts the cont and the body
                // returns true to the client.
                TestUtils.drainWalQueue(serverMain.getEngine());

                waiter.join(5_000);
                if (failure.get() != null) {
                    throw new AssertionError("wait_wal_table failed", failure.get());
                }
                Assert.assertEquals(Boolean.TRUE, result.get());
            }
        });
    }

    @Test
    public void testWaitWalTableSucceedsAfterManualApplyOverHttp() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                // Setup table + insert via PG.
                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                // Issue wait_wal_table over HTTP on a separate thread; with WAL apply
                // disabled the function parks the network-pool worker's cont.
                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<String> responseBody = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
                        HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                        request.GET().url("/exec").query("query", "SELECT wait_wal_table('foo')");
                        waitStarted.countDown();
                        try (HttpClient.ResponseHeaders responseHeaders = request.send()) {
                            responseHeaders.await();
                            StringSink sink = new StringSink();
                            drainResponse(responseHeaders.getResponse(), sink);
                            responseBody.set(sink.toString());
                        }
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                }, "wait-wal-table-http-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                // Drive WAL apply manually -- advances writerTxn, fires the waiter.
                TestUtils.drainWalQueue(serverMain.getEngine());

                waiter.join(5_000);
                if (failure.get() != null) {
                    throw new AssertionError("wait_wal_table over HTTP failed", failure.get());
                }
                String body = responseBody.get();
                Assert.assertNotNull("no response body received", body);
                // Successful /exec response embeds the boolean true value in the dataset
                // payload; an error response would have "error" instead.
                Assert.assertTrue("expected success response, got: " + body, body.contains("true"));
                Assert.assertFalse("response should not contain error: " + body, body.contains("\"error\""));
            }
        });
    }

    @Test
    public void testWaitWalTableSeqTxnFastPath() throws Exception {
        assertMemoryLeak(() -> {
            // Two-arg overload: wait_wal_table('foo', N) where N <= current writerTxn.
            // The fast path in getBool() must return true immediately without parking
            // a continuation or registering a waiter.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                // WAL apply enabled here: we want writerTxn to actually advance so the
                // request seqTxn is already met by the time wait_wal_table runs.
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                try (
                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = conn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                    // Make sure the writer has applied at least one txn.
                    try (ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('foo')")) {
                        Assert.assertTrue(rs.next());
                        Assert.assertTrue(rs.getBoolean(1));
                    }
                    long initialWaiters = serverMain.getEngine().getTableSequencerAPI()
                            .getTxnTracker(serverMain.getEngine().verifyTableName("foo"))
                            .getWaiterRegistrationCount();

                    long t0 = System.currentTimeMillis();
                    try (ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('foo', 1)")) {
                        Assert.assertTrue(rs.next());
                        Assert.assertTrue(rs.getBoolean(1));
                    }
                    long elapsed = System.currentTimeMillis() - t0;
                    Assert.assertTrue(
                            "fast path took too long: " + elapsed + " ms (expected immediate return)",
                            elapsed < 1_000
                    );

                    long finalWaiters = serverMain.getEngine().getTableSequencerAPI()
                            .getTxnTracker(serverMain.getEngine().verifyTableName("foo"))
                            .getWaiterRegistrationCount();
                    Assert.assertEquals(
                            "fast path must not register a waiter",
                            initialWaiters,
                            finalWaiters
                    );
                }
            }
        });
    }

    @Test
    public void testWaitWalTableSeqTxnNullArgBehavesLikeNoArg() throws Exception {
        assertMemoryLeak(() -> {
            // wait_wal_table('foo', NULL) must behave like the no-arg form: wait
            // for the seqTxn observed at call time. Regression test for a bug
            // where the NULL sentinel from Function.getLong() short-circuited
            // the writerTxn >= seqTxn check, causing the function to return TRUE
            // immediately without waiting.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:01.000000Z', 2)");
                }

                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<Boolean> result = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        waitStarted.countDown();
                        try (ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('foo', NULL)")) {
                            Assert.assertTrue(rs.next());
                            result.set(rs.getBoolean(1));
                        }
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                }, "wait-wal-table-null-arg-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                // If NULL incorrectly short-circuited, no waiter would ever register.
                awaitWaiterRegistered(serverMain);

                TestUtils.drainWalQueue(serverMain.getEngine());

                waiter.join(5_000);
                if (failure.get() != null) {
                    throw new AssertionError("wait_wal_table(NULL) failed", failure.get());
                }
                Assert.assertEquals(Boolean.TRUE, result.get());
            }
        });
    }

    @Test
    public void testWaitWalTableSeqTxnSucceedsAfterManualApply() throws Exception {
        assertMemoryLeak(() -> {
            // Two-arg overload: wait_wal_table('foo', 2) parks until writerTxn >= 2.
            // WAL apply is disabled, so the wait must park its continuation; the
            // test thread drives a manual drain that advances writerTxn and fires
            // the parked waiter.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "30s");
            }})) {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:01.000000Z', 2)");
                }

                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<Boolean> result = new AtomicReference<>();
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        waitStarted.countDown();
                        try (ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('foo', 2)")) {
                            Assert.assertTrue(rs.next());
                            result.set(rs.getBoolean(1));
                        }
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                }, "wait-wal-table-seqtxn-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                TestUtils.drainWalQueue(serverMain.getEngine());

                waiter.join(5_000);
                if (failure.get() != null) {
                    throw new AssertionError("wait_wal_table(seqTxn) failed", failure.get());
                }
                Assert.assertEquals(Boolean.TRUE, result.get());
            }
        });
    }

    @Test
    public void testWaitWalTableSeqTxnTimesOutWhenSeqTxnUnreachable() throws Exception {
        assertMemoryLeak(() -> {
            // Two-arg overload with a seqTxn that the writer can never reach (no
            // matching insert was made). The function must park, then time out via
            // the circuit breaker on the wake-recheck probe.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "200ms");
            }})) {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                AtomicReference<Throwable> waitOutcome = new AtomicReference<>();
                AtomicReference<Long> waitElapsed = new AtomicReference<>();
                long t0 = System.currentTimeMillis();
                try (
                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = conn.createStatement()
                ) {
                    // 1_000 is far beyond any seqTxn this table will ever see.
                    stmt.executeQuery("SELECT wait_wal_table('foo', 1000)");
                    waitOutcome.set(new AssertionError("expected query timeout exception"));
                } catch (PSQLException expected) {
                    // good -- breaker tripped on the wake-recheck probe
                } catch (Throwable t) {
                    waitOutcome.set(t);
                } finally {
                    waitElapsed.set(System.currentTimeMillis() - t0);
                }

                if (waitOutcome.get() != null) {
                    throw new AssertionError("wait_wal_table(seqTxn) outcome unexpected", waitOutcome.get());
                }
                Long elapsed = waitElapsed.get();
                Assert.assertNotNull(elapsed);
                Assert.assertTrue("wait returned too quickly: " + elapsed + " ms", elapsed >= 150);
                Assert.assertTrue("wait returned too slowly: " + elapsed + " ms", elapsed < 5_000);
            }
        });
    }

    @Test
    public void testWaitWalTableTimesOut() throws Exception {
        assertMemoryLeak(() -> {
            // Single-worker network pool. The whole point of suspending in
            // wait_wal_table is that the worker is freed while the query is parked,
            // so even with one worker a concurrent query on a different connection
            // must be served promptly.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "200ms");
                put(PropertyKey.SHARED_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), "1");
            }})) {
                serverMain.start();

                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                // Issue wait_wal_table on a background thread so the test main can
                // probe a concurrent query while the wait is parked.
                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<Throwable> waitOutcome = new AtomicReference<>();
                AtomicReference<Long> waitElapsed = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    long t0 = System.currentTimeMillis();
                    try (
                            Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                            Statement stmt = conn.createStatement()
                    ) {
                        waitStarted.countDown();
                        stmt.executeQuery("SELECT wait_wal_table('foo')");
                        waitOutcome.set(new AssertionError("expected query timeout exception"));
                    } catch (PSQLException expected) {
                        // good -- breaker tripped on the wake-recheck probe
                    } catch (Throwable t) {
                        waitOutcome.set(t);
                    } finally {
                        waitElapsed.set(System.currentTimeMillis() - t0);
                    }
                }, "wait-wal-table-pg-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                // While the wait is parked, the single worker must still serve a
                // simple query on a different connection -- proving the wait is
                // actually freeing the carrier rather than blocking it.
                long probeStart = System.currentTimeMillis();
                try (
                        Connection probeConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement probeStmt = probeConn.createStatement();
                        ResultSet probeRs = probeStmt.executeQuery("SELECT 1")
                ) {
                    Assert.assertTrue(probeRs.next());
                    Assert.assertEquals(1, probeRs.getInt(1));
                }
                long probeElapsed = System.currentTimeMillis() - probeStart;
                Assert.assertTrue(
                        "concurrent SELECT 1 took too long: " + probeElapsed + " ms (worker likely blocked on wait_wal_table)",
                        probeElapsed < 300
                );

                waiter.join(2_000);
                if (waitOutcome.get() != null) {
                    throw new AssertionError("wait_wal_table thread failed", waitOutcome.get());
                }
                Long elapsed = waitElapsed.get();
                Assert.assertNotNull(elapsed);
                // 200 ms timeout + ~200 ms wake interval == fire by ~400 ms.
                Assert.assertTrue("wait returned too quickly: " + elapsed + " ms", elapsed >= 150);
                Assert.assertTrue("wait returned too slowly: " + elapsed + " ms", elapsed < 1_000);
            }
        });
    }

    @Test
    public void testWaitWalTableTimesOutOverHttp() throws Exception {
        assertMemoryLeak(() -> {
            // Single-worker network pool. The HTTP server runs on this pool too;
            // a parked wait_wal_table must free the worker so a concurrent /exec
            // request is served promptly.
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "200ms");
                put(PropertyKey.SHARED_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.PG_WORKER_COUNT.getEnvVarName(), "1");
            }})) {
                serverMain.start();

                // Setup via PG (simpler than scripting CREATE/INSERT over /exec).
                try (
                        Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = setupConn.createStatement()
                ) {
                    stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                }

                // Issue wait_wal_table over HTTP on a background thread so we can
                // probe a concurrent query while it is parked.
                CountDownLatch waitStarted = new CountDownLatch(1);
                AtomicReference<String> waitResponse = new AtomicReference<>();
                AtomicReference<Throwable> waitOutcome = new AtomicReference<>();
                AtomicReference<Long> waitElapsed = new AtomicReference<>();
                Thread waiter = new Thread(() -> {
                    long t0 = System.currentTimeMillis();
                    try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
                        HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                        request.GET().url("/exec").query("query", "SELECT wait_wal_table('foo')");
                        waitStarted.countDown();
                        try (HttpClient.ResponseHeaders responseHeaders = request.send()) {
                            responseHeaders.await();
                            StringSink sink = new StringSink();
                            drainResponse(responseHeaders.getResponse(), sink);
                            waitResponse.set(sink.toString());
                        }
                    } catch (Throwable t) {
                        waitOutcome.set(t);
                    } finally {
                        waitElapsed.set(System.currentTimeMillis() - t0);
                    }
                }, "wait-wal-table-http-waiter");
                waiter.setDaemon(true);
                waiter.start();

                Assert.assertTrue("waiter thread did not start", waitStarted.await(5, TimeUnit.SECONDS));
                awaitWaiterRegistered(serverMain);

                // While the wait is parked, the single worker must still serve a
                // simple HTTP query -- proving the wait is freeing the carrier.
                long probeStart = System.currentTimeMillis();
                try (HttpClient probeClient = HttpClientFactory.newPlainTextInstance()) {
                    HttpClient.Request probeReq = probeClient.newRequest("localhost", HTTP_PORT);
                    probeReq.GET().url("/exec").query("query", "SELECT 1");
                    try (HttpClient.ResponseHeaders headers = probeReq.send()) {
                        headers.await();
                        StringSink probeSink = new StringSink();
                        drainResponse(headers.getResponse(), probeSink);
                        Assert.assertTrue(
                                "concurrent /exec returned unexpected body: " + probeSink,
                                probeSink.toString().contains("\"dataset\"")
                        );
                    }
                }
                long probeElapsed = System.currentTimeMillis() - probeStart;
                Assert.assertTrue(
                        "concurrent SELECT 1 took too long: " + probeElapsed + " ms (worker likely blocked on wait_wal_table)",
                        probeElapsed < 300
                );

                waiter.join(2_000);
                if (waitOutcome.get() != null) {
                    throw new AssertionError("wait_wal_table HTTP thread failed", waitOutcome.get());
                }
                String body = waitResponse.get();
                Assert.assertNotNull("no response body received", body);
                Assert.assertTrue(
                        "expected error response, got: " + body,
                        body.contains("\"error\"") || body.contains("timeout")
                );
                Long elapsed = waitElapsed.get();
                Assert.assertNotNull(elapsed);
                Assert.assertTrue("wait returned too quickly: " + elapsed + " ms", elapsed >= 150);
                Assert.assertTrue("wait returned too slowly: " + elapsed + " ms", elapsed < 1_000);
            }
        });
    }

    private static void assertServerCloseAbortsFoldedWait(String sql, boolean parallelFilterEnabled) throws Exception {
        for (boolean useHttp : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                resetDbDirectory();
                final Map<String, String> env = new HashMap<>();
                // Batch intentionally leaves requiresLiveWalProgress calls unfolded instead of folding into RuntimeConstFunction during init().
                env.put(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), QueryEngine.LEGACY.getName());
                env.put(PropertyKey.CAIRO_WAL_APPLY_ENABLED.getEnvVarName(), "false");
                env.put(PropertyKey.QUERY_TIMEOUT.getEnvVarName(), "120s");
                if (!parallelFilterEnabled) {
                    env.put(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED.getEnvVarName(), "false");
                }
                final ServerMain serverMain = ServerMain.create(root, env);
                boolean isServerClosed = false;
                try {
                    serverMain.start();
                    setupFoldedWaitTables();

                    final CountDownLatch clientDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> pgError = new AtomicReference<>();
                    final AtomicReference<String> httpStatus = new AtomicReference<>();
                    final AtomicReference<String> httpBody = new AtomicReference<>();
                    final AtomicReference<Throwable> httpTransportError = new AtomicReference<>();
                    final AtomicBoolean pgSucceeded = new AtomicBoolean();
                    final Thread waiter = new Thread(() -> {
                        try {
                            if (useHttp) {
                                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
                                    HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                                    request.GET().url("/exec").query("query", sql);
                                    try (HttpClient.ResponseHeaders headers = request.send()) {
                                        headers.await();
                                        httpStatus.set(headers.getStatusCode().toString());
                                        StringSink sink = new StringSink();
                                        drainResponse(headers.getResponse(), sink);
                                        httpBody.set(sink.toString());
                                    }
                                }
                            } else {
                                try (
                                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                                        Statement stmt = conn.createStatement();
                                        ResultSet rs = stmt.executeQuery(sql)
                                ) {
                                    while (rs.next()) {
                                        // drain
                                    }
                                    pgSucceeded.set(true);
                                }
                            }
                        } catch (HttpClientException e) {
                            httpTransportError.set(e);
                        } catch (Throwable th) {
                            pgError.set(th);
                        } finally {
                            clientDone.countDown();
                        }
                    }, "wait-wal-table-folded-shutdown-" + (useHttp ? "http" : "pg"));
                    waiter.setDaemon(true);
                    waiter.start();

                    awaitWaiterRegistered(serverMain);

                    final long closeStartMs = System.currentTimeMillis();
                    serverMain.close();
                    isServerClosed = true;
                    final long closeMs = System.currentTimeMillis() - closeStartMs;
                    Assert.assertTrue(
                            "server close blocked on a parked wait_wal_table: took " + closeMs + " ms",
                            closeMs < 30_000
                    );
                    Assert.assertTrue("waiting client did not observe shutdown", clientDone.await(10, TimeUnit.SECONDS));
                    waiter.join(5_000);
                    Assert.assertFalse("waiter thread did not terminate", waiter.isAlive());

                    if (useHttp) {
                        if (httpTransportError.get() == null) {
                            Assert.assertNull("unexpected HTTP client error", pgError.get());
                            Assert.assertEquals("expected HTTP 400 on shutdown for " + sql + ", body=" + httpBody.get(), "400", httpStatus.get());
                            TestUtils.assertContains(httpBody.get(), "wait_wal_table aborted, connection closing [tableName=foo]");
                        }
                    } else {
                        Assert.assertFalse("PGWire query succeeded on shutdown for " + sql, pgSucceeded.get());
                        Assert.assertNotNull("expected PGWire error on shutdown for " + sql, pgError.get());
                        if (pgError.get() instanceof PSQLException psql && psql.getServerErrorMessage() != null) {
                            TestUtils.assertContains(psql.getMessage(), "wait_wal_table aborted, connection closing [tableName=foo]");
                        }
                    }
                } finally {
                    if (!isServerClosed) {
                        serverMain.close();
                    }
                }
            });
        }
    }

    /**
     * Blocks until the {@code wait_wal_table} body has registered a waiter on the named
     * table's tracker. Replaces fixed {@code Os.sleep()} synchronization: on a slow CI
     * box, JDBC connect + parse + suspend may exceed any chosen sleep, leaving the test
     * to drive its trigger (drop, drain, probe) before the waiter is actually parked.
     */
    private static void awaitPendingOpenHoldsReader(ServerMain server, String sql, long registered) throws Exception {
        awaitWaiterRegistered(server, "foo", registered);
        Assert.assertTrue(sql, queryId(server, sql) >= 0);
        Assert.assertTrue(sql, server.getEngine().getBusyReaderCount() > 0);
    }

    private static void awaitWaiterRegistered(ServerMain serverMain) throws Exception {
        awaitWaiterRegistered(serverMain, "foo", 1);
    }

    /**
     * Blocks until at least {@code minCount} waiters have registered on the named
     * table's tracker. {@link SeqTxnTracker#getWaiterRegistrationCount()} is
     * monotonic for the tracker's lifetime, so for a freshly created table this
     * upper-bounds the multi-waiter scenarios on parallel registrations.
     */
    private static void awaitWaiterRegistered(ServerMain serverMain, String tableName, long minCount) throws Exception {
        SeqTxnTracker tracker = serverMain.getEngine().getTableSequencerAPI()
                .getTxnTracker(serverMain.getEngine().verifyTableName(tableName));
        TestUtils.assertEventually(
                () -> Assert.assertTrue(
                        "waiters never registered for table " + tableName + " (count="
                                + tracker.getWaiterRegistrationCount() + ", expected >= " + minCount + ")",
                        tracker.getWaiterRegistrationCount() >= minCount
                ),
                10
        );
    }

    private static String batchQuery(String protocol, Connection connection, String sql) throws Exception {
        final StringBuilder rows = new StringBuilder();
        if (protocol.equals("pg")) {
            try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
                while (result.next()) {
                    rows.append(result.getLong(1)).append(',');
                }
            }
        } else if (protocol.equals("qwp")) {
            try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";")) {
                client.connect();
                return qwpRows(client, sql);
            }
        } else {
            return httpRows(protocol, sql, null);
        }
        return rows.toString();
    }

    /**
     * Runs {@code sql} over {@code protocol} on a connection of its own, which it drops once the query's open waits
     * with {@code registered} waiters on foo and the sub-query's cursor that the open holds keeps a table reader; then
     * requires the server to unregister the query and release every reader.
     */
    private static void disconnectPendingOpen(ServerMain server, String protocol, String sql, ExecutorService clients, long registered) throws Exception {
        switch (protocol) {
            case "pg" -> {
                final Connection dropped = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                final Future<?> disconnected = clients.submit(() -> {
                    try (Statement statement = dropped.createStatement(); ResultSet ignore = statement.executeQuery(sql)) {
                        Assert.fail("expected a disconnected query: " + sql);
                    } catch (SQLException ignored) {
                        Assert.assertTrue(dropped.isClosed());
                    }
                    return null;
                });
                awaitPendingOpenHoldsReader(server, sql, registered);
                dropped.abort(Runnable::run);
                disconnected.get(5, TimeUnit.SECONDS);
            }
            case "qwp" -> {
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    final Future<?> stopped = clients.submit(() -> qwpRows(client, sql, true));
                    awaitPendingOpenHoldsReader(server, sql, registered);
                    client.requestShutdown();
                    stopped.get(5, TimeUnit.SECONDS);
                }
            }
            default -> {
                try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
                    final HttpClient.Request request = client.newRequest("localhost", HTTP_PORT);
                    request.GET().url(protocol).query("query", sql);
                    request.send();
                    awaitPendingOpenHoldsReader(server, sql, registered);
                    client.disconnect();
                }
            }
        }
        TestUtils.assertEventually(() -> {
            Assert.assertEquals(sql, 0, server.getEngine().getBusyReaderCount());
            Assert.assertEquals(sql, -1, queryId(server, sql));
        }, 10);
    }

    /**
     * The message and position of the error {@code sql} fails with.
     */
    private static String failure(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement(); ResultSet ignore = statement.executeQuery(sql)) {
            throw new AssertionError("expected a failure: " + sql);
        } catch (PSQLException e) {
            return e.getServerErrorMessage().getMessage() + " at " + e.getServerErrorMessage().getPosition();
        }
    }

    private static String httpRows(String protocol, String sql, String limit) {
        try (HttpClient client = HttpClientFactory.newPlainTextInstance()) {
            final HttpClient.Request request = client.newRequest("localhost", HTTP_PORT);
            request.GET().url(protocol).query("query", sql);
            if (limit != null) {
                request.query("limit", limit).query("count", "true");
            }
            try (HttpClient.ResponseHeaders headers = request.send()) {
                headers.await();
                final StringSink sink = new StringSink();
                drainResponse(headers.getResponse(), sink);
                return sink.toString();
            }
        }
    }

    /**
     * The id under which the query registry lists {@code sql}, or -1.
     */
    private static long queryId(ServerMain server, String sql) {
        final var registry = server.getEngine().getQueryRegistry();
        final LongList ids = new LongList();
        registry.getEntryIds(ids);
        for (int i = 0; i < ids.size(); i++) {
            final var entry = registry.getEntry(ids.getQuick(i));
            if (entry != null && Chars.equals(sql, entry.getQuery())) {
                return ids.getQuick(i);
            }
        }
        return -1;
    }

    private static String qwpRows(QwpQueryClient client, String sql) {
        return qwpRows(client, sql, false);
    }

    /**
     * The rows of {@code sql}; {@code isFailing}: the query ends with an error instead of its end.
     */
    private static String qwpRows(QwpQueryClient client, String sql, boolean isFailing) {
        final StringBuilder rows = new StringBuilder();
        final AtomicBoolean isFailed = new AtomicBoolean();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int i = 0; i < batch.getRowCount(); i++) {
                    rows.append(batch.getLongValue(0, i)).append(',');
                }
            }

            @Override
            public void onEnd(long total) {
            }

            @Override
            public void onError(byte status, String message) {
                if (!isFailing) {
                    Assert.fail(message);
                }
                isFailed.set(true);
            }
        });
        Assert.assertEquals(sql, isFailing, isFailed.get());
        return rows.toString();
    }

    private static void drainResponse(Response response, StringSink sink) {
        Fragment fragment;
        while ((fragment = response.recv()) != null) {
            Utf8s.utf8ToUtf16(fragment.lo(), fragment.hi(), sink);
        }
    }

    private static void resetDbDirectory() throws Exception {
        final java.nio.file.Path dbDir = Paths.get(root.toString(), PropServerConfiguration.DB_DIRECTORY);
        TestUtils.removeTestPath(dbDir.toString());
        Files.createDirectories(dbDir);
    }

    private static void runCancelledWaitFuzz(Rnd tr, AtomicInteger counter) throws Exception {
        // stmt.cancel mid-park directly fires the cancellation wait registration.
        try (
                Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement stmt = conn.createStatement()
        ) {
            CountDownLatch started = new CountDownLatch(1);
            AtomicReference<Throwable> outcome = new AtomicReference<>();
            Thread runner = new Thread(() -> {
                try {
                    started.countDown();
                    // Target far beyond any plausible writerTxn so only the cancel
                    // can end this. The PG cancel protocol may silently drop a
                    // CancelRequest that arrives before the server has bound a
                    // breaker (parse->execute boundary); under the 24-thread /
                    // 2-worker load that race fires occasionally and the wait
                    // runs to its query timeout. Accept either outcome -- the
                    // load-bearing invariant is bounded exit, not signal delivery.
                    stmt.executeQuery("SELECT wait_wal_table('shared', 1_000_000_000)");
                } catch (PSQLException expected) {
                    // good
                } catch (Throwable t) {
                    outcome.set(t);
                }
            }, "wait-wal-fuzz-cancel-runner");
            runner.setDaemon(true);
            runner.start();
            Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
            Thread.sleep(50 + tr.nextInt(300));
            stmt.cancel();
            runner.join(35_000);
            Assert.assertFalse("cancelled wait runner did not exit", runner.isAlive());
            if (outcome.get() != null) {
                throw new AssertionError("statement cancel scenario failed", outcome.get());
            }
        }
        counter.incrementAndGet();
    }

    private static void runDroppedConnectionWaitFuzz(Rnd tr, AtomicInteger counter) throws Exception {
        // Forcible socket teardown via Connection.abort. PG JDBC's close() is
        // synchronized on the connection's monitor, which the runner holds while
        // parked in executeQuery's blocking socket read; abort() schedules close
        // off-thread so the socket teardown can happen while the runner is still
        // parked. The server-side breaker probe trips on the broken FD on the
        // next wake-recheck.
        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
        AtomicReference<Throwable> outcome = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        Thread runner = new Thread(() -> {
            try (Statement stmt = conn.createStatement()) {
                started.countDown();
                stmt.executeQuery("SELECT wait_wal_table('shared', 1_000_000_000)");
                outcome.set(new AssertionError("expected error after connection drop"));
            } catch (PSQLException expected) {
                // good
            } catch (Throwable t) {
                outcome.set(t);
            }
        }, "wait-wal-fuzz-drop-runner");
        runner.setDaemon(true);
        runner.start();
        Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
        Thread.sleep(50 + tr.nextInt(300));
        try {
            conn.abort(r -> {
                Thread t = new Thread(r, "wait-wal-fuzz-drop-abort");
                t.setDaemon(true);
                t.start();
            });
        } catch (SQLException ignored) {
        }
        runner.join(35_000);
        Assert.assertFalse("dropped wait runner did not exit", runner.isAlive());
        // The runner must have unwound via the expected PSQLException; surface either an
        // unexpected success (the wait returned instead of erroring on the dropped FD) or
        // any other throwable it captured, both of which would otherwise be swallowed.
        final Throwable unexpected = outcome.get();
        if (unexpected != null) {
            throw new AssertionError("dropped-connection wait produced an unexpected outcome", unexpected);
        }
        counter.incrementAndGet();
    }

    private static void runFastPathSeqTxnFuzz(AtomicInteger counter) throws SQLException {
        // wait_wal_table('shared', 0) targets a writerTxn that has been observed
        // since boot (the bootstrap INSERT advanced past 0 once the drainer ran).
        // The fast path returns immediately and does NOT enter the slow path; this
        // is the read of the tracker that registerWaiter must NOT be called on.
        try (
                Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('shared', 0)")
        ) {
            Assert.assertTrue(rs.next());
            Assert.assertTrue(rs.getBoolean(1));
        }
        counter.incrementAndGet();
    }

    private static void runHappyWaitFuzz(AtomicInteger counter) throws SQLException {
        // Implicit-target form: captures seqTxn at compile time. The drainer
        // background thread advances writerTxn in periodic bursts; the wait
        // resolves once the drain catches up. With many concurrent registrants
        // and a parallel drainer, this exercises the registerWaiter / fireWaiters
        // race directly.
        try (
                Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT wait_wal_table('shared')")
        ) {
            Assert.assertTrue(rs.next());
            Assert.assertTrue(rs.getBoolean(1));
        }
        counter.incrementAndGet();
    }

    private static void runHttpHappyWaitFuzz(AtomicInteger counter) {
        try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
            HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
            request.GET().url("/exec").query("query", "SELECT wait_wal_table('shared')");
            try (HttpClient.ResponseHeaders headers = request.send()) {
                headers.await();
                StringSink sink = new StringSink();
                drainResponse(headers.getResponse(), sink);
                String body = sink.toString();
                Assert.assertFalse("HTTP wait returned error: " + body, body.contains("\"error\""));
                Assert.assertTrue("HTTP wait missing dataset: " + body, body.contains("\"dataset\""));
            }
        }
        counter.incrementAndGet();
    }

    private static void runMultiWaiterDropFuzz(ServerMain serverMain, int threadId, int iter, AtomicInteger counter) throws Exception {
        // Self-contained scenario: create a fresh table, spawn helperCount
        // threads each issuing wait_wal_table on it with an unreachable target
        // so all helpers park and queue on the tracker, then DROP the table
        // from this thread. notifyOnDrop must wake every parked waiter; the
        // SeqTxnTrackerTest suite only validated this with a single waiter.
        String table = "doomed_drop_" + threadId + "_" + iter;
        try (
                Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement setupStmt = setupConn.createStatement()
        ) {
            setupStmt.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setupStmt.execute("INSERT INTO " + table + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
        }

        final int helperCount = 4;
        final CountDownLatch helpersStarted = new CountDownLatch(helperCount);
        final CountDownLatch helpersDone = new CountDownLatch(helperCount);
        final AtomicInteger helperFailures = new AtomicInteger();
        Thread[] helpers = new Thread[helperCount];
        for (int h = 0; h < helperCount; h++) {
            helpers[h] = new Thread(() -> {
                try (
                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = conn.createStatement()
                ) {
                    helpersStarted.countDown();
                    try {
                        stmt.executeQuery("SELECT wait_wal_table('" + table + "', 1_000_000_000)");
                        // Unreachable target + no other terminator means we
                        // must NOT have returned normally.
                        helperFailures.incrementAndGet();
                    } catch (PSQLException expected) {
                        // good -- DROP TABLE wakes the parked wait, which
                        // throws table-does-not-exist on the resumed loop top.
                    }
                } catch (Throwable t) {
                    helperFailures.incrementAndGet();
                } finally {
                    helpersDone.countDown();
                }
            }, "wait-wal-fuzz-multi-drop-" + threadId + "-" + iter + "-" + h);
            helpers[h].setDaemon(true);
            helpers[h].start();
        }
        Assert.assertTrue(
                "multi-waiter drop helpers did not start in time",
                helpersStarted.await(10, TimeUnit.SECONDS)
        );
        // Wait until all helpers are parked on the tracker. The reg counter
        // is monotonic on a fresh tracker, so >= helperCount means each
        // helper has reached its first registerWaiter call.
        awaitWaiterRegistered(serverMain, table, helperCount);

        try (
                Connection dropConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement dropStmt = dropConn.createStatement()
        ) {
            dropStmt.execute("DROP TABLE " + table);
        }

        Assert.assertTrue(
                "multi-waiter drop helpers did not exit after DROP",
                helpersDone.await(15, TimeUnit.SECONDS)
        );
        Assert.assertEquals("multi-waiter drop produced helper failures", 0, helperFailures.get());
        counter.incrementAndGet();
    }

    private static void runMultiWaiterSuspendFuzz(ServerMain serverMain, int threadId, int iter, AtomicInteger counter) throws Exception {
        // Mirrors runMultiWaiterDropFuzz but flips the terminal path to
        // setSuspended: helperCount parked waits, then setSuspended must wake
        // every waiter. The SQL surface has no equivalent of a SUSPEND command,
        // so we drive setSuspended via the engine API (the same path the apply
        // job takes when it fails).
        String table = "doomed_suspend_" + threadId + "_" + iter;
        try (
                Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement setupStmt = setupConn.createStatement()
        ) {
            setupStmt.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setupStmt.execute("INSERT INTO " + table + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
        }
        // Settle this table's writerTxn against its seqTxn before suspending.
        // The fuzz's background drainer thread keeps calling drainWalQueue; if
        // any txn is still pending when setSuspended runs, a racing apply calls
        // updateWriterTxns, which flips suspendedState back to 1 (un-suspended)
        // on writerTxn progress. A just-fired waiter then resumes, observes a
        // healthy table, re-parks, and only unwinds on the query timeout -- well
        // past the helpersDone budget below. A single drainWalQueue is not
        // enough: it can lose this table's writer to the background drainer
        // (EntryUnavailableException) and return before the pending INSERT is
        // applied. Drive drains until writerTxn == seqTxn; no further inserts
        // target this table, so that equality is a stable terminal state that
        // makes setSuspended stick.
        final SeqTxnTracker tracker = serverMain.getEngine().getTableSequencerAPI()
                .getTxnTracker(serverMain.getEngine().verifyTableName(table));
        TestUtils.assertEventually(() -> {
            TestUtils.drainWalQueue(serverMain.getEngine());
            Assert.assertTrue(
                    "doomed table not fully applied before suspend [writerTxn="
                            + tracker.getWriterTxn() + ", seqTxn=" + tracker.getSeqTxn() + "]",
                    tracker.isInitialised() && tracker.getWriterTxn() == tracker.getSeqTxn()
            );
        }, 20);

        final int helperCount = 4;
        final CountDownLatch helpersStarted = new CountDownLatch(helperCount);
        final CountDownLatch helpersDone = new CountDownLatch(helperCount);
        final AtomicInteger helperFailures = new AtomicInteger();
        Thread[] helpers = new Thread[helperCount];
        for (int h = 0; h < helperCount; h++) {
            helpers[h] = new Thread(() -> {
                try (
                        Connection conn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                        Statement stmt = conn.createStatement()
                ) {
                    helpersStarted.countDown();
                    try {
                        stmt.executeQuery("SELECT wait_wal_table('" + table + "', 1_000_000_000)");
                        helperFailures.incrementAndGet();
                    } catch (PSQLException expected) {
                        // good -- table-is-suspended bubbles up to the client
                    }
                } catch (Throwable t) {
                    helperFailures.incrementAndGet();
                } finally {
                    helpersDone.countDown();
                }
            }, "wait-wal-fuzz-multi-suspend-" + threadId + "-" + iter + "-" + h);
            helpers[h].setDaemon(true);
            helpers[h].start();
        }
        Assert.assertTrue(
                "multi-waiter suspend helpers did not start in time",
                helpersStarted.await(10, TimeUnit.SECONDS)
        );
        awaitWaiterRegistered(serverMain, table, helperCount);

        tracker.setSuspended(ErrorTag.NONE, "fuzz-induced");

        Assert.assertTrue(
                "multi-waiter suspend helpers did not exit after setSuspended",
                helpersDone.await(15, TimeUnit.SECONDS)
        );
        Assert.assertEquals("multi-waiter suspend produced helper failures", 0, helperFailures.get());
        counter.incrementAndGet();
    }

    private static void setupFoldedWaitTables() throws Exception {
        try (
                Connection setupConn = DriverManager.getConnection(PG_CONNECTION_URI, PG_CONNECTION_PROPERTIES);
                Statement stmt = setupConn.createStatement()
        ) {
            stmt.execute("CREATE TABLE foo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            stmt.execute("INSERT INTO foo VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            stmt.execute("CREATE TABLE s_empty (x INT)");
            stmt.execute("CREATE TABLE s_nonempty (x INT)");
            stmt.execute("INSERT INTO s_nonempty VALUES (1)");
        }
    }

    /**
     * Keeps the first driver that merges rows of a build until {@link #release}, so that the build's owner waits for it.
     */
    private static final class HeldMerge {
        private final CountDownLatch held = new CountDownLatch(1);
        private final AtomicBoolean isHeld = new AtomicBoolean();
        private final CountDownLatch release = new CountDownLatch(1);

        private void onMerge(int tasks) {
            if (tasks == 1) {
                // no other driver has a part to merge
                return;
            }
            if (TaskWait.current() != null) {
                // the owner helps its drivers, under the sink that takes its waits: it leaves them a part to merge
                TestUtils.await(held);
            } else if (isHeld.compareAndSet(false, true)) {
                held.countDown();
                TestUtils.await(release);
            }
        }
    }
}
