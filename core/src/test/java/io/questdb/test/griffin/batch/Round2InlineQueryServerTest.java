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

import io.questdb.Bootstrap;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfiguration;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGStatement;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end server test for P1-26: verifies tiny bounded batch queries execute inline on the
 * HTTP / PGWire network thread with zero {@code sharedPoolQuery} fiber mounts, while full scans,
 * aggregations, and latched/blocking queries continue to hand off to {@code queryHost}.
 */
public class Round2InlineQueryServerTest extends AbstractBootstrapTest {

    @Test
    public void testInlineTinyBoundedQueriesOnHttpAndPgWire() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startWithEnvVariables(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "batch",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_DEBUG_ENABLE_TEST_FACTORIES", "true",
                    "QDB_METRICS_ENABLED", "true"
            );
                 HttpClient http = HttpClient.newHttpClient();
                 Connection pgExtended = connectPg(server, "extended")) {

                server.getEngine().execute("""
                        CREATE TABLE p26_srv AS (
                            SELECT x, ('v_' || x)::VARCHAR s, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(50_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);

                final var queryRuntime = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();

                // 1. HTTP /exec warm inline queries: SELECT 1, point lookup, and small LIMIT -> 0 queryHost mounts!
                final String selectOne = "SELECT 1";
                final String pointSql = "SELECT x, s FROM p26_srv WHERE ts = '2024-01-01T00:00:10.000000Z' LIMIT 5";
                final String smallLimitSql = "SELECT x, s FROM p26_srv LIMIT 3";

                // Warm the select cache first.
                Assert.assertEquals(200, httpGet(http, server, selectOne).statusCode());
                Assert.assertEquals(200, httpGet(http, server, pointSql).statusCode());
                Assert.assertEquals(200, httpGet(http, server, smallLimitSql).statusCode());

                final long httpMountsBefore = queryRuntime.getMountCount();
                for (int i = 0; i < 3; i++) {
                    final HttpResponse<String> r1 = httpGet(http, server, selectOne);
                    Assert.assertEquals(r1.body(), 200, r1.statusCode());
                    TestUtils.assertContains(r1.body(), "\"dataset\":[[1]]");

                    final HttpResponse<String> r2 = httpGet(http, server, pointSql);
                    Assert.assertEquals(r2.body(), 200, r2.statusCode());
                    TestUtils.assertContains(r2.body(), "\"dataset\":[[10,\"v_10\"]]");

                    final HttpResponse<String> r3 = httpGet(http, server, smallLimitSql);
                    Assert.assertEquals(r3.body(), 200, r3.statusCode());
                    TestUtils.assertContains(r3.body(), "\"dataset\":[[1,\"v_1\"],[2,\"v_2\"],[3,\"v_3\"]]");
                }
                Assert.assertEquals("expected 0 queryHost mounts for warm inline HTTP queries",
                        httpMountsBefore, queryRuntime.getMountCount());

                // 2. PGWire prepared statements: SELECT 1 and small LIMIT run inline with 0 queryHost mounts!
                try (PreparedStatement psOne = pgExtended.prepareStatement(selectOne);
                     PreparedStatement psSmall = pgExtended.prepareStatement(smallLimitSql)) {
                    psOne.unwrap(PGStatement.class).setPrepareThreshold(1);
                    psSmall.unwrap(PGStatement.class).setPrepareThreshold(1);

                    // Warm Parse + Bind + Execute so statements are prepared on the server.
                    for (int warm = 0; warm < 2; warm++) {
                        try (ResultSet rs = psOne.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1, rs.getInt(1));
                        }
                        try (ResultSet rs = psSmall.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                    }

                    final long pgMountsBefore = queryRuntime.getMountCount();
                    for (int i = 0; i < 3; i++) {
                        try (ResultSet rs = psOne.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1, rs.getInt(1));
                            Assert.assertFalse(rs.next());
                        }
                        try (ResultSet rs = psSmall.executeQuery()) {
                            for (long expected = 1; expected <= 3; expected++) {
                                Assert.assertTrue(rs.next());
                                Assert.assertEquals(expected, rs.getLong(1));
                                Assert.assertEquals("v_" + expected, rs.getString(2));
                            }
                            Assert.assertFalse(rs.next());
                        }
                    }
                    Assert.assertEquals("expected 0 queryHost mounts for warm inline PGWire prepared queries",
                            pgMountsBefore, queryRuntime.getMountCount());
                }

                // 3. Large scan / GROUP BY and test_latched_counter() MUST still mount on queryHost.
                final long aggMountsBefore = queryRuntime.getMountCount();
                final HttpResponse<String> aggResp = httpGet(http, server, "SELECT count(), sum(x) FROM p26_srv WHERE x % 2 = 0");
                Assert.assertEquals(aggResp.body(), 200, aggResp.statusCode());
                Assert.assertTrue("expected aggregation query to mount on queryHost",
                        queryRuntime.getMountCount() > aggMountsBefore);

                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record record, int count) {
                        return true;
                    }
                });
                try {
                    final long latchedBefore = queryRuntime.getMountCount();
                    try (Statement st = pgExtended.createStatement();
                         ResultSet rs = st.executeQuery("SELECT x FROM p26_srv WHERE test_latched_counter() LIMIT 2")) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(1L, rs.getLong(1));
                    }
                    Assert.assertTrue("expected test_latched_counter() query to mount on queryHost",
                            queryRuntime.getMountCount() > latchedBefore);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testInlineStaleCacheRecompileAndHighSkipAndParquetDemotion() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain server = startWithEnvVariables(
                    "QDB_CAIRO_SQL_QUERY_ENGINE", "batch",
                    "QDB_HTTP_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_HTTP_MIN_ENABLED", "false",
                    "QDB_PG_NET_BIND_TO", "127.0.0.1:0",
                    "QDB_LINE_TCP_ENABLED", "false",
                    "QDB_HTTP_WORKER_COUNT", "1",
                    "QDB_PG_WORKER_COUNT", "1",
                    "QDB_SHARED_QUERY_WORKER_COUNT", "2",
                    "QDB_METRICS_ENABLED", "true"
            );
                 HttpClient http = HttpClient.newHttpClient();
                 Connection pgExtended = connectPg(server, "extended");
                 Connection pgExtendedPeer = connectPg(server, "extended")) {

                server.getEngine().execute("""
                        CREATE TABLE p26_alter AS (
                            SELECT
                                x,
                                ('v_' || x)::VARCHAR s,
                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 250) * 86_400_000_000L + ((x - 1) % 250) * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);

                final var queryRuntime = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                final var pgMetrics = server.getEngine().getMetrics().pgWireMetrics();
                final String httpLimitSql = "SELECT x, s FROM p26_alter LIMIT 3";
                final String pgPlainSql = "SELECT x, s FROM p26_alter LIMIT 3";
                final String pgBoundSql = "SELECT x, s FROM p26_alter WHERE x > ? LIMIT 3";

                // 1. Warm HTTP and PGWire inline queries and verify 0 mounts while warm.
                Assert.assertEquals(200, httpGet(http, server, httpLimitSql).statusCode());
                final long warmHttpBefore = queryRuntime.getMountCount();
                final HttpResponse<String> warmHttp = httpGet(http, server, httpLimitSql);
                Assert.assertEquals(warmHttp.body(), 200, warmHttp.statusCode());
                TestUtils.assertContains(warmHttp.body(), "\"dataset\":[[1,\"v_1\"],[2,\"v_2\"],[3,\"v_3\"]]");
                Assert.assertEquals("warm HTTP query should run inline", warmHttpBefore, queryRuntime.getMountCount());

                try (PreparedStatement psPlain = pgExtended.prepareStatement(pgPlainSql);
                     PreparedStatement psBound = pgExtended.prepareStatement(pgBoundSql);
                     PreparedStatement psPeer = pgExtendedPeer.prepareStatement(pgPlainSql)) {
                    psPlain.unwrap(PGStatement.class).setPrepareThreshold(1);
                    psBound.unwrap(PGStatement.class).setPrepareThreshold(1);
                    psPeer.unwrap(PGStatement.class).setPrepareThreshold(1);

                    for (int warm = 0; warm < 2; warm++) {
                        try (ResultSet rs = psPlain.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                        psBound.setLong(1, 10L);
                        try (ResultSet rs = psBound.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(11L, rs.getLong(1));
                        }
                        try (ResultSet rs = psPeer.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                    }

                    final long warmPgBefore = queryRuntime.getMountCount();
                    final long warmPgStartedBefore = pgMetrics.startedQueriesCount();
                    final long warmPgCompletedBefore = pgMetrics.completedQueriesCount();
                    try (ResultSet rs = psPlain.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(1L, rs.getLong(1));
                    }
                    psBound.setLong(1, 10L);
                    try (ResultSet rs = psBound.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(11L, rs.getLong(1));
                    }
                    Assert.assertEquals("warm PGWire queries should run inline", warmPgBefore, queryRuntime.getMountCount());
                    Assert.assertEquals("warm inline PGWire started count", warmPgStartedBefore + 2, pgMetrics.startedQueriesCount());
                    Assert.assertEquals("warm inline PGWire completed count", warmPgCompletedBefore + 2, pgMetrics.completedQueriesCount());

                    // 2. ALTER TABLE invalidates cached plans (TableReferenceOutOfDateException):
                    //    BOTH HTTP and PGWire MUST hand off to queryHost to recompile, never recompile on network threads,
                    //    and PGWire metrics must count each recompiled execution exactly once (+1 start / +1 complete).
                    server.getEngine().execute("ALTER TABLE p26_alter ADD COLUMN extra INT");

                    final long httpRecompileBefore = queryRuntime.getMountCount();
                    final HttpResponse<String> httpAfterAlter = httpGet(http, server, httpLimitSql);
                    Assert.assertEquals(httpAfterAlter.body(), 200, httpAfterAlter.statusCode());
                    TestUtils.assertContains(httpAfterAlter.body(), "\"dataset\":[[1,\"v_1\"],[2,\"v_2\"],[3,\"v_3\"]]");
                    Assert.assertTrue("stale cached HTTP plan must hand off to queryHost for recompile",
                            queryRuntime.getMountCount() > httpRecompileBefore);

                    // Freshly cached HTTP plan returns to 0 mounts on the next call.
                    final long httpPostRecompile = queryRuntime.getMountCount();
                    final HttpResponse<String> httpFresh = httpGet(http, server, httpLimitSql);
                    Assert.assertEquals(httpFresh.body(), 200, httpFresh.statusCode());
                    Assert.assertEquals("fresh HTTP plan after recompile should run inline",
                            httpPostRecompile, queryRuntime.getMountCount());

                    final long pgPlainRecompileBefore = queryRuntime.getMountCount();
                    final long pgPlainStartedBefore = pgMetrics.startedQueriesCount();
                    final long pgPlainCompletedBefore = pgMetrics.completedQueriesCount();
                    try (ResultSet rs = psPlain.executeQuery()) {
                        for (long expected = 1; expected <= 3; expected++) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(expected, rs.getLong(1));
                            Assert.assertEquals("v_" + expected, rs.getString(2));
                        }
                        Assert.assertFalse(rs.next());
                    }
                    Assert.assertTrue("stale PGWire prepared plan must hand off to queryHost for recompile",
                            queryRuntime.getMountCount() > pgPlainRecompileBefore);
                    Assert.assertEquals("stale PGWire recompile must not double-count startedQueriesCount",
                            pgPlainStartedBefore + 1, pgMetrics.startedQueriesCount());
                    Assert.assertEquals("stale PGWire recompile must not double-count completedQueriesCount",
                            pgPlainCompletedBefore + 1, pgMetrics.completedQueriesCount());

                    // Peer connection with stale shared plan defers cleanly, reuses replacement plan, and counts +1/+1.
                    final long pgPeerRecompileBefore = queryRuntime.getMountCount();
                    final long pgPeerStartedBefore = pgMetrics.startedQueriesCount();
                    final long pgPeerCompletedBefore = pgMetrics.completedQueriesCount();
                    try (ResultSet rs = psPeer.executeQuery()) {
                        for (long expected = 1; expected <= 3; expected++) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(expected, rs.getLong(1));
                            Assert.assertEquals("v_" + expected, rs.getString(2));
                        }
                        Assert.assertFalse(rs.next());
                    }
                    Assert.assertTrue("stale PGWire peer plan must hand off to queryHost",
                            queryRuntime.getMountCount() > pgPeerRecompileBefore);
                    Assert.assertEquals("stale PGWire peer startedQueriesCount",
                            pgPeerStartedBefore + 1, pgMetrics.startedQueriesCount());
                    Assert.assertEquals("stale PGWire peer completedQueriesCount",
                            pgPeerCompletedBefore + 1, pgMetrics.completedQueriesCount());

                    final long pgBoundRecompileBefore = queryRuntime.getMountCount();
                    final long pgBoundStartedBefore = pgMetrics.startedQueriesCount();
                    final long pgBoundCompletedBefore = pgMetrics.completedQueriesCount();
                    psBound.setLong(1, 20L);
                    try (ResultSet rs = psBound.executeQuery()) {
                        for (long expected = 21; expected <= 23; expected++) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(expected, rs.getLong(1));
                            Assert.assertEquals("v_" + expected, rs.getString(2));
                        }
                        Assert.assertFalse(rs.next());
                    }
                    Assert.assertTrue("stale PGWire bound prepared plan must hand off to queryHost for recompile",
                            queryRuntime.getMountCount() > pgBoundRecompileBefore);
                    Assert.assertEquals("stale PGWire bound startedQueriesCount",
                            pgBoundStartedBefore + 1, pgMetrics.startedQueriesCount());
                    Assert.assertEquals("stale PGWire bound completedQueriesCount",
                            pgBoundCompletedBefore + 1, pgMetrics.completedQueriesCount());

                    // Freshly recompiled PGWire prepared plans run inline again with 0 mounts.
                    final long pgPostRecompile = queryRuntime.getMountCount();
                    try (ResultSet rs = psPlain.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(1L, rs.getLong(1));
                    }
                    psBound.setLong(1, 30L);
                    try (ResultSet rs = psBound.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(31L, rs.getLong(1));
                    }
                    Assert.assertEquals("recompiled PGWire plans should run inline again",
                            pgPostRecompile, queryRuntime.getMountCount());

                    // 2b. PGWire pendingWriters guard: an uncommitted INSERT leaves pendingWriters.size() > 0,
                    //     so a subsequent warm inline-eligible SELECT MUST hand off to queryHost (never commit on network thread).
                    pgExtended.setAutoCommit(false);
                    try {
                        try (Statement ins = pgExtended.createStatement()) {
                            ins.execute("INSERT INTO p26_alter VALUES (501, 'v_501', '2024-01-03T00:00:00.000000Z', 7)");
                        }
                        final long pgPendingWriterMountsBefore = queryRuntime.getMountCount();
                        try (ResultSet rs = psPlain.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertEquals(1L, rs.getLong(1));
                        }
                        Assert.assertTrue("PGWire SELECT with pendingWriters > 0 must mount on queryHost",
                                queryRuntime.getMountCount() > pgPendingWriterMountsBefore);
                        pgExtended.commit();
                    } finally {
                        pgExtended.setAutoCommit(true);
                    }
                    // Once committed (pendingWriters empty), warm psPlain returns to inline 0 mounts.
                    final long pgAfterCommitMounts = queryRuntime.getMountCount();
                    try (ResultSet rs = psPlain.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(1L, rs.getLong(1));
                    }
                    Assert.assertEquals("PGWire SELECT after commit should run inline again",
                            pgAfterCommitMounts, queryRuntime.getMountCount());
                }

                // 3. Unbounded row-skipping & negative LIMIT queries MUST mount on queryHost even when warm in cache.
                final String highSkipSql = "SELECT x FROM long_sequence(1_000_000) LIMIT 999_995, 1_000_000";
                final String negLimitSql = "SELECT x FROM long_sequence(1_000_000) LIMIT -3";
                final String laggingLimitSql = "SELECT x FROM long_sequence(1_000_000) LIMIT 999_995, -2";
                Assert.assertEquals(200, httpGet(http, server, highSkipSql).statusCode());
                Assert.assertEquals(200, httpGet(http, server, negLimitSql).statusCode());
                Assert.assertEquals(200, httpGet(http, server, laggingLimitSql).statusCode());

                final long highSkipBefore = queryRuntime.getMountCount();
                final HttpResponse<String> rHighSkip = httpGet(http, server, highSkipSql);
                Assert.assertEquals(rHighSkip.body(), 200, rHighSkip.statusCode());
                TestUtils.assertContains(rHighSkip.body(), "\"dataset\":[[999996],[999997],[999998],[999999],[1000000]]");
                Assert.assertTrue("high-skip LIMIT must mount on queryHost", queryRuntime.getMountCount() > highSkipBefore);

                final long negBefore = queryRuntime.getMountCount();
                final HttpResponse<String> rNeg = httpGet(http, server, negLimitSql);
                Assert.assertEquals(rNeg.body(), 200, rNeg.statusCode());
                TestUtils.assertContains(rNeg.body(), "\"dataset\":[[999998],[999999],[1000000]]");
                Assert.assertTrue("negative LIMIT must mount on queryHost", queryRuntime.getMountCount() > negBefore);

                final long lagBefore = queryRuntime.getMountCount();
                final HttpResponse<String> rLag = httpGet(http, server, laggingLimitSql);
                Assert.assertEquals(rLag.body(), 200, rLag.statusCode());
                TestUtils.assertContains(rLag.body(), "\"dataset\":[[999996],[999997],[999998]]");
                Assert.assertTrue("lagging negative-hi LIMIT must mount on queryHost", queryRuntime.getMountCount() > lagBefore);

                // 4. Converting non-active native partition to Parquet demotes cached HTTP factory so subsequent hits mount before getCursor().
                server.getEngine().execute("ALTER TABLE p26_alter CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
                final long pq1Before = queryRuntime.getMountCount();
                final HttpResponse<String> pq1 = httpGet(http, server, httpLimitSql);
                Assert.assertEquals(pq1.body(), 200, pq1.statusCode());
                TestUtils.assertContains(pq1.body(), "\"dataset\":[[1,\"v_1\"],[2,\"v_2\"],[3,\"v_3\"]]");
                Assert.assertTrue("Parquet query pass 1 must mount on queryHost", queryRuntime.getMountCount() > pq1Before);

                final long pq2Before = queryRuntime.getMountCount();
                final HttpResponse<String> pq2 = httpGet(http, server, httpLimitSql);
                Assert.assertEquals(pq2.body(), 200, pq2.statusCode());
                Assert.assertTrue("demoted Parquet query pass 2 must mount on queryHost", queryRuntime.getMountCount() > pq2Before);
            }
        });
    }

    @Test
    public void testHttpRecompileMountsOwnerAndRetriesEntryUnavailableWithoutDoubleMetrics() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Map<String, String> overrides = new HashMap<>();
            overrides.put("QDB_CAIRO_SQL_QUERY_ENGINE", "batch");
            overrides.put("QDB_HTTP_NET_BIND_TO", "127.0.0.1:0");
            overrides.put("QDB_HTTP_MIN_ENABLED", "false");
            overrides.put("QDB_PG_ENABLED", "false");
            overrides.put("QDB_LINE_TCP_ENABLED", "false");
            overrides.put("QDB_HTTP_WORKER_COUNT", "1");
            overrides.put("QDB_SHARED_QUERY_WORKER_COUNT", "2");
            overrides.put("QDB_METRICS_ENABLED", "true");

            final Map<String, String> env = new HashMap<>(System.getenv());
            env.putAll(overrides);
            env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");

            final AtomicReference<RecompileObservingEngine> engineHolder = new AtomicReference<>();
            final Bootstrap bootstrap = new Bootstrap(
                    new PropBootstrapConfiguration() {
                        @Override
                        public Map<String, String> getEnv() {
                            return env;
                        }

                        @Override
                        public ServerConfiguration getServerConfiguration(Bootstrap b) throws Exception {
                            return newTestServerConfiguration(b, env, overrides, null);
                        }
                    },
                    getServerMainArgs(root)
            ) {
                @Override
                public CairoEngine newCairoEngine() {
                    final RecompileObservingEngine engine = new RecompileObservingEngine(
                            getConfiguration().getCairoConfiguration(),
                            getDurabilityFailureHandler()
                    );
                    engineHolder.set(engine);
                    return engine;
                }
            };

            try (TestServerMain server = new TestServerMain(bootstrap);
                 HttpClient http = HttpClient.newHttpClient()) {
                server.start();
                final RecompileObservingEngine obsEngine = engineHolder.get();
                Assert.assertNotNull(obsEngine);
                final FiberRuntime queryRuntime = server.getWorkerPoolManager().getSharedPoolQuery().getFiberRuntime();
                obsEngine.expectedQueryHost = queryRuntime;

                obsEngine.execute("""
                        CREATE TABLE p26_recomp AS (
                            SELECT x, ('v_' || x)::VARCHAR s, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);

                final String sql = "SELECT x, s FROM p26_recomp LIMIT 3";
                final var jsonMetrics = obsEngine.getMetrics().jsonQueryMetrics();

                // Warm cache, then confirm warm hit runs inline with 0 queryHost mounts.
                Assert.assertEquals(200, httpGet(http, server, sql).statusCode());
                final long warmMounts = queryRuntime.getMountCount();
                Assert.assertEquals(200, httpGet(http, server, sql).statusCode());
                Assert.assertEquals("warm HTTP query should run inline", warmMounts, queryRuntime.getMountCount());

                // Invalidate cached factory via ALTER TABLE so the next HTTP hit triggers QueryHandoff.RECOMPILE.
                obsEngine.execute("ALTER TABLE p26_recomp ADD COLUMN extra INT");

                final long startedBefore = jsonMetrics.startedQueriesCount();
                final long completedBefore = jsonMetrics.completedQueriesCount();
                final long mountsBefore = queryRuntime.getMountCount();

                // Arm observer: first getSqlCompiler() during RECOMPILE throws EntryUnavailableException,
                // second attempt (after onRequestRetry -> queryHost handoff) succeeds.
                obsEngine.armRecompileObservation(true);
                final HttpResponse<String> resp = httpGet(http, server, sql);
                obsEngine.disarmRecompileObservation();

                Assert.assertEquals(resp.body(), 200, resp.statusCode());
                TestUtils.assertContains(resp.body(), "\"dataset\":[[1,\"v_1\"],[2,\"v_2\"],[3,\"v_3\"]]");
                Assert.assertTrue("RECOMPILE must hand off to queryHost", queryRuntime.getMountCount() > mountsBefore);
                Assert.assertEquals("expected 2 getSqlCompiler calls (initial EntryUnavailable + retry)",
                        2, obsEngine.recompileCompilerCalls.get());
                Assert.assertTrue("SqlExecutionOwner must be mounted on first RECOMPILE attempt",
                        obsEngine.isMountedOnFirstAttempt.get());
                Assert.assertTrue("SqlExecutionOwner must be mounted on retried RECOMPILE attempt",
                        obsEngine.isMountedOnRetryAttempt.get());
                Assert.assertTrue("initial RECOMPILE attempt must run on queryHost",
                        obsEngine.isOnQueryHostFirstAttempt.get());
                Assert.assertTrue("retried RECOMPILE attempt must hand back off to queryHost",
                        obsEngine.isOnQueryHostRetryAttempt.get());
                Assert.assertEquals("HTTP RECOMPILE + EntryUnavailable retry must not double-count startedQueriesCount",
                        startedBefore + 1, jsonMetrics.startedQueriesCount());
                Assert.assertEquals("HTTP RECOMPILE + EntryUnavailable retry must count completedQueriesCount once",
                        completedBefore + 1, jsonMetrics.completedQueriesCount());
                TestUtils.assertEventually(() -> Assert.assertEquals(
                        "SqlExecutionOwner must be fully unmounted/ended after HTTP RECOMPILE completes",
                        0,
                        obsEngine.mountedOwners.size()
                ));
            }
        });
    }

    private static final class RecompileObservingEngine extends CairoEngine {
        private final AtomicBoolean hasInjectedEntryUnavailable = new AtomicBoolean();
        private final AtomicBoolean isMountedOnFirstAttempt = new AtomicBoolean();
        private final AtomicBoolean isMountedOnRetryAttempt = new AtomicBoolean();
        private final AtomicBoolean isObservingRecompile = new AtomicBoolean();
        private final AtomicBoolean isOnQueryHostFirstAttempt = new AtomicBoolean();
        private final AtomicBoolean isOnQueryHostRetryAttempt = new AtomicBoolean();
        private final ConcurrentHashMap<Long, Boolean> mountedOwners = new ConcurrentHashMap<>();
        private final AtomicLong nextOwnerId = new AtomicLong(1);
        private final AtomicInteger recompileCompilerCalls = new AtomicInteger();
        private volatile FiberRuntime expectedQueryHost;

        private RecompileObservingEngine(CairoConfiguration configuration, DurabilityFailureHandler handler) {
            super(configuration, new QdbrWalLocker(), true, handler);
        }

        void armRecompileObservation(boolean isInjectingEntryUnavailable) {
            recompileCompilerCalls.set(0);
            isMountedOnFirstAttempt.set(false);
            isMountedOnRetryAttempt.set(false);
            isOnQueryHostFirstAttempt.set(false);
            isOnQueryHostRetryAttempt.set(false);
            hasInjectedEntryUnavailable.set(!isInjectingEntryUnavailable);
            isObservingRecompile.set(true);
        }

        void disarmRecompileObservation() {
            isObservingRecompile.set(false);
        }

        @Override
        public long beginSqlExecution(CharSequence query, SqlExecutionContext executionContext, short compiledQueryType) {
            final long ownerId = nextOwnerId.getAndIncrement();
            mountedOwners.put(ownerId, Boolean.TRUE);
            return ownerId;
        }

        @Override
        public void endSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            mountedOwners.remove(ownerId);
        }

        @Override
        public SqlCompiler getSqlCompiler() {
            if (isObservingRecompile.get()) {
                final int call = recompileCompilerCalls.incrementAndGet();
                final boolean isMounted = !mountedOwners.isEmpty();
                final boolean isOnQueryHost = Fiber.currentRuntime() == expectedQueryHost;
                if (call == 1) {
                    isMountedOnFirstAttempt.set(isMounted);
                    isOnQueryHostFirstAttempt.set(isOnQueryHost);
                    if (hasInjectedEntryUnavailable.compareAndSet(false, true)) {
                        throw EntryUnavailableException.instance("simulated busy compiler pool");
                    }
                } else if (call == 2) {
                    isMountedOnRetryAttempt.set(isMounted);
                    isOnQueryHostRetryAttempt.set(isOnQueryHost);
                }
            }
            return super.getSqlCompiler();
        }

        @Override
        public void mountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            mountedOwners.put(ownerId, Boolean.TRUE);
        }

        @Override
        public void unmountSqlExecution(long ownerId, SqlExecutionContext executionContext) {
            mountedOwners.remove(ownerId);
        }
    }

    private static Connection connectPg(TestServerMain server, String preferQueryMode) throws Exception {
        final Properties props = new Properties();
        props.setProperty("user", "admin");
        props.setProperty("password", "quest");
        props.setProperty("preferQueryMode", preferQueryMode);
        return DriverManager.getConnection(
                "jdbc:postgresql://127.0.0.1:" + server.getPgWireServerPort() + "/qdb",
                props
        );
    }

    private static HttpResponse<String> httpGet(HttpClient client, TestServerMain server, String sql) throws Exception {
        final URI uri = URI.create("http://127.0.0.1:" + server.getHttpServerPort()
                + "/exec?query=" + URLEncoder.encode(sql, StandardCharsets.UTF_8));
        final HttpRequest req = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30)).GET().build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }
}
