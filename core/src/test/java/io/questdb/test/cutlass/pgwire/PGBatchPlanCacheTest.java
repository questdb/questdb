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

import io.questdb.Bootstrap;
import io.questdb.DynamicPropServerConfiguration;
import io.questdb.FactoryProviderFactoryImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.ServerConfiguration;
import io.questdb.ServerMain;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.http.TestHttpClient;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGStatement;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class PGBatchPlanCacheTest extends AbstractBootstrapTest {
    @Test
    public void testBatchSelectCacheWhilePortalIsSuspended() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("metrics.enabled=true", "pg.select.cache.enabled=true", "cairo.sql.query.engine=batch");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final String sql = "select ? as v, x from long_sequence(4)";
                try (Connection first = getConnection("admin", "quest", server.getPgWireServerPort());
                     Connection second = getConnection("admin", "quest", server.getPgWireServerPort());
                     PreparedStatement a = first.prepareStatement(sql);
                     PreparedStatement b = second.prepareStatement(sql)) {
                    first.setAutoCommit(false);
                    second.setAutoCommit(false);
                    try (var warm = second.createStatement()) {
                        warm.execute("select 1");
                    }
                    // a plan serves other connections once an execution of it has completed, as legacy's does
                    try (PreparedStatement warm = second.prepareStatement(sql)) {
                        warm.setInt(1, 0);
                        try (ResultSet rows = warm.executeQuery()) {
                            for (int i = 1; i <= 4; i++) {
                                Assert.assertTrue(rows.next());
                            }
                            Assert.assertFalse(rows.next());
                        }
                    }
                    a.unwrap(PGStatement.class).setPrepareThreshold(1);
                    a.setFetchSize(1);
                    a.setInt(1, 11);
                    try (ResultSet left = a.executeQuery()) {
                        Assert.assertTrue(left.next());
                        Assert.assertEquals(1, left.getLong(2));
                        final var misses = server.getEngine().getMetrics().pgWireMetrics().selectCacheMissCounter();
                        final long before = misses.getValue();
                        b.setInt(1, 22);
                        try (ResultSet right = b.executeQuery()) {
                            for (int i = 1; i <= 4; i++) {
                                Assert.assertTrue(right.next());
                                Assert.assertEquals(22, right.getInt(1));
                                Assert.assertEquals(i, right.getLong(2));
                            }
                            Assert.assertFalse(right.next());
                        }
                        Assert.assertEquals(before, misses.getValue());
                        b.setLong(1, 1L << 36);
                        try (ResultSet right = b.executeQuery()) {
                            Assert.assertTrue(right.next());
                            Assert.assertEquals(1L << 36, right.getLong(1));
                        }
                        Assert.assertTrue(misses.getValue() > before);
                        final long afterLong = misses.getValue();
                        b.setInt(1, 33);
                        try (ResultSet right = b.executeQuery()) {
                            Assert.assertTrue(right.next());
                            Assert.assertEquals(33, right.getInt(1));
                        }
                        Assert.assertEquals(afterLong, misses.getValue());
                        for (int i = 2; i <= 4; i++) {
                            Assert.assertTrue(left.next());
                            Assert.assertEquals(11, left.getInt(1));
                            Assert.assertEquals(i, left.getLong(2));
                        }
                        Assert.assertFalse(left.next());
                    }
                }
            }
        });
    }

    @Test
    public void testCancelOneOfTwoSuspendedPortals() throws Exception {
        assertCancelOneOfTwoSuspendedPortals("mmap");
    }

    @Test
    public void testCancelOneOfTwoSuspendedPortalsReadingColumnFiles() throws Exception {
        assertCancelOneOfTwoSuspendedPortals("io");
    }

    @Test
    public void testDedicatedQueryHostForPreparationAndExecution() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("pg.worker.count=1", "pg.worker.fiber.enabled=true", "shared.query.worker.count=2",
                    "shared.query.worker.fiber.enabled=true", "debug.enable.test.factories=true", "cairo.sql.query.engine=batch");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final QueryParallelFiberDispatcher host = server.getEngine().getMessageBus().getQueryParallelFiberDispatcher();
                Assert.assertNotNull(host);
                final long before = host.getRuntime().getMountCount();
                try (PGResultFormatCodesTest.RawPGClient client = new PGResultFormatCodesTest.RawPGClient(server.getPgWireServerPort())) {
                    Assert.assertEquals("authentication", before, host.getRuntime().getMountCount());
                    client.parseAndSync("select 1");
                    final long prepared = host.getRuntime().getMountCount();
                    Assert.assertTrue("Parse", prepared > before);
                    client.closeUnnamedStatement();
                    Assert.assertEquals("Close/Sync", prepared, host.getRuntime().getMountCount());
                    final AtomicBoolean isQueryHostExpected = new AtomicBoolean(true);
                    final AtomicInteger wrongHost = new AtomicInteger();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record record, int count) {
                            if (host.isCurrentFiberOwned() != isQueryHostExpected.get()) {
                                wrongHost.incrementAndGet();
                            }
                            return true;
                        }
                    });
                    try {
                        Assert.assertEquals(1, client.query("select test_latched_counter()", new short[0]).size());
                        for (String engine : new String[]{"batch", "legacy"}) {
                            isQueryHostExpected.set(engine.equals("batch"));
                            try (Connection connection = DriverManager.getConnection(getPgConnectionUri(server.getPgWireServerPort())
                                    + "?preferQueryMode=simple&options=-cquery_engine%3D" + engine, "admin", "quest");
                                 Statement statement = connection.createStatement();
                                 ResultSet result = statement.executeQuery("select test_latched_counter()")) {
                                Assert.assertTrue(result.next());
                                Assert.assertTrue(result.getBoolean(1));
                                Assert.assertFalse(result.next());
                            }
                        }
                        isQueryHostExpected.set(true);
                        try (Connection connection = getConnection("admin", "quest", server.getPgWireServerPort());
                             PreparedStatement statement = connection.prepareStatement("select x from long_sequence(2500) where test_latched_counter()")) {
                            connection.setAutoCommit(false);
                            statement.setFetchSize(1);
                            try (ResultSet rows = statement.executeQuery()) {
                                Assert.assertTrue(rows.next());
                                Assert.assertEquals(1, rows.getLong(1));
                                rows.setFetchSize(128);
                                for (int n = 2; n <= 2500; n++) {
                                    Assert.assertTrue(rows.next());
                                    Assert.assertEquals(n, rows.getLong(1));
                                }
                                Assert.assertFalse(rows.next());
                            }
                        }
                        Assert.assertEquals(2503, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertEquals(0, wrongHost.get());
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        });
    }

    @Test
    public void testEvictionWhilePortalIsSuspended() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("metrics.enabled=true", "pg.select.cache.enabled=true", "cairo.sql.query.engine=batch");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final String sql = "select x from long_sequence(3)";
                try (Connection first = getConnection("admin", "quest", server.getPgWireServerPort());
                     Connection second = getConnection("admin", "quest", server.getPgWireServerPort());
                     PreparedStatement a = first.prepareStatement(sql);
                     Statement b = second.createStatement()) {
                    first.setAutoCommit(false);
                    a.setFetchSize(1);
                    try (ResultSet left = a.executeQuery()) {
                        Assert.assertTrue(left.next());
                        Assert.assertEquals(1, left.getLong(1));
                        server.resetQueryCache();
                        final var misses = server.getEngine().getMetrics().pgWireMetrics().selectCacheMissCounter();
                        final long before = misses.getValue();
                        try (ResultSet right = b.executeQuery(sql)) {
                            Assert.assertTrue(right.next());
                            Assert.assertEquals(1, right.getLong(1));
                        }
                        Assert.assertTrue(misses.getValue() > before);
                        Assert.assertTrue(left.next());
                        Assert.assertEquals(2, left.getLong(1));
                        Assert.assertTrue(left.next());
                        Assert.assertEquals(3, left.getLong(1));
                        Assert.assertFalse(left.next());
                    }
                    final var misses = server.getEngine().getMetrics().pgWireMetrics().selectCacheMissCounter();
                    final long before = misses.getValue();
                    try (ResultSet right = b.executeQuery(sql)) {
                        Assert.assertTrue(right.next());
                        Assert.assertEquals(1, right.getLong(1));
                    }
                    Assert.assertEquals(before, misses.getValue());
                }
            }
        });
    }

    @Test
    public void testOneGenerationPerCacheIdentityAcrossProtocols() throws Exception {
        // ENGINE-CACHE-01: the requests of one query share two cache identities, the HTTP server's select cache, which
        // QWP reads too, and PG's. The first request of each identity compiles the plan, once. Then HTTP, QWP and PG
        // requests of the query run at once while a suspended PG portal holds the PG plan's own execution, so PG's
        // executions instantiate the plan's descriptors: the server generates the plan exactly once per identity, no
        // HTTP request misses its cache, and every request returns the rows a model of the query computes
        assertMemoryLeak(() -> {
            createDummyConfiguration("metrics.enabled=true", "http.query.cache.enabled=true", "pg.select.cache.enabled=true",
                    "cairo.sql.query.engine=batch", "shared.query.worker.count=2", "http.worker.count=2", "pg.worker.count=2");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                server.getEngine().execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v FROM long_sequence(20_000))");
                final String sql = "SELECT k, count() c, sum(id) s FROM t WHERE v > 3 GROUP BY k ORDER BY k";
                final long[] counts = new long[5];
                final long[] sums = new long[5];
                for (long x = 1; x <= 20_000; x++) {
                    if (x % 100 > 3) {
                        counts[(int) (x % 5)]++;
                        sums[(int) (x % 5)] += x;
                    }
                }
                final StringSink rows = new StringSink();
                final StringSink dataset = new StringSink();
                dataset.put("\"dataset\":[");
                for (int k = 0; k < 5; k++) {
                    rows.put('k').put(k).put(',').put(counts[k]).put(',').put(sums[k]).put('\n');
                    dataset.put(k > 0 ? "," : "").put("[\"k").put(k).put("\",").put(counts[k]).put(',').put(sums[k]).put(']');
                }
                dataset.put(']');
                final String expected = rows.toString();
                final String json = dataset.toString();
                final AtomicInteger generations = new AtomicInteger();
                final AtomicInteger instantiations = new AtomicInteger();
                server.getEngine().getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                        generations.incrementAndGet();
                    }

                    @Override
                    public void onInstantiate() {
                        instantiations.incrementAndGet();
                    }
                });
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();
                final var httpMetrics = server.getEngine().getMetrics().jsonQueryMetrics();
                try (TestHttpClient http = new TestHttpClient();
                     QwpQueryClient qwp = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + httpPort + ";");
                     Connection pg = getConnection("admin", "quest", pgPort)) {
                    qwp.connect();
                    assertHttpRows(http, httpPort, sql, json);
                    Assert.assertEquals("HTTP compiles the plan of its identity", 1, generations.get());
                    assertQwpRows(qwp, sql, expected);
                    Assert.assertEquals("QWP reads the plan HTTP compiled", 1, generations.get());
                    assertPgRows(pg, sql, expected);
                    Assert.assertEquals("PG compiles the plan of its identity", 2, generations.get());
                    final long httpMisses = httpMetrics.cacheMissCounter().getValue();
                    try (Connection holder = getConnection("admin", "quest", pgPort); PreparedStatement held = holder.prepareStatement(sql)) {
                        holder.setAutoCommit(false);
                        held.setFetchSize(1);
                        try (ResultSet portal = held.executeQuery()) {
                            Assert.assertTrue(portal.next());
                            Assert.assertEquals("k0", portal.getString(1));
                            instantiations.set(0);
                            final int threadsPerProtocol = 3;
                            final CyclicBarrier start = new CyclicBarrier(3 * threadsPerProtocol);
                            try (var threads = Executors.newFixedThreadPool(3 * threadsPerProtocol)) {
                                final ObjList<Future<?>> requests = new ObjList<>();
                                for (int i = 0; i < threadsPerProtocol; i++) {
                                    requests.add(threads.submit(() -> {
                                        try (TestHttpClient client = new TestHttpClient()) {
                                            start.await(30, TimeUnit.SECONDS);
                                            for (int round = 0; round < 4; round++) {
                                                assertHttpRows(client, httpPort, sql, json);
                                            }
                                        }
                                        return null;
                                    }));
                                    requests.add(threads.submit(() -> {
                                        try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + httpPort + ";")) {
                                            client.connect();
                                            start.await(30, TimeUnit.SECONDS);
                                            for (int round = 0; round < 4; round++) {
                                                assertQwpRows(client, sql, expected);
                                            }
                                        }
                                        return null;
                                    }));
                                    requests.add(threads.submit(() -> {
                                        try (Connection connection = getConnection("admin", "quest", pgPort)) {
                                            start.await(30, TimeUnit.SECONDS);
                                            for (int round = 0; round < 4; round++) {
                                                assertPgRows(connection, sql, expected);
                                            }
                                        }
                                        return null;
                                    }));
                                }
                                for (int i = 0, n = requests.size(); i < n; i++) {
                                    requests.getQuick(i).get(60, TimeUnit.SECONDS);
                                }
                            }
                            for (int k = 1; k < 5; k++) {
                                Assert.assertTrue(portal.next());
                                Assert.assertEquals("k" + k, portal.getString(1));
                                Assert.assertEquals(counts[k], portal.getLong(2));
                                Assert.assertEquals(sums[k], portal.getLong(3));
                            }
                            Assert.assertFalse(portal.next());
                        }
                        holder.commit();
                    }
                    Assert.assertEquals("the server generates the plan once per cache identity", 2, generations.get());
                    Assert.assertTrue("PG's executions beside the held portal instantiate the plan", instantiations.get() > 0);
                    Assert.assertEquals(httpMisses, httpMetrics.cacheMissCounter().getValue());
                } finally {
                    server.getEngine().getBatchTestHooks().setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testPortalsAcrossParseAndTransactionEndOnBothEngines() throws Exception {
        // A suspended named portal survives the Parse and Execute of another statement, a prepared statement
        // executes twice with new binds, and a portal ends with its transaction, as PostgreSQL's does.
        assertMemoryLeak(() -> {
            createDummyConfiguration("pg.select.cache.enabled=true");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                server.getEngine().execute("create table portal_src as (select x from long_sequence(10))");
                for (String engine : new String[]{"legacy", "batch"}) {
                    try (Connection connection = connect(server.getPgWireServerPort(), engine);
                         PreparedStatement statement = connection.prepareStatement("select x from portal_src where x > ?");
                         PreparedStatement other = connection.prepareStatement("select count() from portal_src where x < ?")) {
                        connection.setAutoCommit(false);
                        statement.setFetchSize(2);
                        for (int execution = 0; execution < 2; execution++) {
                            statement.setLong(1, execution);
                            try (ResultSet rows = statement.executeQuery()) {
                                Assert.assertTrue(rows.next());
                                Assert.assertEquals(engine, execution + 1, rows.getLong(1));
                                other.setLong(1, 4 + execution);
                                try (ResultSet count = other.executeQuery()) {
                                    Assert.assertTrue(count.next());
                                    Assert.assertEquals(engine, 3 + execution, count.getLong(1));
                                    Assert.assertFalse(count.next());
                                }
                                for (long x = execution + 2; x <= 10; x++) {
                                    Assert.assertTrue(rows.next());
                                    Assert.assertEquals(engine, x, rows.getLong(1));
                                }
                                Assert.assertFalse(rows.next());
                            }
                            connection.commit();
                        }
                        statement.setLong(1, 0);
                        try (ResultSet rows = statement.executeQuery()) {
                            Assert.assertTrue(rows.next());
                            Assert.assertTrue(rows.next());
                            connection.commit();
                            final SQLException error = Assert.assertThrows(SQLException.class, () -> {
                                while (rows.next()) {
                                    rows.getLong(1);
                                }
                            });
                            TestUtils.assertContains(error.getMessage(), "portal does not exist");
                        }
                        connection.rollback();
                        statement.setLong(1, 8);
                        try (ResultSet rows = statement.executeQuery()) {
                            Assert.assertTrue(rows.next());
                            Assert.assertEquals(engine, 9, rows.getLong(1));
                            Assert.assertTrue(rows.next());
                            Assert.assertEquals(engine, 10, rows.getLong(1));
                            Assert.assertFalse(rows.next());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPreparedStatementAfterPartitionConvertedToParquet() throws Exception {
        // the cached plan of a prepared statement reads the column files explicitly, which a partition that turned to
        // Parquet since refuses: its next execution compiles it again, into a plan that reads the pages of its file so
        assertMemoryLeak(() -> {
            createDummyConfiguration("metrics.enabled=true", "pg.select.cache.enabled=true", "cairo.sql.query.engine=batch",
                    "cairo.sql.batch.read.mode=io");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final var engine = server.getEngine();
                engine.execute("CREATE TABLE t AS (SELECT x, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final String sql = "SELECT count(), sum(x) FROM t WHERE x > ?";
                try (Connection connection = getConnection("admin", "quest", server.getPgWireServerPort());
                     PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.unwrap(PGStatement.class).setPrepareThreshold(1);
                    Assert.assertTrue(explain(connection, "SELECT count(), sum(x) FROM t WHERE x > 10").contains("read: io"));
                    statement.setLong(1, 10);
                    assertCountAndSum(statement, 90, 4_995);
                    final var misses = engine.getMetrics().pgWireMetrics().selectCacheMissCounter();
                    final long before = misses.getValue();
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                    for (int i = 0; i < 2; i++) {
                        assertCountAndSum(statement, 90, 4_995);
                    }
                    Assert.assertEquals(before + 1, misses.getValue());
                    Assert.assertTrue(explain(connection, "SELECT count(), sum(x) FROM t WHERE x > 10").contains("read: io"));
                }
            }
        });
    }

    @Test
    public void testSharedPreparedStatementsAfterTableReplacement() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("metrics.enabled=true", "pg.select.cache.enabled=true", "cairo.sql.query.engine=batch");
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final var engine = server.getEngine();
                engine.execute("create table src as (select 11 v from long_sequence(1))");
                final String sql = "select v from src";
                try (Connection first = getConnection("admin", "quest", server.getPgWireServerPort());
                     Connection second = getConnection("admin", "quest", server.getPgWireServerPort());
                     PreparedStatement a = first.prepareStatement(sql);
                     PreparedStatement b = second.prepareStatement(sql)) {
                    a.unwrap(PGStatement.class).setPrepareThreshold(1);
                    b.unwrap(PGStatement.class).setPrepareThreshold(1);
                    assertValue(a, 11);
                    final var misses = engine.getMetrics().pgWireMetrics().selectCacheMissCounter();
                    final long before = misses.getValue();
                    assertValue(b, 11);
                    Assert.assertEquals(before, misses.getValue());
                    engine.execute("drop table src");
                    engine.execute("create table src as (select 22 v from long_sequence(1))");
                    assertValue(a, 22);
                    final long afterRecompile = misses.getValue();
                    assertValue(b, 22);
                    try (Statement fresh = second.createStatement();
                         ResultSet rs = fresh.executeQuery(sql)) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(22, rs.getInt(1));
                    }
                    Assert.assertEquals(afterRecompile, misses.getValue());
                }
            }
        });
    }

    @Test
    public void testInvalidatedBatchPortalKeepsLongBindWhileLegacyRuns() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("pg.worker.count=1", "shared.query.worker.count=2", "debug.enable.test.factories=true");
            try (TestServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final int port = server.getPgWireServerPort();
                final String sql = "select x + ? as v from portal_src where test_latched_counter()";
                final long bind = (1L << 38) + 17;
                final AtomicInteger batchRowCount = new AtomicInteger();
                final AtomicInteger legacyRowCount = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record row, int count) {
                        (row instanceof BatchRecord ? batchRowCount : legacyRowCount).incrementAndGet();
                        return true;
                    }
                });
                try (Connection batch = connect(port, "batch"); Connection legacy = connect(port, "legacy");
                     PreparedStatement a = batch.prepareStatement(sql); PreparedStatement b = legacy.prepareStatement(sql)) {
                    server.execute("create table portal_src as (select 10L x)");
                    a.unwrap(PGStatement.class).setPrepareThreshold(1);
                    a.setLong(1, bind);
                    Assert.assertEquals(Types.BIGINT, a.getParameterMetaData().getParameterType(1));
                    try (ResultSet first = a.executeQuery()) {
                        Assert.assertTrue(first.next());
                        Assert.assertEquals(bind + 10, first.getLong(1));
                        Assert.assertFalse(first.next());
                    }
                    server.execute("drop table portal_src");
                    server.execute("create table portal_src as (select x + 100L x from long_sequence(301))");
                    batch.setAutoCommit(false);
                    a.setFetchSize(100);
                    a.setLong(1, bind + 1);
                    b.setLong(1, -bind);
                    batchRowCount.set(0);
                    try (ResultSet resumed = a.executeQuery()) {
                        for (int row = 1; row <= 301; row++) {
                            Assert.assertTrue(resumed.next());
                            Assert.assertEquals(bind + 1 + 100 + row, resumed.getLong(1));
                            if (row % 100 == 0) {
                                try (ResultSet other = b.executeQuery()) {
                                    for (int r = 1; r <= 301; r++) {
                                        Assert.assertTrue(other.next());
                                        Assert.assertEquals(100 + r - bind, other.getLong(1));
                                    }
                                    Assert.assertFalse(other.next());
                                }
                            }
                        }
                        Assert.assertFalse(resumed.next());
                    }
                    Assert.assertEquals(Types.BIGINT, a.getParameterMetaData().getParameterType(1));
                    Assert.assertEquals(301, batchRowCount.get());
                    Assert.assertEquals(3 * 301, legacyRowCount.get());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    private static void assertCountAndSum(PreparedStatement statement, long count, long sum) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(count, rs.getLong(1));
            Assert.assertEquals(sum, rs.getLong(2));
            Assert.assertFalse(rs.next());
        }
    }

    private static void assertHttpRows(TestHttpClient client, int port, String sql, String json) {
        final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
        params.put("query", sql);
        client.assertGetContains("/exec", json, params, null, null, port);
    }

    private static void assertPgRows(Connection connection, String sql, String expected) throws SQLException {
        final StringSink rows = new StringSink();
        try (PreparedStatement statement = connection.prepareStatement(sql); ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                rows.put(result.getString(1)).put(',').put(result.getLong(2)).put(',').put(result.getLong(3)).put('\n');
            }
        }
        TestUtils.assertEquals(expected, rows);
    }

    private static void assertQwpRows(QwpQueryClient client, String sql, String expected) {
        final StringSink rows = new StringSink();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    rows.put(batch.getString(0, row)).put(',').put(batch.getLongValue(1, row)).put(',').put(batch.getLongValue(2, row)).put('\n');
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                Assert.fail("QWP query failed: " + message);
            }
        });
        TestUtils.assertEquals(expected, rows);
    }

    private static void assertCancelOneOfTwoSuspendedPortals(String readMode) throws Exception {
        assertMemoryLeak(() -> {
            // LEGACY portals run directly on the PG worker pool; OpenStage.hold parks the second portal's
            // worker while the concurrent BATCH portal still needs a PG worker to read its next message.
            createDummyConfiguration("pg.worker.count=2", "shared.query.worker.count=2",
                    "pg.select.cache.enabled=true", "cairo.sql.query.engine=batch", "cairo.sql.batch.read.mode=" + readMode);
            final OpenStage stage = new OpenStage();
            try (ServerMain server = createWithManualWalRun(stage)) {
                server.start();
                server.getEngine().execute("create table coexist_src as (select x from long_sequence(5000))");
                final boolean isExplicitRead = readMode.equals("io");
                assertPortalInterruption(server, stage, isExplicitRead, "batch", "batch", false);
                for (boolean close : new boolean[]{false, true}) {
                    assertPortalInterruption(server, stage, isExplicitRead, "legacy", "batch", close);
                    assertPortalInterruption(server, stage, isExplicitRead, "batch", "legacy", close);
                }
            }
        });
    }

    private static void assertPortalInterruption(ServerMain server, OpenStage stage, boolean isExplicitRead, String firstEngine, String secondEngine,
                                                 boolean close) throws Exception {
        final String sql = "select x from coexist_src";
        final int port = server.getPgWireServerPort();
        final var engine = server.getEngine();
        final int readersBefore = engine.getBusyReaderCount();
        final int snapshotRows;
        try (TableReader reader = engine.getReader(engine.verifyTableName("coexist_src"))) {
            snapshotRows = Math.toIntExact(reader.size());
        }
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        engine.releaseAllReaders();
        engine.setReaderListener(stage);
        try (Connection first = connect(port, firstEngine); Connection second = connect(port, secondEngine);
             Connection control = getConnection("admin", "quest", port);
             PreparedStatement a = first.prepareStatement(sql);
             PreparedStatement b = second.prepareStatement(sql);
             Statement observer = control.createStatement();
             var executor = Executors.newSingleThreadExecutor()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            a.setFetchSize(1);
            b.setFetchSize(1);
            try (ResultSet left = a.executeQuery()) {
                Assert.assertTrue(left.next());
                Assert.assertEquals(1, left.getLong(1));
                stage.arm(reading, release);
                final var opening = executor.submit(() -> b.executeQuery());
                try {
                    Assert.assertTrue(reading.await(5, TimeUnit.SECONDS));
                    // the batch scan of the second portal reads the column files where it reads explicitly
                    Assert.assertEquals(isExplicitRead && secondEngine.equals("batch"), stage.isHeldAtRead);
                    engine.execute("insert into coexist_src values (" + (snapshotRows + 1) + ")");
                    Assert.assertTrue(left.next());
                    Assert.assertEquals(2, left.getLong(1));
                } finally {
                    release.countDown();
                }
                try (ResultSet right = opening.get(10, TimeUnit.SECONDS)) {
                    Assert.assertTrue(right.next());
                    Assert.assertEquals(1, right.getLong(1));
                    try (ResultSet active = observer.executeQuery("select count(), max(query_id) from query_activity() where query = '" + sql + "'")) {
                        Assert.assertTrue(active.next());
                        Assert.assertEquals(2, active.getInt(1));
                        if (!close) {
                            engine.execute("cancel query " + active.getLong(2));
                        }
                    }
                    if (close) {
                        right.close();
                        second.commit();
                    } else {
                        right.setFetchSize(snapshotRows);
                        final SQLException error = Assert.assertThrows(SQLException.class, () -> {
                            while (right.next()) {
                                right.getLong(1);
                            }
                        });
                        TestUtils.assertContains(error.getMessage(), "cancelled by user");
                    }
                    left.setFetchSize(snapshotRows);
                    for (int i = 3; i <= snapshotRows; i++) {
                        Assert.assertTrue(left.next());
                        Assert.assertEquals(i, left.getLong(1));
                    }
                    Assert.assertFalse(left.next());
                }
            }
            second.rollback();
            try (ResultSet reopened = b.executeQuery()) {
                Assert.assertTrue(reopened.next());
                Assert.assertEquals(1, reopened.getLong(1));
            }
            try (ResultSet fresh = observer.executeQuery("select count(), max(x) from coexist_src")) {
                Assert.assertTrue(fresh.next());
                Assert.assertEquals(snapshotRows + 1, fresh.getInt(1));
                Assert.assertEquals(snapshotRows + 1, fresh.getInt(2));
            }
        } finally {
            stage.disarm();
            release.countDown();
            engine.setReaderListener(null);
        }
        TestUtils.assertEventually(() -> Assert.assertEquals(readersBefore, engine.getBusyReaderCount()));
    }

    private static Connection connect(int port, String engine) throws SQLException {
        return DriverManager.getConnection(getPgConnectionUri(port) + "?options=-cquery_engine%3D" + engine, "admin", "quest");
    }

    /**
     * A server whose WAL the test applies, over files facade {@code ff}.
     */
    private static TestServerMain createWithManualWalRun(FilesFacade ff) {
        return new TestServerMain(new Bootstrap(new PropBootstrapConfiguration() {
            @Override
            public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                return new DynamicPropServerConfiguration(
                        bootstrap.getRootDirectory(),
                        bootstrap.loadProperties(),
                        getEnv(),
                        bootstrap.getLog(),
                        bootstrap.getBuildInformation(),
                        ff,
                        bootstrap.getMicrosecondClock(),
                        FactoryProviderFactoryImpl.INSTANCE
                );
            }
        }, getServerMainArgs())) {
            @Override
            protected void setupWalApplyJob(WorkerPool workerPool, CairoEngine engine, int sharedQueryWorkerCount) {
            }
        };
    }

    /**
     * The plan EXPLAIN shows for {@code sql} on {@code connection}, a line a row.
     */
    private static String explain(Connection connection, String sql) throws SQLException {
        final StringSink plan = new StringSink();
        try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery("EXPLAIN " + sql)) {
            while (rs.next()) {
                plan.put(rs.getString(1)).put('\n');
            }
        }
        return plan.toString();
    }

    private static void assertValue(PreparedStatement statement, int value) throws Exception {
        try (ResultSet rs = statement.executeQuery()) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(value, rs.getInt(1));
            Assert.assertFalse(rs.next());
        }
    }

    /**
     * Stages the open of a portal over table {@code coexist_src}: once armed, the open holds where it first reads the
     * table, until the test releases it. A scan over mapped pages first opens a partition of its reader, which the
     * reader listener sees; one that reads the column files explicitly first reads a file from its start.
     */
    private static final class OpenStage extends FilesFacadeImpl implements ReaderPool.ReaderListener {
        private final Set<Long> fds = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        // whether the armed open held at a read of a column file rather than at the open of a partition
        private volatile boolean isHeldAtRead;
        private volatile CountDownLatch reading;
        private volatile CountDownLatch release;

        @Override
        public boolean close(long fd) {
            fds.remove(fd);
            return super.close(fd);
        }

        @Override
        public void onOpenPartition(TableReader reader, int partitionIndex) {
            if (reader.getTableToken().getTableName().equals("coexist_src")) {
                hold(false);
            }
        }

        @Override
        public long openRO(LPSZ name) {
            return track(super.openRO(name), name);
        }

        @Override
        public long openRODirect(LPSZ name) {
            return track(super.openRODirect(name), name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return track(super.openRONoCache(name), name);
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            if (offset == 0 && fds.contains(fd)) {
                hold(true);
            }
            return super.read(fd, buf, len, offset);
        }

        private void arm(CountDownLatch reading, CountDownLatch release) {
            this.reading = reading;
            this.release = release;
            isArmed.set(true);
        }

        private void disarm() {
            isArmed.set(false);
        }

        private void hold(boolean isRead) {
            if (isArmed.compareAndSet(true, false)) {
                isHeldAtRead = isRead;
                reading.countDown();
                try {
                    Assert.assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        }

        private long track(long fd, LPSZ name) {
            if (Utf8s.containsAscii(name, "coexist_src") && Utf8s.endsWithAscii(name, ".d")) {
                fds.add(fd);
            }
            return fd;
        }
    }
}
