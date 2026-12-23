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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.pgwire.DefaultPGCircuitBreakerRegistry;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Os;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.ParallelHashJoinTestUtils;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Drives the parallel hash join through PG wire with the real pgjdbc driver: named statements whose
 * bind variables sit in a LEFT join's ON residual, in the probe input's WHERE clause, in a post-join
 * filter and in a WHERE conjunct that a swapped join runs once per row it streams, and a LIKE pattern
 * over a small build of several frames, whose filter the build's rounds run on the workers, each
 * executed many times with new values, in text and binary transfer, against a server whose
 * connections run the operator and one whose connections run the ordinary plan, and a walking join
 * that the driver fetches seven rows at a time while the query workers join the frames ahead of the
 * one the server's cursor holds. The two servers return the same rows in the same order. So does a
 * statement whose join keeps the ordinary plan on both, as that plan may switch the input it hashes.
 */
public class PGAsyncHashJoinTest extends BasePGTest {
    // [lo, hi]: the values each execution binds.
    private static final long[][] BINDS = {{3, 40}, {0, 90}, {7, 12}, {100, 200}, {3, 40}};
    private static final String[] QUERIES = {
            // A bind variable in the ON residual and one in the probe's WHERE clause.
            "SELECT f.ts, f.k, f.v, d.w, d.sym FROM f LEFT JOIN d ON f.k = d.k AND d.w > ? WHERE f.v < ?",
            // Both in the WHERE clause: one filters the build, the other is a post-join filter.
            "SELECT f.ts, f.k, f.v, d.w FROM f JOIN d ON f.k = d.k WHERE d.w >= ? AND f.v + d.w < ? AND f.ts IN '2024-01-01'",
            // A residual over both inputs and a bound post-join filter of a LEFT join.
            "SELECT f.k, f.v, d.w FROM f LEFT JOIN d ON f.k = d.k AND d.w + ? > f.v WHERE d.w IS NULL OR d.w < ? ORDER BY f.ts DESC",
            // A residual over the probe row alone, which runs once per probe row with a match, under
            // a bound probe filter, and one with bind variables, which runs over each pair.
            "SELECT f.ts, f.k, f.v, d.w FROM f LEFT JOIN d ON f.k = d.k AND f.v % 3 = 0 WHERE f.v BETWEEN ? AND ?",
            "SELECT f.ts, f.k, f.v, d.w FROM f LEFT JOIN d ON f.k = d.k AND f.v > ? AND f.v < ?",
            // An INNER join of d, the smaller input, which it hashes, with f: a WHERE conjunct of f and
            // d's key, which the join runs once per row of f it streams, before a bound one that stays
            // and runs over the pairs, and one that makes up the whole WHERE.
            "SELECT d.k, f.v, d.w FROM d JOIN f ON d.k = f.k WHERE f.v > d.k + ? AND f.v + d.w < ?",
            "SELECT d.k, f.v, d.w FROM d JOIN f ON d.k = f.k WHERE f.v - d.k BETWEEN ? AND ?",
    };
    private static final StackWalker STACK_WALKER = StackWalker.getInstance();
    private static final String STAGE = HashJoinBuildStage.class.getName();
    private static final int WORKER_COUNT = 4;

    @Test
    public void testPausedPortalLeavesShardFree() throws Exception {
        // A PGWire portal paused via Execute(maxRows = 5) on an AsyncHashJoin must not pin its
        // reduce shard: concurrent ordered parallel queries on the same shard must publish every
        // frame without falling back to local reduction.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> TestUtils.execute(null, (db, compiler, ignore) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(16, db.getMessageBus().getPageFrameReduceQueue(0).getCycle());
            try (SqlExecutionContextImpl setupCtx = new SqlExecutionContextImpl(db, WORKER_COUNT)
                    .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                db.execute("""
                        CREATE TABLE f_pg AS (
                            SELECT (x % 20)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, setupCtx);
                db.execute("CREATE TABLE d_pg AS (SELECT (x % 20)::INT k, x * 10 w FROM long_sequence(40))", setupCtx);
            }

            final String portalSql = "SELECT f.ts, f.v, d.w FROM f_pg f LEFT JOIN d_pg d ON f.k = d.k";
            final String streamSql = "SELECT ts, count() c, sum(v) s FROM f_pg SAMPLE BY 10s";
            final String otherJoinSql = "SELECT f.ts, f.v, d.w FROM f_pg f JOIN d_pg d ON f.k = d.k";

            final StringSink expectedPortal = new StringSink();
            withServer(db, false, WorkerPoolMode.LEGACY, port -> {
                try (
                        Connection conn = getConnection(Mode.EXTENDED, port, false, 1);
                        PreparedStatement stmt = conn.prepareStatement(portalSql);
                        ResultSet rs = stmt.executeQuery()
                ) {
                    while (rs.next()) {
                        expectedPortal.put(rs.getString(1)).put(',').put(rs.getString(2)).put(',').put(rs.getString(3)).put('\n');
                    }
                }
            });

            final String expectedStream;
            final String expectedOtherJoin;
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(db, WORKER_COUNT)
                    .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                ctx.setParallelGroupByEnabled(false);
                ctx.setStreamGroupByEnabled(false);
                try (RecordCursorFactory f = compiler.compile(streamSql, ctx).getRecordCursorFactory()) {
                    expectedStream = ParallelHashJoinTestUtils.result(f, ctx);
                }
                expectedOtherJoin = ParallelHashJoinTestUtils.ordinary(otherJoinSql, ctx);
            }

            final StringSink actualPortal = new StringSink();
            withServer(db, true, WorkerPoolMode.LEGACY, port -> {
                try (Connection conn = getConnection(Mode.EXTENDED, port, false, 1)) {
                    conn.setAutoCommit(false);
                    try (PreparedStatement stmt = conn.prepareStatement(portalSql)) {
                        stmt.setFetchSize(5);
                        try (ResultSet rs = stmt.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            // Record the first row and keep the PGWire portal suspended mid-stream.
                            actualPortal.put(rs.getString(1)).put(',').put(rs.getString(2)).put(',').put(rs.getString(3)).put('\n');

                            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(db, WORKER_COUNT)
                                    .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                                ctx.setParallelHashJoinEnabled(true);
                                ctx.setParallelGroupByEnabled(true);
                                ctx.setStreamGroupByEnabled(true);
                                try (
                                        RecordCursorFactory streamFactory = compiler.compile(streamSql, ctx).getRecordCursorFactory();
                                        RecordCursorFactory otherJoinFactory = compiler.compile(otherJoinSql, ctx).getRecordCursorFactory()
                                ) {
                                    AsyncStreamGroupByRecordCursorFactory streamGroupBy = null;
                                    for (RecordCursorFactory f = streamFactory; f != null; f = f.getBaseFactory()) {
                                        if (f instanceof AsyncStreamGroupByRecordCursorFactory s) {
                                            streamGroupBy = s;
                                            break;
                                        }
                                    }
                                    Assert.assertNotNull(streamGroupBy);
                                    final AsyncStreamGroupByRecordCursorFactory stream = streamGroupBy;
                                    final AsyncHashJoinRecordCursorFactory otherJoin = ParallelHashJoinTestUtils.find(otherJoinFactory);
                                    Assert.assertNotNull(otherJoin);

                                    ParallelHashJoinTestUtils.assertShardFree("SAMPLE BY", () -> {
                                        Assert.assertEquals(expectedStream, ParallelHashJoinTestUtils.result(streamFactory, ctx));
                                        return stream.getLocallyReducedFrameCount();
                                    });
                                    ParallelHashJoinTestUtils.assertShardFree("JOIN", () -> {
                                        Assert.assertEquals(expectedOtherJoin, ParallelHashJoinTestUtils.result(otherJoinFactory, ctx));
                                        return otherJoin.getLocallyReducedFrameCount();
                                    });
                                }
                            }

                            // Resume and drain the rest of the portal.
                            while (rs.next()) {
                                actualPortal.put(rs.getString(1)).put(',').put(rs.getString(2)).put(',').put(rs.getString(3)).put('\n');
                            }
                        }
                    }
                    conn.commit();
                }
            });
            TestUtils.assertEquals(expectedPortal, actualPortal);
        }, configuration, LOG));
    }

    @Test
    public void testCoveringIndexInputPreparedTwice() throws Exception {
        assertMemoryLeak(() -> {
            // The joined sub-query scans a covering index under a parallel filter with a bind variable, once the
            // planner drops its window column, which the statement does not read. The operator does not read such a
            // scan, so the join keeps the ordinary plan, and each execution returns the covered prices.
            execute("CREATE TABLE orders (ts TIMESTAMP, id INT, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 10),
                        ('2024-01-01T00:01:00.000000Z', 2, 20),
                        ('2024-01-01T00:02:00.000000Z', 3, 30)
                    """);
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (id, price), id INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('2024-01-01T00:00:00.000000Z', 'BTC', 1, 100.5),
                        ('2024-01-01T00:00:10.000000Z', 'ETH', 1, 7.5),
                        ('2024-01-01T00:00:20.000000Z', 'BTC', 2, 200.5)
                    """);
            final String sql = """
                    SELECT o.qty, t.price FROM orders o LEFT JOIN (
                        SELECT * FROM (SELECT ts, sym, id, price, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM trades)
                        WHERE sym = 'BTC' AND price > ?
                    ) t ON o.id = t.id ORDER BY o.ts""";
            withServer(true, WorkerPoolMode.LEGACY, port -> {
                for (boolean isBinary : new boolean[]{true, false}) {
                    // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again on
                    // every later execution.
                    try (
                            Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1);
                            PreparedStatement statement = connection.prepareStatement(sql);
                            PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)
                    ) {
                        for (int execution = 0; execution < 2; execution++) {
                            statement.setDouble(1, 50);
                            try (ResultSet resultSet = statement.executeQuery()) {
                                assertResultSet("""
                                        qty[BIGINT],price[DOUBLE]
                                        10,100.5
                                        20,200.5
                                        30,null
                                        """, sink, resultSet);
                            }
                            statement.setDouble(1, 150);
                            try (ResultSet resultSet = statement.executeQuery()) {
                                assertResultSet("""
                                        qty[BIGINT],price[DOUBLE]
                                        10,null
                                        20,200.5
                                        30,null
                                        """, sink, resultSet);
                            }
                        }
                        explain.setDouble(1, 50);
                        try (ResultSet resultSet = explain.executeQuery()) {
                            final StringBuilder plan = new StringBuilder();
                            while (resultSet.next()) {
                                plan.append(resultSet.getString(1)).append('\n');
                            }
                            TestUtils.assertContains(plan, "CoveringIndex on: sym with: ");
                            Assert.assertEquals(plan.toString(), -1, plan.indexOf("Hash Join workers:"));
                        }
                    }
                }
            });
        });
    }

    @Test
    public void testExecuteRowLimitsBoundTheFirstWindow() throws Exception {
        assertMemoryLeak(() -> {
            // f8 holds 96 probe rows, twelve frames of eight rows, each meeting the three rows of its
            // key in d3. Dev mode enables test_fault().
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8);
            execute("CREATE TABLE f8 AS (SELECT (x % 4)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(96)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d3 AS (SELECT (x % 4)::INT k, x * 100 w FROM long_sequence(12))");
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, WorkerPoolMode.LEGACY, port -> readUnderRowLimits(port, expected, false));
            withServer(true, WorkerPoolMode.LEGACY, port -> readUnderRowLimits(port, actual, true));
            Assert.assertTrue(countLines(expected) > 2 * 2 * 96 * 3);
            TestUtils.assertEquals(expected, actual);
        });
    }

    @Test
    public void testNamedStatementThatMaySwitchItsBuild() throws Exception {
        assertMemoryLeak(() -> {
            // m holds 3 rows and tells so, and the bound filter leaves the rows of s unknown, so the ordinary
            // join hashes s until the filter keeps more than 24 of its rows, 8 per row of m, and then hashes m
            // instead. The operator cannot switch, so the statement keeps the ordinary join on both servers.
            // The values keep no row of s, 24 rows, 25 and every row.
            execute("CREATE TABLE m AS (SELECT x::INT id, x::INT k FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id, (x % 9 + 1)::INT k, x v FROM long_sequence(27))");
            final String sql = "SELECT m.id, s.id id1 FROM m JOIN s ON s.k = m.k WHERE s.v > ?";
            final long[] bounds = {27, 3, 2, 0};
            // the rows of s of each key newest first, in m's order, and, once the join hashed m, the rows of s
            // in their order
            final String[] rows = {
                    "",
                    "1,27\n1,18\n1,9\n2,19\n2,10\n3,20\n3,11\n",
                    "1,9\n2,10\n3,11\n1,18\n2,19\n3,20\n1,27\n",
                    "2,1\n3,2\n1,9\n2,10\n3,11\n1,18\n2,19\n3,20\n1,27\n",
            };
            for (boolean isParallel : new boolean[]{false, true}) {
                withServer(isParallel, WorkerPoolMode.LEGACY, port -> {
                    for (boolean isBinary : new boolean[]{true, false}) {
                        // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again
                        // on every later execution.
                        try (Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1)) {
                            // pgjdbc fetches in chunks only outside autocommit.
                            connection.setAutoCommit(false);
                            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                                statement.setFetchSize(7);
                                for (int pass = 0; pass < 2; pass++) {
                                    for (int i = 0; i < bounds.length; i++) {
                                        statement.setLong(1, bounds[i]);
                                        final StringSink actual = new StringSink();
                                        try (ResultSet resultSet = statement.executeQuery()) {
                                            Assert.assertEquals(7, resultSet.getFetchSize());
                                            while (resultSet.next()) {
                                                actual.put(resultSet.getInt(1)).put(',').put(resultSet.getInt(2)).put('\n');
                                            }
                                        }
                                        TestUtils.assertEquals("parallel join: " + isParallel + ", s.v > " + bounds[i], rows[i], actual);
                                    }
                                }
                            }
                            try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
                                explain.setLong(1, bounds[0]);
                                try (ResultSet resultSet = explain.executeQuery()) {
                                    final StringBuilder plan = new StringBuilder();
                                    while (resultSet.next()) {
                                        plan.append(resultSet.getString(1)).append('\n');
                                    }
                                    TestUtils.assertContains(plan, "Hash Join Light");
                                    Assert.assertEquals(plan.toString(), -1, plan.indexOf("Hash Join workers:"));
                                }
                            }
                            connection.commit();
                        }
                    }
                });
            }
        });
    }

    @Test
    public void testNamedStatementWithBuildLikePattern() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f AS (SELECT (x % 9)::INT k, x v, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(120)) TIMESTAMP(ts) PARTITION BY DAY");
            // dp holds 120 rows over three days, far fewer than the configured 300_000, and its scan's
            // filter, which the JIT does not compile, filters its frames in the build's rounds, as the
            // filter's test_latched_counter() records.
            execute("""
                    CREATE TABLE dp AS (
                        SELECT (x % 7)::INT k, x w, CASE WHEN x % 3 = 0 THEN 'bar' || x ELSE 'foo' || x END::VARCHAR vch,
                            timestamp_sequence('2024-01-01', 2_160_000_000) ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT f.ts, f.k, f.v, d.w, d.vch FROM f JOIN (SELECT * FROM dp WHERE vch LIKE ? AND test_latched_counter()) d ON f.k = d.k WHERE f.ts >= '2024'";
            // Patterns that keep some rows, every row and none, executed twice over.
            final String[] patterns = {"%a%", "%", "zzz%", "bar1%"};
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, null, port -> readPatterns(port, sql, patterns, expected, false));
            final AtomicInteger roundCalls = new AtomicInteger();
            final AtomicInteger ownerCalls = new AtomicInteger();
            // The function takes the callback when the statement compiles.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isOnStack("partitionFrame")) {
                        roundCalls.incrementAndGet();
                    } else if (isOnStack("buildOnOwner")) {
                        ownerCalls.incrementAndGet();
                    }
                    return true;
                }
            });
            try {
                withServer(true, null, port -> readPatterns(port, sql, patterns, actual, true));
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertTrue(expected.length() > 0);
            TestUtils.assertEquals(expected, actual);
            Assert.assertTrue(roundCalls.get() > 0);
            Assert.assertEquals(0, ownerCalls.get());
        });
    }

    @Test
    public void testNamedStatementOverAJoinedTableOfManyTextsUnderABoundFilter() throws Exception {
        assertMemoryLeak(() -> {
            // fs.sym holds 300,000 texts, and dt's 100,000 are more than an eighth of them, so a build of
            // every dt row translates the key through each worker's own caches, or through one shared
            // cache once the join reads a row per text, while a bound filter that keeps 100 of dt's rows
            // fills the map of their texts. One statement keeps 100 rows, then every row, then 100 again,
            // and the client fetches 100 rows at a time, so each execution reads past its first rows.
            execute("CREATE TABLE fs (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fs SELECT 'k' || x, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(300_000)");
            execute("CREATE TABLE dt AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(100_000))");
            final String sql = "SELECT fs.ts, fs.sym, dt.w FROM fs JOIN dt ON fs.sym = dt.sym WHERE dt.w <= ? AND fs.ts >= '2024'";
            final long[] bounds = {100, 1_000_000, 100};
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, WorkerPoolMode.LEGACY, port -> readBoundInChunks(port, sql, bounds, expected, false));
            withServer(true, WorkerPoolMode.LEGACY, port -> readBoundInChunks(port, sql, bounds, actual, true));
            // Each pass over the bounds returns 100, 100,000 and 100 rows, twice per transfer format.
            Assert.assertTrue(countLines(expected) > 2 * 2 * (100 + 100_000 + 100));
            TestUtils.assertEquals(expected, actual);
        });
    }

    @Test
    public void testNamedStatementsWithBindVariablesInOnAndWhere() throws Exception {
        assertNamedStatements(null);
    }

    @Test
    public void testNamedStatementsWithBindVariablesOnQueryWorkers() throws Exception {
        assertNamedStatements(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testNamedStatementsWithLimitsThatSwitchSymbolKeyTranslation() throws Exception {
        assertMemoryLeak(() -> {
            // fs.sym holds 300,000 texts, and ds's 1,000 fill the cache, so the join translates its key
            // through one shared cache when it reads at least ceil(300,000 / 16) = 18,750 probe rows
            // first, and through each worker's own cache otherwise. A LIMIT of 18,749 or 10 reads fewer,
            // a LIMIT of 18,750 not, so each execution of a statement may switch.
            execute("CREATE TABLE fs (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fs SELECT 'k' || x, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(300_000)");
            execute("INSERT INTO fs SELECT 'k' || ((x - 1) % 900 + 1), x, timestamp_sequence('2024-03-01', 1_000_000) FROM long_sequence(1_000)");
            execute("CREATE TABLE ds AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(1_000))");
            // A bound LIMIT directly over a join may be negative, which keeps the serial join, so the LIMIT
            // stands over a UNION ALL of joins, whose first one reads the LIMIT's rows.
            final String join = "SELECT fs.ts, fs.sym, ds.w FROM fs LEFT JOIN ds ON fs.sym = ds.sym";
            final String intervalJoin = join + " WHERE fs.ts IN '2024-03-01'";
            final String[] queries = {
                    join + " UNION ALL " + join + " LIMIT ?",
                    intervalJoin + " UNION ALL " + intervalJoin + " LIMIT ?",
            };
            final long[][] limits = {{18_749, 18_750, 18_749}, {10, 1_000_000, 10}};
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, WorkerPoolMode.LEGACY, port -> readLimits(port, queries, limits, expected, false));
            withServer(true, WorkerPoolMode.LEGACY, port -> readLimits(port, queries, limits, actual, true));
            // Each execution of the first statement returns its LIMIT's rows, twice per transfer format.
            Assert.assertTrue(countLines(expected) > 2 * 2 * (18_749 + 18_750 + 18_749));
            TestUtils.assertEquals(expected, actual);
        });
    }

    @Test
    public void testPortalFetchSizeDrainsMultiColumnNativeAndParquetJoins() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);
            execute("CREATE TABLE f_pg AS (SELECT (x % 32)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts " +
                    "FROM long_sequence(128)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dn_pg AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("CREATE TABLE dp_pg AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("ALTER TABLE dp_pg CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-02'");

            for (String dim : new String[]{"dn_pg", "dp_pg"}) {
                final String sql = "SELECT f_pg.v, d.w1 + d.w2 + d.w3 + d.w4 FROM f_pg JOIN " + dim + " d ON f_pg.k = d.k";
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                withServer(false, WorkerPoolMode.LEGACY, port -> readInChunks(port, sql, expected, false));
                withServer(true, WorkerPoolMode.LEGACY, port -> readInChunks(port, sql, actual, true));
                Assert.assertEquals(2 * 2 * 128, countLines(expected));
                TestUtils.assertEquals(expected, actual);
            }
        });
    }

    @Test
    public void testWalkingJoinReadSevenRowsAtATime() throws Exception {
        assertMemoryLeak(() -> {
            // f8 holds 96 probe rows, twelve frames of eight rows, and each meets the three rows of its
            // key in d3, every one of which the residual keeps. pgjdbc fetches seven rows per Execute,
            // so the server's consumer holds a frame across round trips while the query workers join
            // the frames after it: a window of three frames sends the frame two past the one the
            // consumer takes out as it takes it. The connections take the configured frame sizes, and
            // a task's cap of tuples stays at a million, which no frame reaches.
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1_000_000);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
            execute("CREATE TABLE f8 AS (SELECT (x % 4)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(96)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d3 AS (SELECT (x % 4)::INT k, x * 100 w FROM long_sequence(12))");
            final String sql = "SELECT f8.v, d3.w FROM f8 LEFT JOIN d3 ON f8.k = d3.k AND d3.w > f8.v";
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, WorkerPoolMode.LEGACY, port -> readInChunks(port, sql, expected, false));
            withServer(true, WorkerPoolMode.LEGACY, port -> readInChunks(port, sql, actual, true));
            // Each of the 96 probe rows yields three rows, in binary and text transfer, twice each.
            Assert.assertEquals(2 * 2 * 96 * 3, countLines(expected));
            TestUtils.assertEquals(expected, actual);
        });
    }

    private static String explain(Connection connection, String sql, long[] values) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("EXPLAIN " + sql)) {
            statement.setLong(1, values[0]);
            statement.setLong(2, values[1]);
            try (ResultSet resultSet = statement.executeQuery()) {
                final StringBuilder plan = new StringBuilder();
                while (resultSet.next()) {
                    plan.append(resultSet.getString(1)).append('\n');
                }
                return plan.toString();
            }
        }
    }

    private static String explain(Connection connection, String sql) throws SQLException {
        try (
                PreparedStatement statement = connection.prepareStatement("EXPLAIN " + sql);
                ResultSet resultSet = statement.executeQuery()
        ) {
            final StringBuilder plan = new StringBuilder();
            while (resultSet.next()) {
                plan.append(resultSet.getString(1)).append('\n');
            }
            return plan.toString();
        }
    }

    private static long countLines(CharSequence text) {
        long lines = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            if (text.charAt(i) == '\n') {
                lines++;
            }
        }
        return lines;
    }

    private static boolean isOnStack(String methodName) {
        return STACK_WALKER.walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(STAGE) && frame.getMethodName().equals(methodName)));
    }

    private void assertNamedStatements(@Nullable WorkerPoolMode queryPoolMode) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f AS (SELECT (x % 9)::INT k, x v, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(120)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d AS (SELECT CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 7)::INT END k, x w, ('s' || (x % 3))::SYMBOL sym FROM long_sequence(40))");
            // The rows of every query and bind set, read through the ordinary plan.
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            withServer(false, queryPoolMode, port -> read(port, expected, false));
            withServer(true, queryPoolMode, port -> read(port, actual, true));
            Assert.assertTrue(expected.length() > 0);
            TestUtils.assertEquals(expected, actual);
        });
    }

    // Executes every query's named statement with every bind set, twice over, in binary and text
    // transfer, and appends the rows to the sink.
    private void read(int port, StringSink sink, boolean isParallel) throws Exception {
        final StringSink rows = new StringSink();
        for (boolean isBinary : new boolean[]{true, false}) {
            for (String sql : QUERIES) {
                // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again
                // on every later execution.
                try (
                        Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1);
                        PreparedStatement statement = connection.prepareStatement(sql)
                ) {
                    for (int pass = 0; pass < 2; pass++) {
                        for (long[] values : BINDS) {
                            statement.setLong(1, values[0]);
                            statement.setLong(2, values[1]);
                            try (ResultSet resultSet = statement.executeQuery()) {
                                rows.clear();
                                printToSink(rows, resultSet, null);
                            }
                            sink.put(sql).put(' ').put(values[0]).put(',').put(values[1]).put('\n').put(rows);
                        }
                    }
                    final String plan = explain(connection, sql, BINDS[0]);
                    Assert.assertEquals(plan, isParallel, plan.contains("Hash Join workers:"));
                }
            }
        }
    }

    // Executes each query's named statement with each of its LIMITs, twice over, in binary and text
    // transfer, and appends the rows to the sink.
    private void readLimits(int port, String[] queries, long[][] limits, StringSink sink, boolean isParallel) throws Exception {
        final StringSink rows = new StringSink();
        for (boolean isBinary : new boolean[]{true, false}) {
            for (int q = 0; q < queries.length; q++) {
                // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again
                // on every later execution.
                try (
                        Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1);
                        PreparedStatement statement = connection.prepareStatement(queries[q])
                ) {
                    for (int pass = 0; pass < 2; pass++) {
                        for (long limit : limits[q]) {
                            statement.setLong(1, limit);
                            try (ResultSet resultSet = statement.executeQuery()) {
                                rows.clear();
                                printToSink(rows, resultSet, null);
                            }
                            sink.put(queries[q]).put(' ').put(limit).put('\n').put(rows);
                        }
                    }
                    try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + queries[q])) {
                        explain.setLong(1, limits[q][0]);
                        try (ResultSet resultSet = explain.executeQuery()) {
                            final StringBuilder plan = new StringBuilder();
                            while (resultSet.next()) {
                                plan.append(resultSet.getString(1)).append('\n');
                            }
                            Assert.assertEquals(plan.toString(), isParallel, plan.indexOf("Hash Join workers:") > -1);
                            Assert.assertTrue(plan.toString(), plan.indexOf("symbolKeyJoin: true") > -1);
                        }
                    }
                }
            }
        }
    }

    // Executes the query's prepared statement twice, in binary and text transfer, fetching seven rows
    // per Execute, and appends the rows to the sink.
    private void readInChunks(int port, String sql, StringSink sink, boolean isParallel) throws Exception {
        for (boolean isBinary : new boolean[]{true, false}) {
            try (Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1)) {
                // pgjdbc fetches in chunks only outside autocommit.
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setFetchSize(7);
                    for (int execution = 0; execution < 2; execution++) {
                        try (ResultSet resultSet = statement.executeQuery()) {
                            Assert.assertEquals(7, resultSet.getFetchSize());
                            while (resultSet.next()) {
                                sink.put(resultSet.getLong(1)).put(',').put(resultSet.getLong(2)).put('\n');
                            }
                        }
                    }
                }
                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
                    try (ResultSet resultSet = explain.executeQuery()) {
                        final StringBuilder plan = new StringBuilder();
                        while (resultSet.next()) {
                            plan.append(resultSet.getString(1)).append('\n');
                        }
                        Assert.assertEquals(plan.toString(), isParallel, plan.indexOf("Hash Join workers:") > -1);
                    }
                }
                connection.commit();
            }
        }
    }

    // Executes the query's named statement with each bound value, twice over, in binary and text
    // transfer, fetching 100 rows per Execute, and appends the rows to the sink.
    private void readBoundInChunks(int port, String sql, long[] values, StringSink sink, boolean isParallel) throws Exception {
        final StringSink rows = new StringSink();
        for (boolean isBinary : new boolean[]{true, false}) {
            try (Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1)) {
                // pgjdbc fetches in chunks only outside autocommit.
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setFetchSize(100);
                    for (int pass = 0; pass < 2; pass++) {
                        for (long value : values) {
                            statement.setLong(1, value);
                            try (ResultSet resultSet = statement.executeQuery()) {
                                rows.clear();
                                printToSink(rows, resultSet, null);
                            }
                            sink.put(value).put('\n').put(rows);
                        }
                    }
                }
                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
                    explain.setLong(1, values[0]);
                    try (ResultSet resultSet = explain.executeQuery()) {
                        final StringBuilder plan = new StringBuilder();
                        while (resultSet.next()) {
                            plan.append(resultSet.getString(1)).append('\n');
                        }
                        Assert.assertEquals(plan.toString(), isParallel, plan.indexOf("Hash Join workers:") > -1);
                        Assert.assertTrue(plan.toString(), plan.indexOf("symbolKeyJoin: true") > -1);
                    }
                }
                connection.commit();
            }
        }
    }

    // Executes named statements under Execute row limits, twice over, in binary and text transfer,
    // and appends their rows to the sink: pgjdbc's maxRows, which the client reads alone, and its
    // fetch size, after which it resumes the portal to read every row. A row limit is the rows that
    // the join's first window is cut for, on that statement's executions alone, also under an ASOF
    // join and a UNION ALL; a sort over the join reads every row of it, and the join leaves its
    // window as it is. A statement that fails to open
    // its cursor, once the join took the limit, leaves no trace of it on the connection.
    private void readUnderRowLimits(int port, StringSink sink, boolean isParallel) throws Exception {
        final String sql = "SELECT f8.v, d3.w FROM f8 JOIN d3 ON f8.k = d3.k";
        final String sorted = sql + " ORDER BY d3.w DESC, f8.v";
        // The join as the master of an ASOF join, and the branches of a UNION ALL, of which the
        // second branch's join opens last: the row limit reaches each join, as it reaches sql's.
        final String asof = "SELECT f8.v, d3.w, g.v gv FROM f8 JOIN d3 ON f8.k = d3.k ASOF JOIN f8 g";
        final String union = sql + " UNION ALL " + sql;
        final String failing = "SELECT f8.v, d3.w, test_fault() x FROM f8 JOIN d3 ON f8.k = d3.k";
        final long none = isParallel ? Long.MAX_VALUE : -1;
        final StringSink rows = new StringSink();
        for (boolean isBinary : new boolean[]{true, false}) {
            // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again on
            // every later execution.
            try (Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1)) {
                AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting();
                for (String query : new String[]{sql, sorted, asof, union}) {
                    final boolean isQueryRows = !query.equals(sorted);
                    try (PreparedStatement statement = connection.prepareStatement(query)) {
                        statement.setMaxRows(3);
                        for (int execution = 0; execution < 2; execution++) {
                            try (ResultSet resultSet = statement.executeQuery()) {
                                rows.clear();
                                printToSink(rows, resultSet, null);
                            }
                            sink.put(query).put(" maxRows=3\n").put(rows);
                            Assert.assertEquals(query, isParallel ? (isQueryRows ? 3 : Long.MAX_VALUE) : -1, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                        }
                    }
                }
                // pgjdbc fetches in chunks only outside autocommit.
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setFetchSize(7);
                    for (int execution = 0; execution < 2; execution++) {
                        try (ResultSet resultSet = statement.executeQuery()) {
                            Assert.assertEquals(7, resultSet.getFetchSize());
                            rows.clear();
                            printToSink(rows, resultSet, null);
                        }
                        sink.put(sql).put(" fetchSize=7\n").put(rows);
                        Assert.assertEquals(isParallel ? 7 : -1, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                    }
                }
                connection.commit();
                connection.setAutoCommit(true);
                // The same statement without a row limit, on the same connection.
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    try (ResultSet resultSet = statement.executeQuery()) {
                        rows.clear();
                        printToSink(rows, resultSet, null);
                    }
                    sink.put(sql).put('\n').put(rows);
                    Assert.assertEquals(none, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                }
                try (PreparedStatement statement = connection.prepareStatement(failing)) {
                    statement.setMaxRows(5);
                    TestFaultFunctionFactory.armToFailAfterInits(0);
                    try {
                        statement.executeQuery().close();
                        Assert.fail("expected the cursor's open to fail");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "test_fault: injected init failure");
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    Assert.assertEquals(isParallel ? 5 : -1, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                }
                try (PreparedStatement statement = connection.prepareStatement(failing)) {
                    try (ResultSet resultSet = statement.executeQuery()) {
                        rows.clear();
                        printToSink(rows, resultSet, null);
                    }
                    sink.put(failing).put('\n').put(rows);
                    Assert.assertEquals(none, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                }
                final String plan = explain(connection, sql);
                Assert.assertEquals(plan, isParallel, plan.contains("Hash Join workers:"));
            }
        }
    }

    // Executes the query's named statement with every pattern, twice over, in binary and text
    // transfer, and appends the rows to the sink.
    private void readPatterns(int port, String sql, String[] patterns, StringSink sink, boolean isParallel) throws Exception {
        final StringSink rows = new StringSink();
        for (boolean isBinary : new boolean[]{true, false}) {
            // A prepare threshold of 1 makes pgjdbc parse a named statement once and bind it again on
            // every later execution.
            try (
                    Connection connection = getConnection(Mode.EXTENDED, port, isBinary, 1);
                    PreparedStatement statement = connection.prepareStatement(sql)
            ) {
                for (int pass = 0; pass < 2; pass++) {
                    for (String pattern : patterns) {
                        statement.setString(1, pattern);
                        try (ResultSet resultSet = statement.executeQuery()) {
                            rows.clear();
                            printToSink(rows, resultSet, null);
                        }
                        sink.put(pattern).put('\n').put(rows);
                    }
                }
                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
                    explain.setString(1, patterns[0]);
                    try (ResultSet resultSet = explain.executeQuery()) {
                        final StringBuilder plan = new StringBuilder();
                        while (resultSet.next()) {
                            plan.append(resultSet.getString(1)).append('\n');
                        }
                        Assert.assertEquals(plan.toString(), isParallel, plan.indexOf("Hash Join workers:") > -1);
                        Assert.assertEquals(plan.toString(), isParallel, plan.indexOf("buildFilter: ") > -1);
                    }
                }
            }
        }
    }

    /**
     * Runs the code against a PG server whose connections run the parallel hash join or not, with a
     * query pool of their own when asked; without one the owner runs every task.
     */
    private void withServer(boolean isParallel, @Nullable WorkerPoolMode queryPoolMode, ServerCode code) throws Exception {
        withServer(engine, isParallel, queryPoolMode, code);
    }

    private void withServer(CairoEngine db, boolean isParallel, @Nullable WorkerPoolMode queryPoolMode, ServerCode code) throws Exception {
        final Port0PGConfiguration configuration = new Port0PGConfiguration() {
            @Override
            public int getWorkerCount() {
                return 2;
            }
        };
        final TestWorkerPool queryPool = queryPoolMode == null
                ? null
                : new TestWorkerPool("query", WORKER_COUNT, Metrics.DISABLED, queryPoolMode);
        try {
            if (queryPool != null) {
                WorkerPoolUtils.setupQueryJobs(queryPool, db, true);
                queryPool.start(LOG);
            }
            final TestWorkerPool networkPool = new TestWorkerPool(configuration);
            try (
                    PGServer server = createPGWireServer(
                            configuration,
                            db,
                            networkPool,
                            new DefaultPGCircuitBreakerRegistry(configuration, db.getConfiguration()),
                            () -> {
                                final SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, WORKER_COUNT);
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
