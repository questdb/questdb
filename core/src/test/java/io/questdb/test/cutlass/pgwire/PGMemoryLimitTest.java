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

import io.questdb.PropertyKey;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerProvider;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

import static io.questdb.test.tools.TestUtils.assertContains;

public class PGMemoryLimitTest extends BasePGTest {
    @Test
    public void testCachedFusedJoinRecompilesOnceItsBuildTableOutgrowsTheProbe() throws Exception {
        // The fused hash join GROUP BY runs only with shared query workers.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
                try (Statement stat = connection.createStatement()) {
                    stat.execute("CREATE TABLE f (k INT, v LONG)");
                    stat.execute("CREATE TABLE d (k INT, g INT)");
                    stat.execute("INSERT INTO d SELECT x::INT, (x % 10)::INT FROM long_sequence(5_000)");
                    stat.execute("INSERT INTO f SELECT (x % 5_000 + 1)::INT, x FROM long_sequence(1_000)");
                }
                final String sql = "SELECT d.g, sum(f.v) v FROM f JOIN d ON f.k = d.k ORDER BY d.g";
                final boolean isBatch = engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH;
                // f has fewer rows than d, so the legacy fused plan builds f; batch executes Hash Join and Group By separately.
                try (Statement stat = connection.createStatement(); ResultSet plan = stat.executeQuery("EXPLAIN " + sql)) {
                    sink.clear();
                    while (plan.next()) {
                        sink.put(plan.getString(1)).put('\n');
                    }
                    if (isBatch) {
                        assertContains(sink, "Group By");
                        assertContains(sink, "Hash Join");
                        assertContains(sink, "condition: f.k = d.k");
                    } else {
                        assertContains(sink, "Async Hash Join Group By");
                        assertContains(sink, "inputSwapped: true");
                    }
                }
                try (PreparedStatement select = connection.prepareStatement(sql)) {
                    try (ResultSet resultSet = select.executeQuery()) {
                        sink.clear();
                        assertResultSet(
                                """
                                        g[INTEGER],v[BIGINT]
                                        0,50400
                                        1,50500
                                        2,49600
                                        3,49700
                                        4,49800
                                        5,49900
                                        6,50000
                                        7,50100
                                        8,50200
                                        9,50300
                                        """,
                                sink,
                                resultSet
                        );
                    }
                    try (Statement stat = connection.createStatement()) {
                        stat.execute("INSERT INTO f SELECT (x % 5_000 + 1)::INT, x FROM long_sequence(200_000)");
                    }
                    // A build of the 201_000 rows of f takes about 7 MiB, and a build of the 5_000 rows of
                    // d about 0.2 MiB. The cached factory asks for a recompile rather than build f, and
                    // the new plan builds d within the limit.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * Numbers.SIZE_1MB);
                    try (ResultSet resultSet = select.executeQuery()) {
                        sink.clear();
                        assertResultSet(
                                """
                                        g[INTEGER],v[BIGINT]
                                        0,2000130400
                                        1,2000150500
                                        2,1999969600
                                        3,1999989700
                                        4,2000009800
                                        5,2000029900
                                        6,2000050000
                                        7,2000070100
                                        8,2000090200
                                        9,2000110300
                                        """,
                                sink,
                                resultSet
                        );
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    if (isBatch) {
                        // Also verify batch enforces a tight per-query memory limit and leaves the connection usable.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
                        try {
                            try (ResultSet ignored = select.executeQuery()) {
                                Assert.fail("expected query memory limit exceeded on batch engine");
                            }
                        } catch (PSQLException e) {
                            assertContains(e.getMessage(), "query memory limit exceeded");
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        try (ResultSet resultSet = select.executeQuery()) {
                            sink.clear();
                            assertResultSet(
                                    """
                                            g[INTEGER],v[BIGINT]
                                            0,2000130400
                                            1,2000150500
                                            2,1999969600
                                            3,1999989700
                                            4,2000009800
                                            5,2000029900
                                            6,2000050000
                                            7,2000070100
                                            8,2000090200
                                            9,2000110300
                                            """,
                                    sink,
                                    resultSet
                            );
                        }
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    @Test
    public void testPipelinedPortalChargesCastDictionaryToItsOwnExecution() throws Exception {
        // The parallel window join initializes its join filter, and the cast to SYMBOL in it, on the
        // first read. The driver sends both statements before Sync, so the second portal registers
        // before the first one reads a row.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                try (Statement stat = connection.createStatement()) {
                    stat.execute("""
                            CREATE TABLE trades AS (
                                SELECT rnd_symbol('a', 'b', 'c') sym, (x * 1_000_000)::TIMESTAMP ts
                                FROM long_sequence(100)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                    stat.execute("""
                            CREATE TABLE prices AS (
                                SELECT rnd_symbol('a', 'b', 'c') sym, x, x * 1.5 price, (x * 100_000)::TIMESTAMP ts
                                FROM long_sequence(1_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                }
                final String windowJoin = """
                        SELECT t.ts, sum(p.price) s
                        FROM trades t
                        WINDOW JOIN prices p ON (t.sym = p.sym) AND p.x::symbol <> 'zzz'
                        RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING""";
                try (Statement stat = connection.createStatement(); ResultSet plan = stat.executeQuery("EXPLAIN " + windowJoin)) {
                    sink.clear();
                    while (plan.next()) {
                        sink.put(plan.getString(1)).put('\n');
                    }
                    if (engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH) {
                        assertContains(sink, "Window Join");
                        assertContains(sink, "filter: x::SYMBOL <> 'zzz'");
                    } else {
                        assertContains(sink, "Async Window Fast Join");
                        assertContains(sink, "join filter: p.x::symbol!='zzz'");
                    }
                }

                connection.setAutoCommit(false);
                try (Statement stat = connection.createStatement()) {
                    // A fetch size keeps the second portal suspended after the first one ends.
                    stat.setFetchSize(1);
                    Assert.assertTrue(stat.execute(windowJoin + "; SELECT x FROM long_sequence(10)"));

                    // The first portal has ended. A tracker it returned to the pool still charged
                    // with its dictionary fails the next acquire.
                    final MemoryTrackerProvider provider = engine.getMemoryTrackerProvider();
                    final ObjList<MemoryTracker> trackers = new ObjList<>();
                    try {
                        for (int i = 0; i < 16; i++) {
                            final MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, -1, MemoryTrackerWorkload.QUERY);
                            trackers.add(tracker);
                            Assert.assertEquals(0, tracker.getUsed());
                        }
                    } finally {
                        Misc.freeObjList(trackers);
                    }

                    Assert.assertTrue(stat.getMoreResults());
                    try (ResultSet resultSet = stat.getResultSet()) {
                        sink.clear();
                        assertResultSet(
                                """
                                        x[BIGINT]
                                        1
                                        2
                                        3
                                        4
                                        5
                                        6
                                        7
                                        8
                                        9
                                        10
                                        """,
                                sink,
                                resultSet
                        );
                    }
                }
                connection.commit();
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    @Test
    public void testUpdateRecoversFromOomError() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement stat = connection.createStatement()) {
                stat.execute(
                        "create table up as" +
                                " (select timestamp_sequence(0, 1000000) ts," +
                                " x" +
                                " from long_sequence(5))" +
                                " timestamp(ts) partition by DAY;"
                );
                stat.execute(
                        "create table down as" +
                                " (select timestamp_sequence(0, 1000000) ts," +
                                " x * 100 as y" +
                                " from long_sequence(5))" +
                                " timestamp(ts) partition by DAY;"
                );
            }

            try (Statement stat = connection.createStatement()) {
                // Set RSS limit, so that the UPDATE will fail with OOM.
                Unsafe.setRssMemLimit(8_900_000);
                try {
                    stat.execute(
                            "UPDATE up SET x = y" +
                                    " FROM down " +
                                    " WHERE up.ts = down.ts and x < 4"
                    );
                    Assert.fail();
                } catch (PSQLException e) {
                    assertContains(e.getMessage(), "global RSS memory limit exceeded");
                }

                // Remove the limit and verify that the update succeeds.
                Unsafe.setRssMemLimit(0);
                stat.execute(
                        "UPDATE up SET x = y" +
                                " FROM down " +
                                " WHERE up.ts = down.ts and x < 4"
                );
                drainWalQueue();
            }
            final String expected = "ts[TIMESTAMP],x[BIGINT]\n" +
                    "1970-01-01 00:00:00.0,100\n" +
                    "1970-01-01 00:00:01.0,200\n" +
                    "1970-01-01 00:00:02.0,300\n" +
                    "1970-01-01 00:00:03.0,4\n" +
                    "1970-01-01 00:00:04.0,5\n";
            try (ResultSet resultSet = connection.prepareStatement("up").executeQuery()) {
                sink.clear();
                assertResultSet(expected, sink, resultSet);
            }
        });
    }

    @Test
    public void testUpdateRecoversFromOomErrorBindVars() throws Exception {
        // the reason "simple" is excluded is dues to PG driver sending
        // update x = '20', where x is long and '20' is, well, string. We don't support such conversion at
        // the update level yet
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            try (Statement stat = connection.createStatement()) {
                stat.execute(
                        "create table up as" +
                                " (select timestamp_sequence(0, 1000000) ts," +
                                " x" +
                                " from long_sequence(5))" +
                                " timestamp(ts) partition by DAY;"
                );
                stat.execute(
                        "create table down as" +
                                " (select timestamp_sequence(0, 1000000) ts," +
                                " x * 100 as y" +
                                " from long_sequence(5))" +
                                " timestamp(ts) partition by DAY;"
                );
            }

            Unsafe.setRssMemLimit(8_900_000);
            try (
                    PreparedStatement ps = connection.prepareStatement("UPDATE up SET x = ?" +
                            " FROM down " +
                            " WHERE up.ts = down.ts and x < 4")
            ) {
                // Set RSS limit, so that the UPDATE will fail with OOM.
                try {
                    ps.setInt(1, 10);
                    ps.execute();
                    Assert.fail();
                } catch (PSQLException e) {
                    assertContains(e.getMessage(), "global RSS memory limit exceeded");
                }

                // Remove the limit and verify that the update succeeds.
                Unsafe.setRssMemLimit(0);
                ps.setInt(1, 20);
                ps.execute();
            }

            final String expected = "ts[TIMESTAMP],x[BIGINT]\n" +
                    "1970-01-01 00:00:00.0,20\n" +
                    "1970-01-01 00:00:01.0,20\n" +
                    "1970-01-01 00:00:02.0,20\n" +
                    "1970-01-01 00:00:03.0,4\n" +
                    "1970-01-01 00:00:04.0,5\n";
            try (ResultSet resultSet = connection.prepareStatement("up").executeQuery()) {
                sink.clear();
                assertResultSet(expected, sink, resultSet);
            }
        });
    }
}
