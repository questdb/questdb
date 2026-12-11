/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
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
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import org.junit.Assert;
import org.junit.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

public class PGHorizonJoinTest extends BasePGTest {

    @Test
    public void testCoveringIndexOrderByUnstableWherePreparedTwice() throws Exception {
        // A HORIZON JOIN reads a covering-index side whose ORDER BY skips its sort for an unstable WHERE above it, bound
        // by a parameter, so the serial filter of that WHERE copies the rows it passes, and the join value budget
        // bounds the copy. One prepared statement runs with a bound that every row passes, then, after 20_000 more rows
        // of A, which the budget cannot hold, with one that no row passes: the copy holds none of them, and the join
        // returns no rows. The trades of A cost 1.0, 3.0 and 5.0 and see the quotes 100, 102 and 104 at offset 0, one
        // more at 1s. Query workers enable the parallel filters whose random access the copy restores.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 4096);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        final int previousWorkerCount = sharedQueryWorkerCount;
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
                createCoveringTables(connection);
                try (PreparedStatement ps = connection.prepareStatement("""
                        SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab
                        FROM (SELECT * FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A' ORDER BY ts) WHERE rnd_double() < ?) w
                        HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h
                        ORDER BY 1, 2
                        """)) {
                    ps.setDouble(1, 2);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet(
                                """
                                        offset[BIGINT],sym[VARCHAR],c[BIGINT],sp[DOUBLE],ab[DOUBLE]
                                        0,A,3,9.0,102.0
                                        1000000,A,3,9.0,103.0
                                        """,
                                sink,
                                rs
                        );
                    }
                    try (PreparedStatement insert = connection.prepareStatement(
                            "INSERT INTO ci SELECT '2024-01-03'::TIMESTAMP + x * 1_000_000L, 'A', x::DOUBLE FROM long_sequence(20_000)"
                    )) {
                        Assert.assertFalse(insert.execute());
                    }
                    ps.setDouble(1, 0);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet("offset[BIGINT],sym[VARCHAR],c[BIGINT],sp[DOUBLE],ab[DOUBLE]\n", sink, rs);
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = previousWorkerCount;
        }
    }

    @Test
    public void testCoveringIndexUnstableResidualDisconnectMidStream() throws Exception {
        // A client that disconnects after the first rows of a SPLICE JOIN, which copies its covering-index side as it
        // reads it, leaves no copy behind once the server closes the cursor, and a new connection runs the statement.
        // Query workers enable the parallel filters whose random access the copy restores.
        final int previousWorkerCount = sharedQueryWorkerCount;
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                createCoveringTables(connection);
                final String splice = "SELECT * FROM (SELECT * FROM %s WHERE sym = 'A' AND price > ? AND rnd_double() < 2) w "
                        + "SPLICE JOIN quotes q ON (w.sym = q.sym)";
                final String expected = queryRows(connection, splice.formatted("trades"), 0, 0);
                final long recordChainBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
                try (Connection disconnecting = getConnection(mode, port, binary)) {
                    disconnecting.setAutoCommit(false);
                    final PreparedStatement ps = disconnecting.prepareStatement(splice.formatted("ci"));
                    ps.setFetchSize(2);
                    ps.setDouble(1, 0);
                    final ResultSet rs = ps.executeQuery();
                    Assert.assertTrue(rs.next());
                    // the server holds the open cursor and the rows it copied so far
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > recordChainBytes);
                    disconnecting.abort(Runnable::run);
                }
                // the server frees the cursor of the aborted connection on one of its workers
                for (int i = 0; i < 30_000 && Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > recordChainBytes; i++) {
                    Os.sleep(1);
                }
                Assert.assertEquals(recordChainBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN));
                try (Connection reconnected = getConnection(mode, port, binary)) {
                    Assert.assertEquals(expected, queryRows(reconnected, splice.formatted("ci"), 0, 0));
                }
            });
        } finally {
            sharedQueryWorkerCount = previousWorkerCount;
        }
    }

    @Test
    public void testCoveringIndexUnstableResidualPreparedTwice() throws Exception {
        // A HORIZON JOIN and a SPLICE JOIN read a covering-index side whose residual holds a bind variable and an
        // unstable function, so its serial filter copies the rows it passes. One prepared statement runs twice,
        // re-bound in between, and once with a fetch size below its row count. The trades of A cost 1.0, 3.0 and 5.0
        // and see the quotes 100, 102 and 104 at offset 0, one more at 1s; the same SPLICE JOIN over the unindexed
        // table gives its rows. Query workers enable the parallel filters whose random access the copy restores.
        final int previousWorkerCount = sharedQueryWorkerCount;
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
                createCoveringTables(connection);
                try (PreparedStatement ps = connection.prepareStatement("""
                        SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM ci w
                        HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h
                        WHERE w.sym = 'A' AND w.price > ? AND rnd_double() < 2
                        ORDER BY 1, 2
                        """)) {
                    for (int i = 0; i < 2; i++) {
                        ps.setDouble(1, 0);
                        try (ResultSet rs = ps.executeQuery()) {
                            assertResultSet(
                                    """
                                            offset[BIGINT],sym[VARCHAR],c[BIGINT],sp[DOUBLE],ab[DOUBLE]
                                            0,A,3,9.0,102.0
                                            1000000,A,3,9.0,103.0
                                            """,
                                    sink,
                                    rs
                            );
                        }
                        ps.setDouble(1, 2.5);
                        try (ResultSet rs = ps.executeQuery()) {
                            assertResultSet(
                                    """
                                            offset[BIGINT],sym[VARCHAR],c[BIGINT],sp[DOUBLE],ab[DOUBLE]
                                            0,A,2,8.0,103.0
                                            1000000,A,2,8.0,104.0
                                            """,
                                    sink,
                                    rs
                            );
                        }
                    }
                }
                final String splice = "SELECT * FROM (SELECT * FROM %s WHERE sym = 'A' AND price > ? AND rnd_double() < 2) w "
                        + "SPLICE JOIN quotes q ON (w.sym = q.sym)";
                for (double price : new double[]{0, 2.5, 0}) {
                    Assert.assertEquals(
                            queryRows(connection, splice.formatted("trades"), price, 0),
                            queryRows(connection, splice.formatted("ci"), price, 0)
                    );
                }
                connection.setAutoCommit(false);
                Assert.assertEquals(
                        queryRows(connection, splice.formatted("trades"), 0, 0),
                        queryRows(connection, splice.formatted("ci"), 0, 2)
                );
                connection.setAutoCommit(true);
            });
        } finally {
            sharedQueryWorkerCount = previousWorkerCount;
        }
    }

    @Test
    public void testProjectionBareBindVariable() throws Exception {
        // A bind variable that the select list outputs as it is used to fail compilation of a
        // HORIZON JOIN, with or without aggregates. A one-character value would come back as a
        // CHAR in simple mode, where the driver inlines it as a literal.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (PreparedStatement ps = connection.prepareStatement("""
                    SELECT ? tag, t.sym, h.offset, q.bid FROM trades t
                    HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h
                    """)) {
                ps.setString(1, "xy");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    tag[VARCHAR],sym[VARCHAR],offset[BIGINT],bid[DOUBLE]
                                    xy,A,0,10.0
                                    xy,A,1000000,12.0
                                    xy,A,0,12.0
                                    xy,A,1000000,14.0
                                    xy,B,0,20.0
                                    xy,B,1000000,22.0
                                    """,
                            sink,
                            rs
                    );
                }
            }
            try (PreparedStatement ps = connection.prepareStatement("""
                    SELECT ? tag, count() c FROM trades t
                    HORIZON JOIN quotes q ON (sym) LIST (0s, 1s) AS h
                    """)) {
                ps.setString(1, "xy");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    tag[VARCHAR],c[BIGINT]
                                    xy,6
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testProjectionPreparedStatementReuse() throws Exception {
        // A prepared statement runs the same factory with new values. The right-hand filter
        // matches, then matches nothing, then matches again, and the left-hand filter changes
        // along with it.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (PreparedStatement ps = connection.prepareStatement("""
                    SELECT t.ts, t.sym, h.offset, q.bid FROM trades t
                    HORIZON JOIN (quotes WHERE venue = ?) q ON (sym) LIST (0s, 1s) AS h
                    WHERE t.price > ?
                    """)) {
                final String allV1 = """
                        ts[TIMESTAMP],sym[VARCHAR],offset[BIGINT],bid[DOUBLE]
                        2026-01-01 00:00:00.0,A,0,10.0
                        2026-01-01 00:00:00.0,A,1000000,10.0
                        2026-01-01 00:00:02.0,A,0,10.0
                        2026-01-01 00:00:02.0,A,1000000,14.0
                        2026-01-01 00:00:02.0,B,0,20.0
                        2026-01-01 00:00:02.0,B,1000000,20.0
                        """;
                assertRows(ps, "V1", 0, allV1);
                assertRows(ps, "ZZZ", 0, """
                        ts[TIMESTAMP],sym[VARCHAR],offset[BIGINT],bid[DOUBLE]
                        2026-01-01 00:00:00.0,A,0,null
                        2026-01-01 00:00:00.0,A,1000000,null
                        2026-01-01 00:00:02.0,A,0,null
                        2026-01-01 00:00:02.0,A,1000000,null
                        2026-01-01 00:00:02.0,B,0,null
                        2026-01-01 00:00:02.0,B,1000000,null
                        """);
                assertRows(ps, "V2", 10.5, """
                        ts[TIMESTAMP],sym[VARCHAR],offset[BIGINT],bid[DOUBLE]
                        2026-01-01 00:00:02.0,A,0,12.0
                        2026-01-01 00:00:02.0,A,1000000,12.0
                        2026-01-01 00:00:02.0,B,0,null
                        2026-01-01 00:00:02.0,B,1000000,22.0
                        """);
                assertRows(ps, "V1", 0, allV1);
            }
        });
    }

    // Trades of symbols B and A at distinct timestamps, ci as their copy with a covering index, and quotes of each
    // trade's symbol 0s and 1s after the trade.
    private static void createCoveringTables(Connection connection) throws SQLException {
        final String trades = """
                ('2024-01-01T08:00:00.000000Z', 'B', 2.0),
                ('2024-01-01T08:00:05.000000Z', 'B', 4.0),
                ('2024-01-01T09:00:00.000000Z', 'A', 1.0),
                ('2024-01-01T09:00:10.000000Z', 'A', 3.0),
                ('2024-01-02T09:00:00.000000Z', 'A', 5.0)""";
        for (String sql : new String[]{
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                "CREATE TABLE ci (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (price), price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                "INSERT INTO trades VALUES " + trades,
                "INSERT INTO ci VALUES " + trades,
                """
                INSERT INTO quotes VALUES
                    ('2024-01-01T08:00:00.000000Z', 'B', 200.0),
                    ('2024-01-01T08:00:01.000000Z', 'B', 201.0),
                    ('2024-01-01T08:00:05.000000Z', 'B', 202.0),
                    ('2024-01-01T08:00:06.000000Z', 'B', 203.0),
                    ('2024-01-01T09:00:00.000000Z', 'A', 100.0),
                    ('2024-01-01T09:00:01.000000Z', 'A', 101.0),
                    ('2024-01-01T09:00:10.000000Z', 'A', 102.0),
                    ('2024-01-01T09:00:11.000000Z', 'A', 103.0),
                    ('2024-01-02T09:00:00.000000Z', 'A', 104.0),
                    ('2024-01-02T09:00:01.000000Z', 'A', 105.0)"""
        }) {
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                Assert.assertFalse(ps.execute());
            }
        }
    }

    private static void createTables(Connection connection) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY"
        )) {
            Assert.assertFalse(ps.execute());
        }
        try (PreparedStatement ps = connection.prepareStatement(
                "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY"
        )) {
            Assert.assertFalse(ps.execute());
        }
        try (PreparedStatement ps = connection.prepareStatement("""
                INSERT INTO trades VALUES
                    ('2026-01-01T00:00:00Z', 'A', 10),
                    ('2026-01-01T00:00:02Z', 'A', 11),
                    ('2026-01-01T00:00:02Z', 'B', 20)
                """)) {
            Assert.assertFalse(ps.execute());
        }
        try (PreparedStatement ps = connection.prepareStatement("""
                INSERT INTO quotes VALUES
                    ('2026-01-01T00:00:00Z', 'A', 'V1', 10),
                    ('2026-01-01T00:00:00Z', 'B', 'V1', 20),
                    ('2026-01-01T00:00:01Z', 'A', 'V2', 12),
                    ('2026-01-01T00:00:03Z', 'A', 'V1', 14),
                    ('2026-01-01T00:00:03Z', 'B', 'V2', 22)
                """)) {
            Assert.assertFalse(ps.execute());
        }
    }

    // The rows that a statement with one price parameter returns, read with the fetch size.
    private static String queryRows(Connection connection, String sql, double price, int fetchSize) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setFetchSize(fetchSize);
            ps.setDouble(1, price);
            try (ResultSet rs = ps.executeQuery()) {
                final StringSink rows = new StringSink();
                printToSink(rows, rs, null);
                return rows.toString();
            }
        }
    }

    private void assertRows(PreparedStatement ps, String venue, double minPrice, String expected) throws Exception {
        ps.setString(1, venue);
        ps.setDouble(2, minPrice);
        try (ResultSet rs = ps.executeQuery()) {
            assertResultSet(expected, sink, rs);
        }
    }
}
