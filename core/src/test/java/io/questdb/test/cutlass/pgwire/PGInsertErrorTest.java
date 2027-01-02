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
import io.questdb.cairo.TableToken;
import io.questdb.std.Files;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.AllocateFailingFacade;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Arrays;
import java.util.Base64;

public class PGInsertErrorTest extends BasePGTest {

    @Test
    public void testCachedInsertRecompilesAfterNonWalDropRecreate() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final String cachedSql = "INSERT INTO t (a, b) VALUES (1, 2)";
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t (a INT, b INT)");
                statement.execute(cachedSql);
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO t (a, b) VALUES (?, ?)")) {
                ps.setInt(1, 3);
                ps.setInt(2, 4);
                ps.execute();

                // Recreate non-WAL table with swapped column order (same dirName "t", new tableId).
                try (Statement ddl = connection.createStatement()) {
                    ddl.execute("DROP TABLE t");
                    ddl.execute("CREATE TABLE t (b INT, a INT)");
                    ddl.execute(cachedSql);
                }
                ps.setInt(1, 5);
                ps.setInt(2, 6);
                ps.execute();
            }
            assertQuery("SELECT b, a FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\ta
                            2\t1
                            6\t5
                            """);

            // Recreate non-WAL table with incompatible column types (INT -> VARCHAR/DOUBLE).
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE t");
                statement.execute("CREATE TABLE t (a VARCHAR, b DOUBLE)");
                try {
                    statement.execute(cachedSql);
                    Assert.fail("expected type conversion error after incompatible drop/recreate");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "inconvertible types");
                }
            }
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testExplicitTransactionErrorDoesNotSilentlyDropSubsequentInserts() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement ddl = connection.createStatement()) {
                ddl.execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE t2 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE t3 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE ta (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE tb (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE t5 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            drainWalQueue();

            connection.setAutoCommit(false);

            // 1. Failed CREATE TABLE (already exists) followed by 5 INSERTs and COMMIT must store all 5 rows.
            try (Statement stmt = connection.createStatement()) {
                try {
                    stmt.execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    Assert.fail("expected table already exists error");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "table already exists");
                }
                for (int i = 1; i <= 5; i++) {
                    Assert.assertEquals(1, stmt.executeUpdate(
                            "INSERT INTO t1 VALUES (" + i + ", '2024-01-01T00:00:0" + i + "Z')"));
                }
                connection.commit();
            }

            // 2. 10 INSERTs with a COMMIT per row where rows 4 and 8 fail must not silently drop rows 5 and 9.
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO t2 VALUES (?, '2024-01-01T00:00:00Z')")) {
                for (int i = 1; i <= 10; i++) {
                    if (i == 4 || i == 8) {
                        ps.setLong(1, 19_000_000_000L);
                        try {
                            ps.executeUpdate();
                            Assert.fail("expected overflow error on row " + i);
                        } catch (SQLException e) {
                            TestUtils.assertContains(e.getMessage(), "inconvertible value");
                        }
                    } else {
                        ps.setLong(1, i);
                        Assert.assertEquals(1, ps.executeUpdate());
                        connection.commit();
                    }
                }
            }

            // 3. Prepared INSERTs in one transaction where row 4 fails: rows 5..10 must still store on COMMIT.
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO t3 VALUES (?, '2024-01-01T00:00:00Z')")) {
                for (int i = 1; i <= 10; i++) {
                    if (i == 4) {
                        ps.setLong(1, 19_000_000_000L);
                        try {
                            ps.executeUpdate();
                            Assert.fail("expected overflow error on row 4");
                        } catch (SQLException e) {
                            TestUtils.assertContains(e.getMessage(), "inconvertible value");
                        }
                    } else {
                        ps.setLong(1, i);
                        Assert.assertEquals(1, ps.executeUpdate());
                    }
                }
                connection.commit();
            }

            // 4. INSERT into ta, bad INSERT into tb, INSERT into ta, COMMIT: second ta row must be stored.
            try (Statement stmt = connection.createStatement();
                 PreparedStatement badTb = connection.prepareStatement("INSERT INTO tb VALUES (?, '2024-01-01T00:00:00Z')")) {
                Assert.assertEquals(1, stmt.executeUpdate("INSERT INTO ta VALUES (1, '2024-01-01T00:00:00Z')"));
                badTb.setLong(1, 19_000_000_000L);
                try {
                    badTb.executeUpdate();
                    Assert.fail("expected overflow error on tb");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "inconvertible value");
                }
                Assert.assertEquals(1, stmt.executeUpdate("INSERT INTO ta VALUES (2, '2024-01-01T00:00:01Z')"));
                connection.commit();
            }

            connection.setAutoCommit(true);

            // 5. Simple-protocol batch with a runtime error followed by an autocommit INSERT must not leave
            // the connection silently dropping later autocommit writes.
            if (mode == Mode.SIMPLE) {
                try (Statement stmt = connection.createStatement()) {
                    try {
                        stmt.execute(
                                "BEGIN; "
                                        + "INSERT INTO t5 VALUES (1, '2024-01-01T00:00:00Z'); "
                                        + "CREATE TABLE t5 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL; "
                                        + "COMMIT;"
                        );
                        Assert.fail("expected table already exists error in batch");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "table already exists");
                    }
                    Assert.assertEquals(1, stmt.executeUpdate("INSERT INTO t5 VALUES (2, '2024-01-01T00:00:01Z')"));
                }
            }

            drainWalQueue();

            assertQuery("SELECT x FROM t1 ORDER BY x").noLeakCheck().expectSize().returns("""
                    x
                    1
                    2
                    3
                    4
                    5
                    """);
            assertQuery("SELECT x FROM t2 ORDER BY x").noLeakCheck().expectSize().returns("""
                    x
                    1
                    2
                    3
                    5
                    6
                    7
                    9
                    10
                    """);
            assertQuery("SELECT x FROM t3 ORDER BY x").noLeakCheck().expectSize().returns("""
                    x
                    5
                    6
                    7
                    8
                    9
                    10
                    """);
            assertQuery("SELECT x FROM ta ORDER BY x").noLeakCheck().expectSize().returns("""
                    x
                    2
                    """);
            assertQuery("SELECT count() FROM tb").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
            if (mode == Mode.SIMPLE) {
                assertQuery("SELECT x FROM t5 ORDER BY x").noLeakCheck().expectSize().returns("""
                        x
                        1
                        2
                        """);
            }
        });
    }

    @Test
    public void testExplicitTransactionInsertSelectCommitsInBatches() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            try (Statement ddl = connection.createStatement()) {
                ddl.execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(25)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE dst_wal (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                ddl.execute("CREATE TABLE dst_nonwal (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                ddl.execute("CREATE TABLE dst_atomic (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            drainWalQueue();

            connection.setAutoCommit(false);
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("INSERT BATCH 10 INTO dst_wal SELECT x, ts FROM src");
                final TableToken walToken = engine.verifyTableName("dst_wal");
                Assert.assertTrue(
                        "WAL INSERT BATCH must commit intermediate batches inside explicit PGWire transactions",
                        engine.getTableSequencerAPI().lastTxn(walToken) >= 2
                );

                stmt.execute("INSERT BATCH 10 INTO dst_nonwal SELECT x, ts FROM src");
                assertQuery("SELECT count() FROM dst_nonwal")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n20\n");
                connection.commit();
            }

            // INSERT ATOMIC stays uncommitted until COMMIT and rolls back cleanly.
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("INSERT ATOMIC INTO dst_atomic SELECT x, ts FROM src");
                connection.rollback();
            }
            connection.setAutoCommit(true);

            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_wal").noLeakCheck().expectSize().noRandomAccess().returns("count\tsum\n25\t325\n");
            assertQuery("SELECT count(), sum(x) FROM dst_nonwal").noLeakCheck().expectSize().noRandomAccess().returns("count\tsum\n25\t325\n");
            assertQuery("SELECT count() FROM dst_atomic").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
        });
    }

    @Test
    public void testInsertComputeFailure() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            connection.prepareCall(
                    "CREATE TABLE IF NOT EXISTS foo (\n" +
                            "            ts TIMESTAMP,\n" +
                            "            bar INT\n" +
                            "        ) TIMESTAMP (ts)\n" +
                            "          PARTITION BY DAY"
            ).execute();

            PreparedStatement ps = connection.prepareStatement("INSERT INTO foo VALUES (?, ?)");
            ps.executeBatch();
            ps.setTimestamp(1, new Timestamp(100002222L));
            ps.setLong(2, 1900L);
            ps.execute();

            ps.setTimestamp(1, new Timestamp(100002222L));
            ps.setLong(2, 19000000000L);
            try {
                ps.execute();
                Assert.fail();
            } catch (SQLException e) {
                TestUtils.assertContains(e.getMessage(), "inconvertible value: 19000000000 [LONG -> INT]");
            }
        });
    }

    @Test
    public void testInsertComputeFailureBatch() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            connection.prepareCall(
                    "CREATE TABLE IF NOT EXISTS foo (\n" +
                            "            ts TIMESTAMP,\n" +
                            "            bar INT\n" +
                            "        ) TIMESTAMP (ts)\n" +
                            "          PARTITION BY DAY"
            ).execute();

            // executing inserts in batches is not random
            // we are aiming to prepare first insert, which will start the implicit transaction
            // the second insert will fail, while writer is divided between insert and "pending" writer map.
            // failing insert must clean up correctly so that writer will not be double-closed.
            PreparedStatement ps = connection.prepareStatement("INSERT INTO foo VALUES (?, ?)");
            ps.executeBatch();
            ps.setTimestamp(1, new Timestamp(100002222L));
            ps.setLong(2, 1900L);
            ps.addBatch();

            ps.setTimestamp(1, new Timestamp(100002222L));
            ps.setLong(2, 19000000000L);
            ps.addBatch();
            try {
                ps.executeBatch();
                Assert.fail();
            } catch (SQLException e) {
                TestUtils.assertContains(e.getMessage(), "inconvertible value: 19000000000 [LONG -> INT]");
            }
        });
    }

    @Test
    public void testNoTimestampFailedBinaryBindInsert() throws Exception {
        // A table without a designated timestamp, BINARY first: the bound BINARY value of the prepared INSERT, the first
        // value of the row, crosses the end of the page of b.d, which cannot be allocated. The INSERT fails, and the
        // same prepared statement, executed twice more, lands its rows after the committed ones.
        final AllocateFailingFacade facade = new AllocateFailingFacade("t", "b.d");
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            // values of 8 + 92 bytes: the next one crosses the end of the first page of b.d
            final long n = Files.PAGE_SIZE / 100;
            final byte[] committed = bytesOf('A', 92);
            final byte[] c = bytesOf('C', 92);
            final byte[] d = bytesOf('D', 5);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t (b BINARY, x LONG)");
                statement.execute("INSERT INTO t SELECT from_base64('" + Base64.getEncoder().encodeToString(committed) + "'), x FROM long_sequence(" + n + ")");
            }
            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO t VALUES (?, ?)")) {
                facade.isArmed.set(true);
                insert.setBytes(1, bytesOf('B', 92));
                insert.setLong(2, n + 1);
                try {
                    insert.execute();
                    Assert.fail();
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "No space left");
                }
                Assert.assertFalse(facade.isArmed.get());
                insert.setBytes(1, c);
                insert.setLong(2, n + 2);
                insert.execute();
                insert.setBytes(1, d);
                insert.setLong(2, n + 3);
                insert.execute();
            }
            final Base64.Encoder base64 = Base64.getEncoder();
            assertQuery("SELECT x, length(b) len, base64(b, 100) b FROM t WHERE x >= " + (n - 1) + " OR x IS NULL")
                    .noLeakCheck()
                    .returns("x\tlen\tb\n"
                            + (n - 1) + "\t92\t" + base64.encodeToString(committed) + '\n'
                            + n + "\t92\t" + base64.encodeToString(committed) + '\n'
                            + (n + 2) + "\t92\t" + base64.encodeToString(c) + '\n'
                            + (n + 3) + "\t5\t" + base64.encodeToString(d) + '\n');
            assertQuery("SELECT count(), sum(x) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tsum\n" + (n + 2) + '\t' + (n * (n + 1) / 2 + n + 2 + n + 3) + '\n');
        }, () -> {
            setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
            AbstractCairoTest.ff = facade;
        });
    }

    @Test
    public void testNoTimestampFailedNullInsert() throws Exception {
        // A table without a designated timestamp: an INSERT of NULLs only, whose NULL of s needs the next page of s.d
        // after the NULL of x landed, fails. A prepared INSERT, executed twice, lands its rows after the committed
        // ones.
        final AllocateFailingFacade facade = new AllocateFailingFacade("t", "s.d");
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            // 'abcdef' takes 16 bytes of s.d: the committed rows end its first page
            final long n = Files.PAGE_SIZE / 16;
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t (x LONG, s STRING)");
                statement.execute("INSERT INTO t SELECT x, 'abcdef' FROM long_sequence(" + n + ")");
                facade.isArmed.set(true);
                try {
                    statement.execute("INSERT INTO t VALUES (NULL, NULL)");
                    Assert.fail();
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "No space left");
                }
                Assert.assertFalse(facade.isArmed.get());
            }
            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO t VALUES (?, ?)")) {
                insert.setLong(1, n + 2);
                insert.setString(2, "abcdef");
                insert.execute();
                insert.setLong(1, n + 3);
                insert.setNull(2, Types.VARCHAR);
                insert.execute();
            }
            assertQuery("SELECT x, s FROM t WHERE x >= " + (n - 1) + " OR x IS NULL")
                    .noLeakCheck()
                    .returns("x\ts\n" + (n - 1) + "\tabcdef\n" + n + "\tabcdef\n" + (n + 2) + "\tabcdef\n" + (n + 3) + "\t\n");
            assertQuery("SELECT count(), sum(x) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tsum\n" + (n + 2) + '\t' + (n * (n + 1) / 2 + n + 2 + n + 3) + '\n');
        }, () -> {
            setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
            AbstractCairoTest.ff = facade;
        });
    }

    private static byte[] bytesOf(char c, int len) {
        final byte[] bytes = new byte[len];
        Arrays.fill(bytes, (byte) c);
        return bytes;
    }
}
