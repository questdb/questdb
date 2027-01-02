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

import io.questdb.griffin.QueryEngine;
import io.questdb.std.Chars;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

/**
 * Prepared statements whose WHERE filters a table before a RIGHT join, see
 * RightJoinWhereScanFilterTest for the data. Each statement runs with a value and then with NULL on
 * the same prepared statement: a copy of a conjunct filters the scan only when another conjunct of the
 * table is false on its NULL row for every value, so the NULL execution returns the rows that the
 * post-join filter alone returns. The LIMIT statement runs with LIMIT values of either sign, see
 * RightFullJoinLimitTest.
 */
public class PGRightJoinWhereScanFilterTest extends BasePGTest {
    private static final String HEADER = "count[BIGINT]\n";

    @Test
    public void testEqualsBindVariable() throws Exception {
        // c = ? holds for NULL = NULL: r3 three times and the NULL row of t2 row 9.
        // Conditional Filter guards the scan copy at open time so non-null values filter the scan
        // while NULL falls back to the unfiltered scan on the same prepared statement.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 1);
                    assertCount(statement, 3);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 4);
                    statement.setInt(1, 2);
                    assertCount(statement, 3);
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 1);
                    assertCount(statement, 4);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 4);
                    statement.setInt(1, 2);
                    assertCount(statement, 2);
                }
            }
        });
    }

    @Test
    public void testConditionalRangeAndIndexedSymbolPrepared() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (Statement statement = connection.createStatement()) {
                statement.execute("ALTER TABLE t0 ALTER COLUMN s ADD INDEX");
                statement.execute("CREATE TABLE tb (k INT, b BOOLEAN)");
                statement.execute("INSERT INTO tb VALUES (0, true), (1, false)");
                statement.execute("CREATE TABLE t3 (k INT)");
                statement.execute("INSERT INTO t3 VALUES (1), (2), (NULL), (NULL)");
            }
            // Closed timestamp interval with bind variables: conditional interval scan
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.ts >= ? AND t0.ts <= ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setString(1, "2024-01-05T00:00:00.000000Z");
                    statement.setString(2, "2024-01-05T02:00:00.000000Z");
                    assertCount(statement, 6);
                    statement.setNull(1, Types.VARCHAR);
                    statement.setNull(2, Types.VARCHAR);
                    assertCount(statement, 1);
                    statement.setNull(1, Types.VARCHAR);
                    statement.setString(2, "2024-01-05T02:00:00.000000Z");
                    assertCount(statement, 0);
                    statement.setString(1, "2024-01-05T00:00:00.000000Z");
                    statement.setNull(2, Types.VARCHAR);
                    assertCount(statement, 0);
                }
            }
            // Indexed SYMBOL equality with untyped ? bind: conditional index lookup vs full scan
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.s = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setString(1, "a");
                    assertCount(statement, 3);
                    statement.setNull(1, Types.VARCHAR);
                    assertCount(statement, 4);
                    statement.setString(1, "b");
                    assertCount(statement, 3);
                    statement.setString(1, "missing");
                    assertCount(statement, 0);
                }
            }
            // BOOLEAN equality with ? bind: false matches NULL-extended rows, true rejects them
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM tb CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = tb.k WHERE tb.b = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setBoolean(1, true);
                    assertCount(statement, 3);
                    statement.setBoolean(1, false);
                    assertCount(statement, 5);
                }
            }
            // Multi-RIGHT JOIN with t0.c = ? (conditional null-extension filter on intermediate RIGHT JOIN)
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 1);
                    assertCount(statement, 1);
                    statement.setInt(1, 2);
                    assertCount(statement, 1);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 2);
                }
            }
        });
    }

    @Test
    public void testGreaterThanBindVariable() throws Exception {
        // ts > ? is false on a NULL ts: r2 and r3 three times each, and nothing for NULL
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.ts > ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setString(1, "2024-01-05T01:30:00.000000Z");
                    assertCount(statement, 6);
                    statement.setNull(1, Types.VARCHAR);
                    assertCount(statement, 0);
                }
            }
        });
    }

    @Test
    public void testGreaterThanBindVariableBeforeTwoRightJoins() throws Exception {
        // t0.c > ? is false on a NULL c, so a copy filters the scan of t0 and, as the last RIGHT join matches on
        // t0.c, the rows of the RIGHT join of t1 too; the two NULL keys of t3 would match the rows that the
        // RIGHT join of t1 NULL-extends. For 0: (r1, 0) with t3 row 1 and (r2, 1) with t3 row 2. For 1: (r2, 1)
        // with t3 row 2. For NULL: no row.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t3 (k INT)");
                statement.execute("INSERT INTO t3 VALUES (1), (2), (NULL), (NULL)");
                try (ResultSet plan = statement.executeQuery("EXPLAIN SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k"
                        + " RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")) {
                    sink.clear();
                    while (plan.next()) {
                        sink.put(plan.getString(1)).put('\n');
                    }
                    if (engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH) {
                        TestUtils.assertContains(sink, "Hash Join");
                        TestUtils.assertContains(sink, "condition: t0.c = t3.k");
                        TestUtils.assertContains(sink, "condition: t0.k = t1.k");
                        TestUtils.assertContains(sink, "filter: t0.c > 0");
                        Assert.assertFalse(sink.toString(), Chars.contains(sink, "Hash Right Join"));
                        Assert.assertFalse(sink.toString(), Chars.contains(sink, "Filter"));
                    } else {
                        TestUtils.assertContains(sink, """
                                Count
                                    Hash Join Light
                                      condition: t3.k=t0.c
                                        Hash Join Light
                                          condition: t1.k=t0.k
                                """);
                        Assert.assertFalse(sink.toString(), Chars.contains(sink, "Filter filter: 0<t0.c"));
                    }
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 0);
                    assertCount(statement, 2);
                    statement.setInt(1, 1);
                    assertCount(statement, 1);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 0);
                }
            }
        });
    }

    @Test
    public void testGreaterThanBindVariableOverTwoColumns() throws Exception {
        // c + k is NULL on the NULL row, and > is false for a NULL operand whatever ? holds, so a copy filters the
        // scan in every execution. c + k is 1 for r1 and 3 for r2: r2 three times for 2, nothing for NULL, and r1
        // and r2 three times each for 0.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (Statement statement = connection.createStatement();
                 ResultSet plan = statement.executeQuery("EXPLAIN SELECT count(*) FROM t0 CROSS JOIN t1"
                         + " RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c + t0.k > 2")) {
                sink.clear();
                while (plan.next()) {
                    sink.put(plan.getString(1)).put('\n');
                }
                if (engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH) {
                    TestUtils.assertContains(sink, "filter: t0.c + t0.k > 2");
                } else {
                    TestUtils.assertContains(sink, "filter: 2<c+k");
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c + t0.k > ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 2);
                    assertCount(statement, 3);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 0);
                    statement.setInt(1, 0);
                    assertCount(statement, 6);
                }
            }
        });
    }

    @Test
    public void testGuardedThrowingConjunctPreservesShortCircuitingPrepared() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE a_pg (id INT, s STRING, status VARCHAR, notional DECIMAL(12, 2), qty DECIMAL(12, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                statement.execute("""
                        INSERT INTO a_pg VALUES
                        (1, '200', 'FILLED', 1000.00m, 5.00m, '2024-01-05T01:00:00.000000Z'),
                        (2, 'bad', 'OPEN', 1000.00m, 0.00m, '2024-01-05T02:00:00.000000Z'),
                        (3, NULL, NULL, NULL, NULL, '2024-01-05T03:00:00.000000Z')
                        """);
                statement.execute("CREATE TABLE b_pg (id INT, val INT)");
                statement.execute("INSERT INTO b_pg VALUES (1, 10), (2, 20), (9, 90)");
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM a_pg a RIGHT JOIN b_pg b ON a.id = b.id WHERE (a.s ~ '^[0-9]+$' OR a.id = ?) AND a.s = ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 999);
                    statement.setInt(2, 200);
                    assertCount(statement, 1);
                    statement.setInt(1, 999);
                    statement.setNull(2, Types.INTEGER);
                    assertCount(statement, 0);
                    // In QuestDB, NULL = NULL is true, so (NULL = NULL) AND (NULL = NULL) matches the
                    // NULL-extended right row (b.id = 9) while short-circuiting row 2 ('bad').
                    statement.setNull(1, Types.INTEGER);
                    statement.setNull(2, Types.INTEGER);
                    assertCount(statement, 1);
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM a_pg a RIGHT JOIN b_pg b ON a.id = b.id WHERE (a.s ~ '^[0-9]+$' OR a.id = ?) AND a.s > 100"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 999);
                    assertCount(statement, 1);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 1);
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM a_pg a FULL OUTER JOIN b_pg b ON a.id = b.id WHERE (lower(a.status) = 'filled' OR a.id = ?) AND a.notional / a.qty > 100m"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setInt(1, 999);
                    assertCount(statement, 1);
                    statement.setNull(1, Types.INTEGER);
                    assertCount(statement, 1);
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM a_pg a RIGHT JOIN b_pg b ON a.id = b.id WHERE a.s ~ '^[0-9]+$' AND a.ts >= ? AND a.s > 100"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setString(1, "2024-01-05T00:00:00.000000Z");
                    assertCount(statement, 1);
                    statement.setString(1, "2024-01-06T00:00:00.000000Z");
                    assertCount(statement, 0);
                }
            }
            if (mode != Mode.SIMPLE) {
                // the bound reads once per execution, as over the table alone, so the text fails whether or not the
                // first conjunct keeps a row, and the next execution reads its own bound
                for (String pattern : new String[]{"^never$", "^200$"}) {
                    for (String bound : new String[]{"a.ts", "dateadd('h', 1, a.ts)"}) {
                        for (String from : new String[]{"a_pg a RIGHT JOIN b_pg b ON a.id = b.id", "a_pg a JOIN b_pg b ON a.id = b.id", "a_pg a"}) {
                            try (PreparedStatement statement = connection.prepareStatement(
                                    "SELECT count(*) FROM " + from + " WHERE a.s ~ '" + pattern + "' AND " + bound + " >= ?"
                            )) {
                                for (int i = 0; i < 2; i++) {
                                    statement.setString(1, "not_a_timestamp");
                                    try {
                                        assertCount(statement, 0);
                                        Assert.fail();
                                    } catch (SQLException e) {
                                        TestUtils.assertContains(e.getMessage(), "inconvertible value: `not_a_timestamp` [STRING -> TIMESTAMP]");
                                    }
                                    statement.setString(1, "2024-01-05T00:00:00.000000Z");
                                    assertCount(statement, pattern.equals("^200$") ? 1 : 0);
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testHalfOpenRangeBindVariables() throws Exception {
        // ts < ? is false on a NULL ts, and takes ts >= ? along: r1, r2 and r3 twice each for the day,
        // r2 and r3 twice each from 01:30, and nothing when ts >= NULL fails every real row
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            createTables(connection);
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.ts >= ? AND t0.ts < ?"
            )) {
                for (int i = 0; i < 2; i++) {
                    statement.setString(1, "2024-01-05T00:00:00.000000Z");
                    statement.setString(2, "2024-01-06T00:00:00.000000Z");
                    assertCount(statement, 6);
                    statement.setString(1, "2024-01-05T01:30:00.000000Z");
                    assertCount(statement, 4);
                    statement.setNull(1, Types.VARCHAR);
                    assertCount(statement, 0);
                }
            }
        });
    }

    @Test
    public void testLimitBindVariable() throws Exception {
        // t0.c > 0 is false on a NULL c, so a copy filters the scan of t0. The RIGHT join returns k 0 and 1 in
        // the order of t0, and k 3, the last t0 row that passes the filter, matches no t2 row. A copy that
        // took the LIMIT would read only the last rows of t0 for a negative LIMIT, and return too few rows.
        // Shared query workers make the copy an async filter, the only filter that takes a LIMIT.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
                createTables(connection);
                try (
                        Statement statement = connection.createStatement();
                        ResultSet plan = statement.executeQuery("EXPLAIN SELECT t0.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c > 0 LIMIT 1")
                ) {
                    sink.clear();
                    while (plan.next()) {
                        sink.put(plan.getString(1)).put('\n');
                    }
                    if (engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH) {
                        TestUtils.assertContains(sink, "Limit");
                        TestUtils.assertContains(sink, "Hash Join");
                        TestUtils.assertContains(sink, "filter: t0.c > 0");
                        Assert.assertFalse(sink.toString(), Chars.contains(sink, "Hash Right Join"));
                    } else {
                        TestUtils.assertContains(sink, "Async");
                        TestUtils.assertContains(sink, "filter: 0<c");
                        Assert.assertFalse(sink.toString(), Chars.contains(sink, "limit:"));
                    }
                }
                try (PreparedStatement statement = connection.prepareStatement(
                        "SELECT t0.k FROM t0 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c > 0 LIMIT ?"
                )) {
                    for (int i = 0; i < 2; i++) {
                        assertLimit(statement, 1, "0\n");
                        assertLimit(statement, -1, "1\n");
                        assertLimit(statement, -2, "0\n1\n");
                        assertLimit(statement, 3, "0\n1\n");
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    private static void assertCount(PreparedStatement statement, int expectedCount) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            assertResultSet(HEADER + expectedCount + "\n", sink, rs);
        }
    }

    private static void assertLimit(PreparedStatement statement, int limit, String expectedRows) throws SQLException {
        statement.setInt(1, limit);
        try (ResultSet rs = statement.executeQuery()) {
            assertResultSet("k[INTEGER]\n" + expectedRows, sink, rs);
        }
    }

    private static void createTables(java.sql.Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            statement.execute("""
                    INSERT INTO t0 VALUES
                    (1, 0, 'a', '2024-01-05T01:00:00.000000Z'),
                    (2, 1, 'b', '2024-01-05T02:00:00.000000Z'),
                    (NULL, 2, NULL, '2024-01-05T03:00:00.000000Z'),
                    (1, 3, 'a', '2024-01-06T01:00:00.000000Z')
                    """);
            statement.execute("CREATE TABLE t1 (k INT)");
            statement.execute("INSERT INTO t1 VALUES (0), (1), (5)");
            statement.execute("CREATE TABLE t2 (k INT)");
            statement.execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");
        }
    }
}
