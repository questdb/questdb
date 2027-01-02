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
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * EXPLAIN ANALYZE over the PostgreSQL wire protocol: the client reads the plan of a run as it reads that of an EXPLAIN,
 * and each execution of a prepared statement is a run of its own.
 */
public class PGExplainAnalyzeTest extends BasePGTest {

    @Test
    public void testExplainAnalyze() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t AS (SELECT x, (x % 10)::INT k FROM long_sequence(5_000))");
                try (ResultSet plan = statement.executeQuery("EXPLAIN ANALYZE SELECT k, sum(x) FROM t WHERE x > 1_000 GROUP BY k")) {
                    Assert.assertEquals("QUERY PLAN", plan.getMetaData().getColumnName(1));
                    assertScannedRows(read(plan), 4_000);
                }
            }
            try (PreparedStatement select = connection.prepareStatement("EXPLAIN ANALYZE SELECT x FROM t WHERE x > ?")) {
                for (int from : new int[]{4_000, 4_000, 4_990, 0, 5_000}) {
                    select.setLong(1, from);
                    try (ResultSet plan = select.executeQuery()) {
                        assertScannedRows(read(plan), 5_000 - from);
                    }
                }
                try (Statement statement = connection.createStatement()) {
                    statement.execute("INSERT INTO t SELECT x, 1 FROM long_sequence(5_000)");
                }
                select.setLong(1, 4_000);
                try (ResultSet plan = select.executeQuery()) {
                    assertScannedRows(read(plan), 2_000);
                }
            }
        }, () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch"));
    }

    @Test
    public void testFailedRunLeavesTheConnection() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t AS (SELECT x, CASE WHEN x = 4_000 THEN 91.0 ELSE 0.0 END lat FROM long_sequence(5_000))");
            }
            final String sql = "SELECT x, geo_within_radius_latlon(lat, 0.0, 0.0, 0.0, 1.0) FROM t WHERE x > ?";
            try (PreparedStatement select = connection.prepareStatement("EXPLAIN ANALYZE " + sql)) {
                for (int i = 0; i < 2; i++) {
                    select.setLong(1, 0);
                    final SQLException e = Assert.assertThrows(SQLException.class, select::executeQuery);
                    TestUtils.assertContains(e.getMessage(), "latitude must be between -90 and 90 [value=91.0]");
                    select.setLong(1, 4_500);
                    try (ResultSet plan = select.executeQuery()) {
                        assertScannedRows(read(plan), 500);
                    }
                }
            }
            final SQLException e = Assert.assertThrows(SQLException.class, () -> connection.createStatement().execute("EXPLAIN ANALYZE INSERT INTO t VALUES (1, 0.0)"));
            TestUtils.assertContains(e.getMessage(), "EXPLAIN ANALYZE runs the statement and supports SELECT queries only");
            try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("SELECT count() FROM t")) {
                Assert.assertTrue(rows.next());
                Assert.assertEquals(5_000, rows.getLong(1));
            }
        }, () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch"));
    }

    @Test
    public void testLegacyEngine() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            final SQLException e = Assert.assertThrows(SQLException.class, () -> connection.createStatement().executeQuery("EXPLAIN ANALYZE SELECT 1"));
            TestUtils.assertContains(e.getMessage(), "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
        }, () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy"));
    }

    private static void assertScannedRows(String plan, int rows) {
        TestUtils.assertContains(plan, "CPU Time: ");
        TestUtils.assertContains(plan, "Wall Time: ");
        TestUtils.assertContains(plan, "Peak Mem: ");
        final String scan = plan.lines().filter(line -> line.contains("Table Scan")).findFirst().orElseThrow();
        final String[] cells = scan.split("\\|");
        Assert.assertEquals(plan, rows, Integer.parseInt(cells[cells.length - 2].trim().replace(",", "")));
    }

    private static String read(ResultSet plan) throws SQLException {
        final StringSink sink = new StringSink();
        while (plan.next()) {
            sink.put(plan.getString(1)).put('\n');
        }
        return sink.toString();
    }
}
