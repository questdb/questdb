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

import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;


public class PGPivotTest extends BasePGTest {

    @Test
    public void testBindVariablesAreAllowedElsewhereInPivot() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x) GROUP BY x) ORDER BY x LIMIT ?")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    x[INTEGER],1[BIGINT],2[BIGINT]
                                    1,5,null
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testDynamicPivotIsNotCached() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x))")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT],2[BIGINT]
                                    5,6
                                    """,
                            sink,
                            rs
                    );
                }
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (3, 7), (4, 8);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x))")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT],2[BIGINT],3[BIGINT],4[BIGINT]
                                    5,6,7,8
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testDynamicPivotWithBindVariables() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo WHERE x IN ? ORDER BY x))")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    1[BIGINT]
                                    5
                                    """,
                            sink,
                            rs
                    );
                    if (mode != Mode.SIMPLE) {
                        Assert.fail("should not be supported");
                    }
                } catch (SQLException e) {
                    Assert.assertEquals("ERROR: PIVOT IN subquery returned empty result set\n" +
                            "  Position: 29", e.getMessage());
                }
            }
        });
    }

    @Test
    public void testPivotDottedColumnNames() throws Exception {
        // Pivot values containing dots ('FNCL 2.5') are wrapped in protective quotes internally so
        // the optimiser does not split them at the dot. The PG RowDescription must surface the
        // clean names, not "FNCL 2.5" with embedded quotes (regression for the quote leak).
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE data (grp INT, cat STRING, val INT);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO data VALUES (1,'FNCL 2.5',10),(1,'FNCL 3.0',20),(2,'FNCL 2.5',30),(2,'FNCL 3.0',40);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("data PIVOT (sum(val) FOR cat IN ('FNCL 2.5','FNCL 3.0') GROUP BY grp) ORDER BY grp")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    grp[INTEGER],FNCL 2.5[BIGINT],FNCL 3.0[BIGINT]
                                    1,10,20
                                    2,30,40
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testPivotOperatorTokenColumnNames() throws Exception {
        // Pivot values 'in' and 'and' collide with operator tokens, so the compiler wraps them in
        // protective quotes internally. The PG RowDescription must surface the clean names in /
        // and, not "in" / "and" - the quotes must not leak to wire clients (regression).
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE data (grp INT, cat STRING, val INT);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO data VALUES (1,'in',10),(1,'and',20),(2,'in',30),(2,'and',40);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("data PIVOT (sum(val) FOR cat IN ('in','and') GROUP BY grp) ORDER BY grp")) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(
                            """
                                    grp[INTEGER],in[BIGINT],and[BIGINT]
                                    1,10,20
                                    2,30,40
                                    """,
                            sink,
                            rs
                    );
                }
            }
        });
    }

    @Test
    public void testPivotWithPortal() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            connection.setAutoCommit(false);
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT, z INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y, z) VALUES (1, 2, 3), (4,5,6), (7,8,9), (10,11,12), (13,14,15), (16,17,18), (19,20,21), (21,22,23), (24,25,26), (27, 28, 29), (30, 31, 32), (33, 34, 35), (36, 37, 38), (39, 40, 41);")) {
                Assert.assertFalse(ps.execute());
            }

            connection.commit();

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (SELECT DISTINCT x FROM foo ORDER BY x) GROUP BY z)")) {
                ps.setFetchSize(1);
                Assert.assertTrue(ps.execute());

                try (ResultSet rs = ps.executeQuery()) {
                    rs.setFetchSize(1);
                    int count = 0;

                    while (rs.next()) {
                        ++count;
                    }

                    Assert.assertEquals(14, count);
                }
            }
        });
    }

    @Test
    public void testRegularPivotWithTemporalTextBindVariables() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (ts TIMESTAMP, y INT);")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo VALUES ('2024-01-01', 5), (NULL, 6), (NULL, 7);")) {
                Assert.assertFalse(ps.execute());
            }
            // the PIVOT reads the text of a TIMESTAMP key as = does, each time the statement runs; the parser turns
            // CASE WHEN ts = constant into a switch, which the simple protocol would reach
            try (PreparedStatement pivot = connection.prepareStatement("SELECT * FROM (foo PIVOT (sum(y) FOR ts IN (? AS a)))");
                 PreparedStatement reference = connection.prepareStatement("SELECT sum(CASE WHEN ts = ? AND true THEN y END) a FROM foo")) {
                for (String text : new String[]{"2024-01-01", "not a time", "2024-01-01T00:00:00.000000001", "2024-01-01"}) {
                    pivot.setString(1, text);
                    reference.setString(1, text);
                    Assert.assertEquals(text, pgOutcome(reference), pgOutcome(pivot));
                }
            }
        });
    }

    @Test
    public void testRegularPivotWithBindVariables() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE foo (x INT, y INT);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO foo (x, y) VALUES (1, 5), (2, 6);")) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement("foo PIVOT (sum(y) FOR x IN (?))")) {
                // the simple protocol inlines the value, which then names the column; a bound value is named as written
                final String column = mode == Mode.SIMPLE ? "'1'::INT" : "$1";
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(column + "[BIGINT]\n5\n", sink, rs);
                }
                ps.setInt(1, 2);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet((mode == Mode.SIMPLE ? "'2'::INT" : "$1") + "[BIGINT]\n6\n", sink, rs);
                }
            }
        });
    }

    /**
     * The rows the statement returns, without its header, or its error message without the position it reports.
     */
    private String pgOutcome(PreparedStatement statement) {
        try (ResultSet rs = statement.executeQuery()) {
            sink.clear();
            printToSink(sink, rs, null);
            return sink.toString().substring(sink.toString().indexOf('\n') + 1);
        } catch (SQLException e) {
            final String message = e.getMessage();
            final int position = message.indexOf("\n  Position");
            return position < 0 ? message : message.substring(0, position);
        }
    }
}
