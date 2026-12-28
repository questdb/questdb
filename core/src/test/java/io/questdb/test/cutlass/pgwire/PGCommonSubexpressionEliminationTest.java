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
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;

/**
 * Verifies BATCH CSE triggers and works cleanly on PostgreSQL wire extended prepared statements
 * executed repeatedly with different bind variable values.
 */
public class PGCommonSubexpressionEliminationTest extends BasePGTest {

    @Test
    public void testCsePreparedStatementExecutedTwiceWithDifferentBinds() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED, createRunnable(false), () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy"));
        assertWithPgServer(CONN_AWARE_EXTENDED, createRunnable(true), () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch"));
    }

    private PGJobContextTest.ConnectionAwareRunnable createRunnable(boolean isBatch) {
        return (connection, binary, mode, port) -> {
            try (PreparedStatement create = connection.prepareStatement("CREATE TABLE cse_pg (id INT, a LONG, b LONG)")) {
                create.execute();
            }
            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO cse_pg VALUES (1, 10, 3), (2, -5, 4), (3, NULL, 7)")) {
                insert.execute();
            }
            // ORDER BY computed key `p1` avoids sortPayload deferral so CSE fires on `(a + b) * 3`
            // while `?` bind parameters vary across repeated executions of the prepared statement.
            final String query = "SELECT id, (a + b) * 3 + ? AS p1, (a + b) * 3 + ? AS p2 FROM cse_pg ORDER BY p1";

            final StringBuilder plan = new StringBuilder();
            try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + query)) {
                explain.setLong(1, 2L);
                explain.setLong(2, 10L);
                try (ResultSet rs = explain.executeQuery()) {
                    while (rs.next()) {
                        plan.append(rs.getString(1)).append('\n');
                    }
                }
            }
            if (isBatch) {
                Assert.assertTrue("expected BATCH PG prepared statement to use CSE\n" + plan, plan.toString().contains("AS cse"));
            } else {
                Assert.assertFalse("LEGACY PG prepared statement must not use CSE\n" + plan, plan.toString().contains("AS cse"));
            }

            try (PreparedStatement stmt = connection.prepareStatement(query)) {
                stmt.setLong(1, 2L);
                stmt.setLong(2, 10L);
                sink.clear();
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    id[INTEGER],p1[BIGINT],p2[BIGINT]
                                    3,null,null
                                    2,-1,7
                                    1,41,49
                                    """,
                            sink,
                            rs
                    );
                }

                // Execute the same prepared statement a second time with different bind values
                stmt.setLong(1, -100L);
                stmt.setLong(2, 200L);
                sink.clear();
                try (ResultSet rs = stmt.executeQuery()) {
                    assertResultSet(
                            """
                                    id[INTEGER],p1[BIGINT],p2[BIGINT]
                                    3,null,null
                                    2,-103,197
                                    1,-61,239
                                    """,
                            sink,
                            rs
                    );
                }
            }
        };
    }
}
