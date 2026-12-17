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
import io.questdb.cutlass.pgwire.PGOids;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;

public class PGKeepLatestIntervalPushdownTest extends BasePGTest {

    @Test
    public void testStringBindPreservesImplicitCastAndErrorsOverPgWire() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createFixtures(connection);

            final String sql = "SELECT k, s FROM mv WHERE ts >= ?";
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                // Valid non-ISO PG-date format via setString() matches rows
                ps.setString(1, "2026-01-05 UTC");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet("""
                            k[VARCHAR],s[VARCHAR]
                            k2,2026-01-05-beta
                            """, sink, rs);
                }

                // Valid numeric epoch nanoseconds string via setString() matches rows
                ps.setString(1, "1767571200000000000");
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet("""
                            k[VARCHAR],s[VARCHAR]
                            k2,2026-01-05-beta
                            """, sink, rs);
                }

                // Invalid STRING bind throws ImplicitCastException instead of silently returning 0 rows
                ps.setString(1, "not-a-date");
                try (ResultSet rs = ps.executeQuery()) {
                    Assert.fail("Expected PSQLException for invalid STRING bind, got rows: " + rs.next());
                } catch (PSQLException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("inconvertible value"));
                }
            }
        });
    }

    @Test
    public void testUntypedParameterInferenceAndPushdownOverPgWire() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, port) -> {
            createFixtures(connection);

            // 1. Common PGWire case via JDBC: untyped parameter used ONLY in ts >= ? keeps lower-bound pushdown
            //    and infers TIMESTAMP on Describe('S').
            final String pushdownSql = "SELECT k, s FROM mv WHERE ts >= ?";
            try (PreparedStatement ps = connection.prepareStatement(pushdownSql)) {
                final ParameterMetaData pmd = ps.getParameterMetaData();
                Assert.assertEquals(1, pmd.getParameterCount());
                Assert.assertEquals("timestamp", pmd.getParameterTypeName(1));
                for (int i = 0; i < 2; i++) {
                    ps.setTimestamp(1, Timestamp.from(Instant.parse("2026-01-05T00:00:00Z")));
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet("""
                                k[VARCHAR],s[VARCHAR]
                                k2,2026-01-05-beta
                                """, sink, rs);
                    }
                }
            }
            try (PreparedStatement ps = connection.prepareStatement("EXPLAIN " + pushdownSql)) {
                ps.setTimestamp(1, Timestamp.from(Instant.parse("2026-01-05T00:00:00Z")));
                try (ResultSet rs = ps.executeQuery()) {
                    final StringBuilder plan = new StringBuilder();
                    while (rs.next()) {
                        plan.append(rs.getString(1)).append('\n');
                    }
                    Assert.assertTrue(plan.toString(), plan.toString().contains("Interval backward scan on: mv"));
                }
            }

            // 2. Live PGWire extended query Parse(OID=0) + Describe('S') + Bind('2026-01-05') + Execute
            //    for shared $1 across timestamp and non-timestamp expressions.
            try (RawPGClient client = new RawPGClient(port)) {
                // Common case with $1 used only in ts >= $1 still infers PG_TIMESTAMP (1114) and pushes down
                final RawPGClient.QueryResult singleRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1",
                        "2026-01-05"
                );
                Assert.assertEquals(1, singleRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_TIMESTAMP, singleRes.paramOids.getQuick(0));
                Assert.assertEquals(1, singleRes.rows.size());
                Assert.assertEquals("k2", singleRes.rows.getQuick(0).getQuick(0));

                final RawPGClient.QueryResult explainRes = client.parseDescribeBindExecute(
                        "EXPLAIN SELECT k, s FROM mv WHERE ts >= $1",
                        "2026-01-05"
                );
                final StringBuilder rawPlan = new StringBuilder();
                for (int i = 0, n = explainRes.rows.size(); i < n; i++) {
                    rawPlan.append(explainRes.rows.getQuick(i).getQuick(0)).append('\n');
                }
                Assert.assertTrue(rawPlan.toString(), rawPlan.toString().contains("Interval backward scan on: mv"));

                // Mixed unblocked $1 + blocked $2 keeps pushdown for $1 (PG_TIMESTAMP) while typing $2 as PG_VARCHAR
                final RawPGClient.QueryResult mixedExplainRes = client.parseDescribeBindExecute(
                        "EXPLAIN SELECT k, s FROM mv WHERE ts >= $1 AND ts < $2 AND starts_with(s, $2)",
                        "2026-01-01",
                        "2026-01-05"
                );
                Assert.assertEquals(2, mixedExplainRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_TIMESTAMP, mixedExplainRes.paramOids.getQuick(0));
                Assert.assertEquals(PGOids.PG_VARCHAR, mixedExplainRes.paramOids.getQuick(1));
                final StringBuilder mixedPlan = new StringBuilder();
                for (int i = 0, n = mixedExplainRes.rows.size(); i < n; i++) {
                    mixedPlan.append(mixedExplainRes.rows.getQuick(i).getQuick(0)).append('\n');
                }
                Assert.assertTrue(mixedPlan.toString(), mixedPlan.toString().contains("Interval backward scan on: mv"));

                final RawPGClient.QueryResult mixedEmptyRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1 AND ts < $2 AND starts_with(s, $2)",
                        "2026-01-01",
                        "2026-01-05"
                );
                Assert.assertEquals(2, mixedEmptyRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_TIMESTAMP, mixedEmptyRes.paramOids.getQuick(0));
                Assert.assertEquals(PGOids.PG_VARCHAR, mixedEmptyRes.paramOids.getQuick(1));
                Assert.assertEquals(0, mixedEmptyRes.rows.size());

                final RawPGClient.QueryResult mixedMatchRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1 AND ts < $2 AND NOT starts_with(s, $2)",
                        "2026-01-01",
                        "2026-01-05"
                );
                Assert.assertEquals(2, mixedMatchRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_TIMESTAMP, mixedMatchRes.paramOids.getQuick(0));
                Assert.assertEquals(PGOids.PG_VARCHAR, mixedMatchRes.paramOids.getQuick(1));
                Assert.assertEquals(1, mixedMatchRes.rows.size());
                Assert.assertEquals("k1", mixedMatchRes.rows.getQuick(0).getQuick(0));
                Assert.assertEquals("2026-01-01-alpha", mixedMatchRes.rows.getQuick(0).getQuick(1));

                // Shared $1 with starts_with(s, $1) infers PG_VARCHAR (1043) for both >= and <
                for (String op : new String[]{">=", "<"}) {
                    final RawPGClient.QueryResult res = client.parseDescribeBindExecute(
                            "SELECT k, s FROM mv WHERE ts " + op + " $1 AND starts_with(s, $1)",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, res.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, res.paramOids.getQuick(0));
                    if (">=".equals(op)) {
                        Assert.assertEquals(1, res.rows.size());
                        Assert.assertEquals("k2", res.rows.getQuick(0).getQuick(0));
                        Assert.assertEquals("2026-01-05-beta", res.rows.getQuick(0).getQuick(1));
                    } else {
                        Assert.assertEquals(0, res.rows.size());
                    }
                }

                // Shared $1 with s = $1 infers PG_VARCHAR (1043) and returns 0 rows without ImplicitCastException
                final RawPGClient.QueryResult eqRes = client.parseDescribeBindExecute(
                        "SELECT k, s FROM mv WHERE ts >= $1 AND s = $1",
                        "2026-01-05"
                );
                Assert.assertEquals(1, eqRes.paramOids.size());
                Assert.assertEquals(PGOids.PG_VARCHAR, eqRes.paramOids.getQuick(0));
                Assert.assertEquals(0, eqRes.rows.size());

                // Shared $1 in virtual projection ($1 AS tag and starts_with(s, $1)) infers PG_VARCHAR (1043)
                for (String op : new String[]{">=", "<"}) {
                    final RawPGClient.QueryResult tagRes = client.parseDescribeBindExecute(
                            "SELECT ts, k, tag FROM (SELECT ts, k, $1 AS tag FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, tagRes.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, tagRes.paramOids.getQuick(0));
                    Assert.assertEquals(3, tagRes.columnOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, tagRes.columnOids.getQuick(2));
                    Assert.assertEquals(1, tagRes.rows.size());
                    Assert.assertEquals(">=".equals(op) ? "k2" : "k1", tagRes.rows.getQuick(0).getQuick(1));
                    Assert.assertEquals("2026-01-05", tagRes.rows.getQuick(0).getQuick(2));

                    final RawPGClient.QueryResult matchedRes = client.parseDescribeBindExecute(
                            "SELECT k, matched FROM (SELECT ts, k, starts_with(s, $1) AS matched FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1",
                            "2026-01-05"
                    );
                    Assert.assertEquals(1, matchedRes.paramOids.size());
                    Assert.assertEquals(PGOids.PG_VARCHAR, matchedRes.paramOids.getQuick(0));
                    Assert.assertEquals(1, matchedRes.rows.size());
                    Assert.assertEquals(">=".equals(op) ? "k2" : "k1", matchedRes.rows.getQuick(0).getQuick(0));
                    Assert.assertEquals(">=".equals(op) ? "t" : "f", matchedRes.rows.getQuick(0).getQuick(1));
                }
            }
        });
    }

    private void createFixtures(Connection connection) throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            st.execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            st.execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', '2026-01-01-alpha'),
                    ('2026-01-05T14:30:00.000000Z', 'k2', '2026-01-05-beta')
                    """);
        }
        drainWalAndMatViewQueues();
    }
}
