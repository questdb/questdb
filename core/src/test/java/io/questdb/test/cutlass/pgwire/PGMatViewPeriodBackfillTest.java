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

import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * Backfill over pg-wire into a materialized view that a period timer refreshes. The commit-time check caps the
 * frozen zone at the last period the timer refreshed, so a statement prepared once refuses a row of a period that
 * no refresh computed yet, and takes the same row once the period refresh has run.
 */
public class PGMatViewPeriodBackfillTest extends BasePGTest {
    private static final String INSERT_SQL = "INSERT INTO price_1h VALUES (?, ?, ?)";
    // At 2024-09-11T10:00 the own floor is min(base max 09:59, clock 10:00) - 24h = 2024-09-10T09:00, and the last
    // refreshed period ends at 2024-09-10T00:00, which caps it.
    private static final String MANAGED_ZONE_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=price_1h, "
            + "maxRowTs=2024-09-10T05:00:00.000000Z, rowBucket=[2024-09-10T05:00:00.000000Z, 2024-09-10T06:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T00:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";

    @Test
    public void testPreparedInsertIntoPeriodViewAcrossPeriodRefresh() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 24h, built at 2024-09-10T08:00. The period timer next runs at
        // 2024-09-11T10:00, ten hours late. A prepared INSERT of 2024-09-10T05:00 fails before the period refresh,
        // and the connection stays usable; the same statement inserts the row after it, and the next period refresh
        // keeps the row.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            currentMicros = parseFloorPartialTimestamp("2024-09-10T08:00");
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-11T09:59')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
            drainWalAndMatViewQueues();
            drainMatViewTimerQueue(timerJob);
            final String builtRows = """
                    sym[VARCHAR],price[DOUBLE],ts[TIMESTAMP]
                    a,1.0,2024-09-09 12:00:00.0
                    """;
            assertViewRows(connection, builtRows);

            currentMicros = parseFloorPartialTimestamp("2024-09-11T10:00");
            try (PreparedStatement insert = connection.prepareStatement(INSERT_SQL)) {
                try {
                    executeInsert(insert);
                    Assert.fail("the INSERT must fail before the period refresh");
                } catch (PSQLException e) {
                    final ServerErrorMessage serverError = e.getServerErrorMessage();
                    Assert.assertNotNull(serverError);
                    TestUtils.assertEquals(MANAGED_ZONE_MESSAGE, serverError.getMessage());
                }
                drainWalAndMatViewQueues();
                assertViewRows(connection, builtRows);

                drainMatViewTimerQueue(timerJob);
                drainWalAndMatViewQueues();
                Assert.assertEquals(1, executeInsert(insert));
            }
            drainWalAndMatViewQueues();
            final String backfilledRows = """
                    sym[VARCHAR],price[DOUBLE],ts[TIMESTAMP]
                    a,1.0,2024-09-09 12:00:00.0
                    a,2.0,2024-09-10 03:00:00.0
                    q,99.0,2024-09-10 05:00:00.0
                    """;
            assertViewRows(connection, backfilledRows);

            currentMicros = parseFloorPartialTimestamp("2024-09-12T00:00");
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            assertViewRows(connection, backfilledRows + "a,3.0,2024-09-11 09:00:00.0\n");
        });
    }

    private static void assertViewRows(Connection connection, String expected) throws Exception {
        try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery("SELECT * FROM price_1h ORDER BY ts, sym")) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    private static int executeInsert(PreparedStatement insert) throws Exception {
        insert.setString(1, "q");
        insert.setDouble(2, 99.0);
        insert.setString(3, "2024-09-10T05:00:00.000000Z");
        return insert.executeUpdate();
    }
}
