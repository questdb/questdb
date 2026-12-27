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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.std.ObjList;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * INNER joins of a live view, on either side, with the parallel hash join on. A live view tells its row count
 * as it opens, the rows that its table does not hold yet included, unless a filter or a time range
 * reads it. The serial join may switch to hashing its left input where that input alone tells its row count,
 * which the parallel join cannot, so such a join keeps the serial plan, and every other one runs the parallel
 * join. The rows are those of the same query over a table that holds a copy of the view's rows.
 */
public class LiveViewAsyncHashJoinTest extends AbstractLiveViewTest {

    // A non-SEED view drops base rows below the CREATE wall-clock moment, so pin the test clock
    // below the test data.
    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @Test
    public void testInnerJoinsOfALiveView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fact AS (SELECT (x % 8)::INT k, x v, timestamp_sequence('2026-01-01', 1_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dim AS (SELECT x::INT k, x w FROM long_sequence(2))");
            createLiveView();
            try (TableReader reader = getReader("lv")) {
                Assert.assertEquals(2, reader.size());
            }
            assertQuery("SELECT count() n FROM lv").noLeakCheck().noRandomAccess().expectSize().returns("n\n22\n");
            execute("CREATE TABLE copy AS (SELECT * FROM lv) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    // neither input is filtered
                    "SELECT fact.v, lv.val FROM fact JOIN lv ON fact.k = lv.k",
                    "SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k",
                    // the left one is, whatever the right one reads
                    "SELECT fact.v, lv.val FROM fact JOIN lv ON fact.k = lv.k WHERE fact.v > 0",
                    "SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE lv.ts >= '2026-01-01'",
                    "SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE lv.val > 0 AND fact.v > 0",
                    "SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE lv.ts >= '2026-01-01' AND fact.v > 0",
            }) {
                assertParallelHashJoin(sql, sqlExecutionContext);
                assertRowsOfCopy(sql);
            }
            // The right input is filtered. The two rows of dim give way to more than 16 rows of the view, of whose
            // rows its table holds two, and its 22 rows to more than 176 rows of fact.
            final Object[][] serialQueries = {
                    {"SELECT dim.w, lv.val FROM dim JOIN lv ON dim.k = lv.k WHERE lv.val > 0", true},
                    {"SELECT dim.w, lv.val FROM dim JOIN lv ON dim.k = lv.k WHERE lv.val > 104", false},
                    {"SELECT dim.w, lv.val FROM dim JOIN lv ON dim.k = lv.k WHERE lv.ts >= '2026-01-01'", true},
                    {"SELECT dim.w, lv.val FROM dim JOIN lv ON dim.k = lv.k WHERE lv.ts >= (SELECT min(ts) FROM fact)", true},
                    {"SELECT dim.w, lv.val FROM dim JOIN lv ON dim.k = lv.k WHERE lv.ts >= '2026-01-01T00:01:04'", false},
                    {"SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE fact.v > 0", true},
                    {"SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE fact.v > 224", false},
                    {"SELECT fact.v, lv.val FROM lv JOIN fact ON fact.k = lv.k WHERE fact.ts >= '2026-01-01'", true},
            };
            for (Object[] serialQuery : serialQueries) {
                final String sql = (String) serialQuery[0];
                assertOrdinaryPlan(sql, sqlExecutionContext);
                assertRowsOfCopy(sql);
                try (RecordCursorFactory factory = select(sql)) {
                    final ObjList<HashJoinLightRecordCursorFactory> joins = findAll(factory, sqlExecutionContext, HashJoinLightRecordCursorFactory.class);
                    Assert.assertEquals(sql, 1, joins.size());
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(sql, cursor.hasNext());
                    }
                    Assert.assertEquals(sql, serialQuery[1], joins.getQuick(0).isMasterHashedInstead());
                }
            }
            execute("DROP LIVE VIEW lv");
        });
    }

    // Asserts that the query returns the rows of the same query over the copy of the view. Their order may differ:
    // the row count of a table bounds the rows of a filtered input, and so may pick the input the join hashes,
    // where a live view may hold more rows than its table.
    private static void assertRowsOfCopy(String sql) throws Exception {
        assertSqlCursors("SELECT * FROM (" + sql.replace("lv", "copy") + ") ORDER BY 1, 2", "SELECT * FROM (" + sql + ") ORDER BY 1, 2");
    }

    // A live view whose table holds its first 2 rows and whose in-memory tier the next 20.
    private void createLiveView() throws Exception {
        execute("CREATE TABLE base (k INT, val LONG, ts TIMESTAMP, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT k, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base SELECT (x % 8)::INT k, x val, timestamp_sequence('2026-01-01', 1_000_000) ts, 'g' g FROM long_sequence(2)");
            drainWalQueue();
            drainJob(job);
            drainWalQueue();
            execute("INSERT INTO base SELECT (x % 8)::INT k, x + 100 val, timestamp_sequence('2026-01-01T00:01:00', 1_000_000) ts, 'g' g FROM long_sequence(20)");
            drainWalQueue();
            drainJob(job);
        }
    }
}
