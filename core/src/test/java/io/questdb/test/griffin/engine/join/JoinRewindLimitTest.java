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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A negative LIMIT over a join reads the master from its last rows, rewinding the join over older master rows, only
 * where a rewind keeps the slave side of every step: an ASOF or LT join that scans its slave forward from the first
 * row, or keeps copies of the slave rows, would read its slave again on each rewind, so the LIMIT runs it once over
 * every master row. Any other negative LIMIT counts the rows of the join and reads them again, from a copy of its
 * input where the join would run a SAMPLE BY again, as the legacy planner does.
 */
public class JoinRewindLimitTest extends AbstractCairoTest {
    private static final String KEYED_SAMPLE_BY = "(SELECT ts, sym, avg(bid) b FROM quotes SAMPLE BY 15m) q ON (sym)";
    private static final String MASTER_SUFFIX_READ = "Row backward scan";
    private static final String UNKEYED_SAMPLE_BY = "(SELECT ts, avg(bid) b FROM quotes SAMPLE BY 15m) q";

    @Test
    public void testJoinsThatKeepTheirSlaveReadTheLastMasterRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables("HOUR");
            final String[][] cases = {
                    // a time-frame ASOF join seeks its slave by the master timestamp
                    {"ASOF JOIN quotes q ON (sym)", "q.bid", "Filtered AsOf Join Fast"},
                    {"LT JOIN quotes q", "q.bid", "Lt Join Fast"},
                    // a hash join keeps its hash table, here of a SAMPLE BY
                    {"JOIN (SELECT ts, max(bid) bid FROM quotes SAMPLE BY 15m) q ON (ts)", "q.bid", "Hash Join"},
            };
            for (String[] c : cases) {
                final String[] conditions = conditions(c[1]);
                for (int i = 0; i < conditions.length; i++) {
                    assertLastRows("", c[0], conditions[i], i, c[2], true);
                }
            }
        });
    }

    @Test
    public void testSlaveReplayingJoinsRunOnceDay() throws Exception {
        assertSlaveReplayingJoinsRunOnce("DAY");
    }

    @Test
    public void testSlaveReplayingJoinsRunOnceHour() throws Exception {
        assertSlaveReplayingJoinsRunOnce("HOUR");
    }

    @Test
    public void testSlaveReplayingJoinsRunOncePlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables("HOUR");
            assertQuery("SELECT * FROM trades t ASOF JOIN " + KEYED_SAMPLE_BY + " WHERE t.sym = 'RARE' AND q.b < 0 LIMIT -10")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation               | Table  | Workers |
                            ---------------------------------------------------
                            |  0 | Limit                   |        |       1 |
                            |  1 | └─Projection            |        |       1 |
                            |* 2 |   └─Filter              |        |       1 |
                            |* 3 |     └─Asof Join Sweep   |        |       1 |
                            |* 4 |       ├─Table Scan      | trades |       1 |
                            |  5 |       └─Stream Group By |        |       1 |
                            |* 6 |         └─Table Scan    | quotes |       1 |
                            ---------------------------------------------------
                            
                              0 - limit: -10
                              1 - columns: [t.ts, t.sym, t.px, q.ts AS ts1, q.sym AS sym1, q.b]
                              2 - filter: q.b < 0
                              3 - condition: t.sym = q.sym
                              4 - filter: t.sym = 'RARE'
                              5 - keys: [timestamp_floor_utc('15m', ts, null, '00:00', null) AS ts, sym]
                                  values: [avg(bid) AS b]
                              6 - filter: sym = 'RARE'
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Limit value: -10 skip-rows: baseRows-10 take-rows-max: 10
                                Materialize
                                    SelectedRecord
                                        Filter filter: q.b<0
                                            SelectedRecord
                                                AsOf Join
                                                  condition: sym=t.sym
                                                    Async JIT Filter workers: 1
                                                      filter: sym='RARE'
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: trades
                                                    Async JIT Stream Group By workers: 1
                                                      segmentKey: timestamp_floor_utc('15m',ts)
                                                      keys: [ts,sym]
                                                      keyFunctions: [timestamp_floor_utc('15m',ts)]
                                                      values: [avg(bid)]
                                                      filter: sym='RARE'
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: quotes
                            """);
        });
    }

    private static String[] conditions(String slaveColumn) {
        return conditions("t.sym = 'RARE'", slaveColumn);
    }

    private static String[] conditions(String masterCondition, String slaveColumn) {
        // no joined row matches; only the oldest few match, fewer than the LIMIT; and every joined row matches
        return new String[]{
                masterCondition + " AND " + slaveColumn + " < 0",
                masterCondition + " AND " + slaveColumn + " < 60",
                masterCondition + " AND " + slaveColumn + " > 0",
        };
    }

    private void assertLastRows(
            String hint,
            String join,
            String where,
            int matchClass,
            String joinPlan,
            boolean isMasterSuffixRead
    ) throws Exception {
        final String sql = "SELECT " + hint + "* FROM trades t " + join + " WHERE " + where + " LIMIT -10";
        final String reference = "SELECT * FROM (SELECT * FROM (SELECT " + hint + "* FROM trades t " + join + " WHERE " + where + ")"
                + " ORDER BY ts DESC LIMIT 10) ORDER BY ts";
        final StringSink expected = new StringSink();
        printSql(reference, expected);
        // the header and a line per row
        final long rowCount = expected.toString().chars().filter(ch -> ch == '\n').count() - 1;
        switch (matchClass) {
            case 0 -> Assert.assertEquals(reference, 0, rowCount);
            case 1 -> Assert.assertTrue(reference + ": " + rowCount, rowCount > 0 && rowCount < 10);
            default -> Assert.assertEquals(reference, 10, rowCount);
        }
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        if (isBatchEngine()) {
            // The batch engine evaluates negative LIMIT in a single streaming pass via its Limit operator
            // instead of legacy's two-pass Row backward scan or Materialize wrapper.
            final String batchJoinPlan;
            if (joinPlan.contains("AsOf")) {
                batchJoinPlan = isMasterSuffixRead ? "Asof Join Frame Lookup" : "Asof Join";
            } else if (joinPlan.contains("Lt")) {
                batchJoinPlan = isMasterSuffixRead ? "Lt Join Frame Lookup" : "Lt Join";
            } else {
                batchJoinPlan = joinPlan;
            }
            TestUtils.assertContains(sql, plan, batchJoinPlan);
            TestUtils.assertContains(sql, plan, "limit: -10");
        } else {
            TestUtils.assertContains(sql, plan, joinPlan);
            Assert.assertEquals(sql + '\n' + plan, isMasterSuffixRead, plan.toString().contains(MASTER_SUFFIX_READ));
            // the LIMIT counts the rows and reads them again from a copy of its input where the join would run a SAMPLE BY
            // again, as the legacy planner does
            Assert.assertEquals(sql + '\n' + plan, !isMasterSuffixRead && join.contains("SAMPLE BY"), plan.toString().contains("\n    Materialize\n"));
        }
        try (RecordCursorFactory factory = select(sql)) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    println(factory, cursor);
                    TestUtils.assertEquals(sql, expected, sink);
                }
            }
        }
    }

    private void assertSlaveReplayingJoinsRunOnce(String partitionBy) throws Exception {
        assertMemoryLeak(() -> {
            createTables(partitionBy);
            final String linear = "/*+ asof_linear(t q) */ ";
            final String[][] cases = {
                    // a full-fat join copies the rows of a slave without random access into its map
                    {"", "ASOF JOIN " + KEYED_SAMPLE_BY, "q.b", "AsOf Join"},
                    {"", "LT JOIN " + KEYED_SAMPLE_BY, "q.b", "Lt Join"},
                    {"", "ASOF JOIN " + UNKEYED_SAMPLE_BY, "q.b", "AsOf Join"},
                    {"", "LT JOIN " + UNKEYED_SAMPLE_BY, "q.b", "Lt Join"},
                    // a linear join scans its slave forward from the first row
                    {"", "LT JOIN quotes q ON (sym)", "q.bid", "Lt Join Light"},
                    {linear, "ASOF JOIN quotes q ON (sym)", "q.bid", "AsOf Join Light"},
                    {linear, "ASOF JOIN quotes q", "q.bid", "AsOf Join"},
                    {linear, "LT JOIN quotes q", "q.bid", "Lt Join"},
                    // a dense or memoized scan forgets on a rewind where it found each key; the master filter
                    // selects the 'RARE' trades without a filter on the key, which the slave would take over
                    {"/*+ asof_dense(t q) */ ", "ASOF JOIN quotes q ON (sym)", "q.bid", "AsOf Join Dense Single Symbol", "t.px % 10 = 5"},
                    {"/*+ asof_memoized(t q) */ ", "ASOF JOIN quotes q ON (sym)", "q.bid", "AsOf Join Memoized Scan", "t.px % 10 = 5"},
                    {"/*+ asof_memoized_driveby(t q) */ ", "ASOF JOIN quotes q ON (sym)", "q.bid", "AsOf Join Memoized Scan", "t.px % 10 = 5"},
            };
            for (String[] c : cases) {
                final String[] conditions = c.length > 4 ? conditions(c[4], c[2]) : conditions(c[2]);
                for (int i = 0; i < conditions.length; i++) {
                    assertLastRows(c[0], c[1], conditions[i], i, c[3], false);
                }
            }
        });
    }

    private void createTables(String partitionBy) throws Exception {
        // a trade every 5 minutes, every tenth one 'RARE', and a quote of one of three symbols at the same times
        execute("CREATE TABLE trades AS (SELECT timestamp_sequence('2024-01-01', 300_000_000) ts,"
                + " (CASE WHEN x % 10 = 5 THEN 'RARE' ELSE 'A' END)::SYMBOL sym, x::DOUBLE px"
                + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY " + partitionBy);
        execute("CREATE TABLE quotes AS (SELECT timestamp_sequence('2024-01-01', 300_000_000) ts,"
                + " (CASE WHEN x % 3 = 0 THEN 'RARE' WHEN x % 3 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym, x::DOUBLE bid"
                + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY " + partitionBy);
    }
}
