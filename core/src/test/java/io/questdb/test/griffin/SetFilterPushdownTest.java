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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.SetOperationClause;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.LongPredicate;

public class SetFilterPushdownTest extends AbstractCairoTest {
    // 2024-01-01T00:00:00Z in nanoseconds
    private static final long BASE_NANOS = 1_704_067_200_000_000_000L;

    @Test
    public void testAliasesThreeBranchesAndConjunctResidualKeepTheirScopes() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String source = "(SELECT id,ta time FROM lp_sp_a UNION ALL SELECT id,tb other FROM lp_sp_b"
                    + " UNION ALL SELECT id,ta changed FROM lp_sp_a)";
            assertRowsAndIntervalScans("SELECT id FROM " + source + " WHERE time>='2024-01-03T00:00:00.000000Z' AND id<5 ORDER BY id",
                    "id\n3\n3\n3\n3\n4\n4\n", 3);
            assertRowsAndIntervalScans("SELECT id FROM " + source + " WHERE time='2024-01-02T00:00:00.000000Z'"
                            + " OR time='2024-01-04T00:00:00.000000Z' ORDER BY id",
                    "id\n2\n2\n2\n2\n2\n5\n", 3);
            assertLogicalResidual("SELECT id FROM " + source + " WHERE id>3 ORDER BY id",
                    "id\n4\n4\n5\n", 1);
        });
    }

    @Test
    public void testAllSetOperationsKeepTupleAndDuplicateSemantics() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            // Balance the overlapping tuple; unmatched duplicates must survive EXCEPT ALL.
            execute("INSERT INTO lp_sp_b VALUES ('2024-01-02',2)");
            final ObjList<String> operations = new ObjList<>("UNION ALL", "UNION", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL");
            final ObjList<String> expected = new ObjList<>(
                    "id\n2\n2\n2\n2\n3\n3\n4\n4\n5\n", "id\n2\n3\n4\n5\n",
                    "id\n3\n", "id\n3\n3\n", "id\n2\n", "id\n2\n2\n"
            );
            for (int i = 0, n = operations.size(); i < n; i++) {
                final String sql = "SELECT id FROM (SELECT ta time,id FROM lp_sp_a " + operations.getQuick(i)
                        + " SELECT tb other,id FROM lp_sp_b) WHERE time>='2024-01-02T00:00:00.000000Z' ORDER BY id";
                assertRowsAndIntervalScans(sql, expected.getQuick(i), 2);
            }
        });
    }

    @Test
    public void testJoinConjunctsBoundPerBranchLeaveNoFilterAboveTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a SELECT x::INT % 4, timestamp_sequence('2024-01-01', 1_800_000_000L) FROM long_sequence(150)");
            execute("INSERT INTO b SELECT x::INT % 4, timestamp_sequence('2024-01-01', 1_800_000_000L) FROM long_sequence(150)");
            final String set = "(SELECT ts v, k id FROM a UNION ALL SELECT ts::TIMESTAMP_NS v1, k id1 FROM b";
            final String filter = "u.v > '2024-01-02T05:00:00.000000Z'";
            final String plan = """
                    SelectedRecord
                        Hash Join Light
                          condition: x.k=u.id
                            Union All
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: a
                                          intervals: [("2024-01-02T05:00:00.000001Z","MAX")]
                                Filter filter: 2024-01-02T05:00:00.000000000Z<v1
                                    VirtualRecord
                                      functions: [ts::timestamp_ns,k]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            Hash
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: b
                    """;
            final String batchPlan = """
                    --------------------------------------------------
                    | Id | Operation               | Table | Workers |
                    --------------------------------------------------
                    |  0 | Projection              |       |       1 |
                    |* 1 | └─Hash Join             |       |       1 |
                    |  2 |   ├─Union All           |       |       1 |
                    |  3 |   │ ├─Projection        |       |       1 |
                    |  4 |   │ │ └─Projection      |       |       1 |
                    |* 5 |   │ │   └─Interval Scan | a     |       1 |
                    |  6 |   │ └─Projection        |       |       1 |
                    |* 7 |   │   └─Interval Scan   | b     |       1 |
                    |  8 |   └─Hash Build          |       |       1 |
                    |  9 |     └─Table Scan        | b     |       1 |
                    --------------------------------------------------
                    
                      0 - columns: [u.v, u.id]
                      1 - condition: u.id = x.k
                      3 - columns: [v::TIMESTAMP_NS, id]
                      4 - columns: [ts AS v, k AS id]
                      5 - intervals: ts in [2024-01-02T05:00:00.000001Z, +inf)
                      6 - columns: [ts::TIMESTAMP_NS AS v1, k AS id1]
                      7 - intervals: ts in [2024-01-02T05:00:00.000001Z, +inf)
                          filter: ts::TIMESTAMP_NS > '2024-01-02T05:00:00.000000Z'::TIMESTAMP_NS
                    """;
            for (String shape : new String[]{" u JOIN b x ON u.id = x.k AND %s", " u JOIN b x ON u.id = x.k WHERE %s"}) {
                final String query = "SELECT v, id FROM " + set + ")" + String.format(shape, filter);
                assertQuery(query).noLeakCheck().withBatchPlan(batchPlan).assertsPlan(plan);
                assertSqlCursors("SELECT v, id FROM " + set + " LIMIT 1_000_000)" + String.format(shape, filter), query);
            }
        });
    }

    @Test
    public void testLimitAndLatestBranchesFilterAboveTheirBarriers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_events (ts TIMESTAMP,id INT,k SYMBOL) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_events VALUES ('2024-01-01T00:00:00',1,'A'),('2024-01-01T01:00:00',2,'A'),('2024-01-01T02:00:00',3,'A')");
            execute("CREATE TABLE lp_sp_plain (ts TIMESTAMP,id INT,k SYMBOL) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_plain VALUES ('2024-01-01T01:00:00',30,'B')");
            final String limited = "SELECT id FROM (SELECT * FROM (SELECT ts,id FROM lp_sp_events LIMIT 1)"
                    + " UNION ALL SELECT ts,id FROM lp_sp_plain) WHERE hour(ts)>0 ORDER BY id";
            assertRowsAndIntervalScans(limited, "id\n30\n", 0);
            assertLogicalResidual(limited, "id\n30\n", 0);
            final String latest = " FROM (SELECT ts,id FROM lp_sp_events LATEST ON ts PARTITION BY k"
                    + " UNION ALL SELECT ts,id FROM lp_sp_plain) WHERE hour(ts)<2 ORDER BY id";
            assertRowsAndIntervalScans("SELECT ts,id" + latest, "ts\tid\n2024-01-01T01:00:00.000000Z\t30\n", 0);
            assertLogicalResidual("SELECT id" + latest, "id\n30\n", 0);
            final String setLimit = "SELECT id FROM (SELECT ts,id FROM lp_sp_events UNION ALL SELECT ts,id FROM lp_sp_plain LIMIT 1)"
                    + " WHERE hour(ts)>0 ORDER BY id";
            assertRowsAndIntervalScans(setLimit, "id\n", 0);

            // one filter above the barrier holds every conjunct pushed into the branch
            for (String branch : new String[]{"LIMIT 2", "LATEST ON ts PARTITION BY id"}) {
                assertQuery("SELECT id FROM (SELECT * FROM (SELECT ts,id FROM lp_sp_events " + branch + ")"
                        + " UNION ALL SELECT ts,id FROM lp_sp_plain) WHERE ts!=0 AND ts!='2024-01-01T01:00:00' AND ts!='2024-01-01T02:00:00' ORDER BY id")
                        .noLeakCheck()
                        .withPlanContaining("filter: (0!=ts and 2024-01-01T01:00:00.000000Z!=ts and 2024-01-01T02:00:00.000000Z!=ts)\n")
                        .withBatchPlanContaining("─Filter", "filter: ts != 0 AND ts != '2024-01-01T01:00:00'::TIMESTAMP AND ts != '2024-01-01T02:00:00'::TIMESTAMP\n")
                        .returns("id\n1\n");
            }
        });
    }

    @Test
    public void testMixedPrecisionBoundsReachIntervalScansAtBranchPrecision() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            final String set = "SELECT * FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano) WHERE ";
            // ts_us * 1000 > 1001 holds from 2us on; ts_ns > 1001 from 1002ns on
            assertQuery(set + "ts > " + nanos(1_001))
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation         | Table       | Workers |
                            --------------------------------------------------
                            |  0 | Union All         |             |       1 |
                            |  1 | ├─Projection      |             |       1 |
                            |* 2 | │ └─Interval Scan | lp_sp_micro |       1 |
                            |* 3 | └─Interval Scan   | lp_sp_nano  |       1 |
                            --------------------------------------------------
                            
                              1 - columns: [ts::TIMESTAMP_NS, id]
                              2 - intervals: ts in [2024-01-01T00:00:00.000002Z, +inf)
                              3 - intervals: ts in [2024-01-01T00:00:00.000001002Z, +inf)
                            """)
                    .assertsPlan("""
                            Union All
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_micro
                                      intervals: [("2024-01-01T00:00:00.000002Z","MAX")]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_nano
                                      intervals: [("2024-01-01T00:00:00.000001002Z","MAX")]
                            """);
            // ts_us * 1000 >= 1001 holds from 2us on, the lower bound rounds up
            assertQuery(set + "ts >= " + nanos(1_001))
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation         | Table       | Workers |
                            --------------------------------------------------
                            |  0 | Union All         |             |       1 |
                            |  1 | ├─Projection      |             |       1 |
                            |* 2 | │ └─Interval Scan | lp_sp_micro |       1 |
                            |* 3 | └─Interval Scan   | lp_sp_nano  |       1 |
                            --------------------------------------------------
                            
                              1 - columns: [ts::TIMESTAMP_NS, id]
                              2 - intervals: ts in [2024-01-01T00:00:00.000002Z, +inf)
                              3 - intervals: ts in [2024-01-01T00:00:00.000001001Z, +inf)
                            """)
                    .assertsPlan("""
                            Union All
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_micro
                                      intervals: [("2024-01-01T00:00:00.000002Z","MAX")]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_nano
                                      intervals: [("2024-01-01T00:00:00.000001001Z","MAX")]
                            """);
            // ts_us * 1000 < 999 and <= 999 hold up to 0us, the upper bound rounds down
            for (String operator : new String[]{"<", "<="}) {
                assertQuery(set + "ts " + operator + ' ' + nanos(999))
                        .noLeakCheck()
                        .withBatchPlan("""
                                --------------------------------------------------
                                | Id | Operation         | Table       | Workers |
                                --------------------------------------------------
                                |  0 | Union All         |             |       1 |
                                |  1 | ├─Projection      |             |       1 |
                                |* 2 | │ └─Interval Scan | lp_sp_micro |       1 |
                                |* 3 | └─Interval Scan   | lp_sp_nano  |       1 |
                                --------------------------------------------------
                                
                                  1 - columns: [ts::TIMESTAMP_NS, id]
                                  2 - intervals: ts in [-inf, 2024-01-01T00:00:00.000001Z)
                                  3 - intervals: ts in [-inf, 2024-01-01T00:00:00.00000""" + (operator.length() == 1 ? "0999" : "1") + "Z)\n")
                        .assertsPlan("Union All\n"
                                + "    PageFrame\n"
                                + "        Row forward scan\n"
                                + "        Interval forward scan on: lp_sp_micro\n"
                                + "          intervals: [(\"MIN\",\"2024-01-01T00:00:00.000000Z\")]\n"
                                + "    PageFrame\n"
                                + "        Row forward scan\n"
                                + "        Interval forward scan on: lp_sp_nano\n"
                                + "          intervals: [(\"MIN\",\"2024-01-01T00:00:00.000000" + (operator.length() == 1 ? "998" : "999") + "Z\")]\n");
            }
            // BETWEEN keeps [ceil(999ns), floor(1001ns)] = [1us, 1us] in microseconds
            assertQuery(set + "ts BETWEEN " + nanos(999) + " AND " + nanos(1_001))
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation         | Table       | Workers |
                            --------------------------------------------------
                            |  0 | Union All         |             |       1 |
                            |  1 | ├─Projection      |             |       1 |
                            |* 2 | │ └─Interval Scan | lp_sp_micro |       1 |
                            |* 3 | └─Interval Scan   | lp_sp_nano  |       1 |
                            --------------------------------------------------
                            
                              1 - columns: [ts::TIMESTAMP_NS, id]
                              2 - intervals: ts in 2024-01-01T00:00:00.000001Z
                              3 - intervals: ts in [2024-01-01T00:00:00.000000999Z, 2024-01-01T00:00:00.000001002Z)
                            """)
                    .assertsPlan("""
                            Union All
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_micro
                                      intervals: [("2024-01-01T00:00:00.000001Z","2024-01-01T00:00:00.000001Z")]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_nano
                                      intervals: [("2024-01-01T00:00:00.000000999Z","2024-01-01T00:00:00.000001001Z")]
                            """);
            // a microsecond column holds 1000ns, but not 999ns
            assertQuery(set + "ts IN (" + nanos(999) + ',' + nanos(1_000) + ')')
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation         | Table       | Workers |
                            --------------------------------------------------
                            |  0 | Union All         |             |       1 |
                            |  1 | ├─Projection      |             |       1 |
                            |* 2 | │ └─Interval Scan | lp_sp_micro |       1 |
                            |* 3 | └─Interval Scan   | lp_sp_nano  |       1 |
                            --------------------------------------------------
                            
                              1 - columns: [ts::TIMESTAMP_NS, id]
                              2 - intervals: ts in 2024-01-01T00:00:00.000001Z
                              3 - intervals: ts in 2024-01-01T00:00:00.000000999Z, 2024-01-01T00:00:00.000001Z
                            """)
                    .assertsPlan("""
                            Union All
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_micro
                                      intervals: [("2024-01-01T00:00:00.000001Z","2024-01-01T00:00:00.000001Z")]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: lp_sp_nano
                                      intervals: [("2024-01-01T00:00:00.000000999Z","2024-01-01T00:00:00.000000999Z"),("2024-01-01T00:00:00.000001000Z","2024-01-01T00:00:00.000001000Z")]
                            """);
        });
    }

    @Test
    public void testMixedPrecisionBranchFiltersSurviveParameterRebind() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            final String set = "(SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            final String sql = "SELECT id FROM " + set + " WHERE ts > $1 ORDER BY id";
            for (int defined = 0; defined < 2; defined++) {
                bindVariableService.clear();
                if (defined == 1) {
                    bindVariableService.setTimestampNano(0, BASE_NANOS + 1_001);
                }
                // an undefined parameter takes the set's TIMESTAMP_NS type, and both branches scan the intervals it bounds
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    Assert.assertEquals(0, countSetResiduals(compiler.getPlanForTesting()));
                    Assert.assertEquals(2, countIntervalScans(factory, new TextPlanSink()));
                    bindVariableService.setTimestampNano(0, BASE_NANOS + 1_001);
                    assertRowsOnly(factory, "id\n3\n");
                    bindVariableService.setTimestampNano(0, BASE_NANOS + 999);
                    assertRowsOnly(factory, "id\n2\n3\n12\n13\n");
                    bindVariableService.setTimestampNano(0, BASE_NANOS - 1);
                    assertRowsOnly(factory, "id\n1\n2\n3\n11\n12\n13\n");
                }
                bindVariableService.setTimestampNano(0, BASE_NANOS + 1_000);
                assertMixedFilter(set, "ts > $1", "id\n3\n13\n", 0);
                assertRowsAndIntervalScans(sql, "id\n3\n13\n", 2);
            }
        });
    }

    @Test
    public void testMixedPrecisionComparisonsMatchTheSetAtMicrosecondBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            final String set = "(SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            // the instants the set returns, in nanoseconds after 2024-01-01, ordered by id
            final int[] ids = {1, 2, 3, 11, 12, 13};
            final long[] values = {0, 1_000, 2_000, 999, 1_000, 1_001};
            // one nanosecond before, at and after the microsecond boundary
            for (long c : new long[]{999, 1_000, 1_001}) {
                assertModelFilters(set, "ts", ids, values, c, 2_000, 0, 1_500);
            }
            // a cast to a coarser temporal type truncates the set's value to what the branch already holds
            assertMixedFilter(set, "ts::TIMESTAMP >= '2024-01-01T00:00:00.000001Z'", "id\n2\n3\n12\n13\n", 0);
            assertMixedFilter(set, "ts::DATE = '2024-01-01'", "id\n1\n2\n3\n11\n12\n13\n", 0);
            // a TIMESTAMP branch compares text parameters exactly
            bindVariableService.clear();
            bindVariableService.setVarchar(0, new Utf8String("2024-01-01T00:00:00.000000001Z"));
            assertMixedFilter(set, "ts >= $1", "id\n2\n3\n11\n12\n13\n", 0);
        });
    }

    @Test
    public void testMixedPrecisionDateBranchesMatchTheSetAtMillisecondBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_dates (d DATE,id INT)");
            execute("INSERT INTO lp_sp_dates VALUES ('2024-01-01T00:00:00.000Z',1),('2024-01-01T00:00:00.001Z',2),('2024-01-01T00:00:00.002Z',3),(NULL,4)");
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES ('2024-01-01T00:00:00.000999Z',11),('2024-01-01T00:00:00.001000Z',12),('2024-01-01T00:00:00.001001Z',13)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_nano VALUES ('2024-01-01T00:00:00.000999999Z',21),('2024-01-01T00:00:00.001000000Z',22),('2024-01-01T00:00:00.001000001Z',23)");
            final String micros = "(SELECT d c,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_micro)";
            final int[] ids = {1, 2, 3, 4, 11, 12, 13};
            // the instants the sets return, in nanoseconds after 2024-01-01, ordered by id
            final long[] microValues = {0, 1_000_000, 2_000_000, Numbers.LONG_NULL, 999_000, 1_000_000, 1_001_000};
            // a microsecond before, at and after the millisecond boundary
            for (long c : new long[]{999_000, 1_000_000, 1_001_000}) {
                assertModelFilters(micros, "c", ids, microValues, c, 2_000_000, 0, 1_500_000);
            }
            final int[] nanoIds = {1, 2, 3, 4, 21, 22, 23};
            final long[] nanoValues = {0, 1_000_000, 2_000_000, Numbers.LONG_NULL, 999_999, 1_000_000, 1_000_001};
            // a nanosecond before, at and after the millisecond boundary
            for (long c : new long[]{999_999, 1_000_000, 1_000_001}) {
                assertModelFilters("(SELECT d c,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_nano)", "c", nanoIds, nanoValues, c,
                        2_000_000, 0, 1_500_000);
            }
            // computed text the set types as TIMESTAMP rounds into the DATE branch as a literal does
            assertMixedFilter(micros, "c >= '2024-01-01T00:00:00.000999Z'::VARCHAR", "id\n2\n3\n11\n12\n13\n", 0);
            // calls whose value does not depend on the precision bind again over the DATE column
            assertMixedFilter(micros, "hour(c) = 0", "id\n1\n2\n3\n11\n12\n13\n", 0);
            assertMixedFilter(micros, "timestamp_floor('T', c) = '2024-01-01T00:00:00.001Z'", "id\n2\n12\n13\n", 0);
            assertMixedFilter(micros, "dateadd('h', 1, c) > '2024-01-01T01:00:00.000999Z'", "id\n2\n3\n12\n13\n", 0);
            // text IN spans its interval in every branch, computed text included
            assertMixedFilter(micros, "c IN '2024-01-01T00:00:00.001'", "id\n2\n12\n13\n", 0);
            assertMixedFilter(micros, "c IN concat('2024-01-01T00:00:00', '.001')", "id\n2\n12\n13\n", 0);
            // an epoch number in interval text reads in the unit of the set's type in every branch, also where a day
            // filter rebuilds the text and in a list: 1704067200001000 microseconds is 2024-01-01T00:00:00.001, a Monday
            assertMixedFilter(micros, "c IN '1704067200001000#Mon'", "id\n2\n12\n", 0);
            assertMixedFilter(micros, "c IN '1704067200001000'::VARCHAR", "id\n2\n12\n", 0);
            assertMixedFilter(micros, "c IN ('1704067200001000#Mon', '2023')", "id\n2\n12\n", 0);
            assertMixedFilter(micros, "c NOT IN '1704067200001000#Mon'", "id\n1\n3\n4\n11\n13\n", 0);
            final String nanos = "(SELECT d c,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_nano)";
            assertMixedFilter(nanos, "c IN '1704067200001000000#Mon'", "id\n2\n22\n", 0);
            assertMixedFilter(nanos, "c IN ('2024-01-01T00:00:00.000999999;2n', '2023')", "id\n2\n21\n22\n", 0);
            // intervals between two microseconds hold no DATE value
            assertMixedFilter(nanos, "c IN '2024-01-01T00:00:00.000999999'", "id\n21\n", 0);
            assertMixedFilter(nanos, "c NOT IN '2024-01-01T00:00:00.000999999'", "id\n1\n2\n3\n4\n22\n23\n", 0);
            assertMixedFilter(nanos, "c IN ('2024-01-01T00:00:00.000999999;1n', '2023')", "id\n21\n", 0);
            // a date variable binds into a DATE branch at the precision it was read at, and stays above any other
            assertMixedFilter(micros, "c NOT IN '$today'", "id\n1\n2\n3\n4\n11\n12\n13\n", 0);
            assertMixedFilter(nanos, "c NOT IN '$today'", "id\n1\n2\n3\n4\n21\n22\n23\n", 1);
            // a DATE comparison reads a text parameter at the precision it spells, so it binds into the DATE branch
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T00:00:00.000999Z");
            assertMixedFilter(micros, "c >= $1", "id\n2\n3\n11\n12\n13\n", 0);
            // a DATE parameter is an instant at every precision
            bindVariableService.clear();
            bindVariableService.setDate(0, 1_704_067_200_001L);
            assertMixedFilter(micros, "c >= $1", "id\n2\n3\n12\n13\n", 0);
            // a call whose factory declares no precision use may read the raw value, so it stays above the set
            assertMixedFilter(micros, "coalesce(NULL, c) = '2024-01-01T00:00:00.001000Z'", "id\n2\n12\n", 1);
            assertMixedFilter(micros, "c = NULL", "id\n4\n", 0);
            assertMixedFilter(micros, "c != NULL", "id\n1\n2\n3\n11\n12\n13\n", 0);
            assertMixedFilter(micros, "c IN (NULL, '2024-01-01T00:00:00.001000Z')", "id\n2\n4\n12\n", 0);
        });
    }

    @Test
    public void testMixedPrecisionFiltersCrossColumnProjectionsAndJoins() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            execute("CREATE TABLE lp_sp_keys (k INT)");
            execute("INSERT INTO lp_sp_keys VALUES (2),(3),(13)");
            final String set = "(SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            final String projected = "SELECT t,id FROM (SELECT id,ts t FROM (SELECT ts,id FROM " + set + ")) WHERE t >= " + nanos(1_001) + " ORDER BY id";
            assertRowsAndIntervalScans(projected, "t\tid\n2024-01-01T00:00:00.000002000Z\t3\n2024-01-01T00:00:00.000001001Z\t13\n", 2);
            assertSqlCursors(projected.replace(set, SetOperationClause.fence(set)), projected);
            // an inner join pushes the conjunct into the set, which rounds it per branch
            for (String shape : new String[]{" u JOIN lp_sp_keys k ON u.id = k.k AND u.ts = ", " u JOIN lp_sp_keys k ON u.id = k.k WHERE u.ts = "}) {
                final String sql = "SELECT u.id FROM " + set + shape + nanos(1_001) + " ORDER BY u.id";
                assertRowsAndIntervalScans(sql, "id\n13\n", 1);
                assertSqlCursors(sql.replace(set, SetOperationClause.fence(set)), sql);
            }
            // an ON condition of one conjunct over the set
            final String crossed = "SELECT count() FROM " + set + " u JOIN lp_sp_keys k ON u.ts >= " + nanos(1_001);
            assertRowsAndIntervalScans(crossed, "count\n6\n", 2);
            assertSqlCursors(crossed.replace(set, SetOperationClause.fence(set)), crossed);
            // an outer join of inputs without a designated timestamp has no timestamp intrinsics to stop
            assertQuery("SELECT k.k a, j.k b FROM lp_sp_keys k LEFT JOIN lp_sp_keys j ON k.k = j.k AND j.k > 2 ORDER BY a")
                    .noLeakCheck()
                    .returns("a\tb\n2\tnull\n3\t3\n13\t13\n");
            // an ON conjunct over the preserved side of an outer join filters no input row
            final String outer = "SELECT u.id, k.k FROM " + set + " u LEFT JOIN lp_sp_keys k ON u.id = k.k AND u.ts > " + nanos(999) + " ORDER BY u.id";
            assertRowsAndIntervalScans(outer, "id\tk\n1\tnull\n2\t2\n3\t3\n11\tnull\n12\tnull\n13\t13\n", 0);
            assertSqlCursors(outer.replace(set, SetOperationClause.fence(set)), outer);
        });
    }

    @Test
    public void testMixedPrecisionGuardedFiltersBindPerBranch() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            execute("CREATE TABLE lp_sp_all AS (SELECT * FROM lp_sp_micro UNION ALL SELECT * FROM lp_sp_nano)");
            execute("CREATE TABLE lp_sp_keys (k INT)");
            execute("INSERT INTO lp_sp_keys VALUES (1),(2),(3),(11),(12),(13),(20)");
            final long first = 1_704_067_200_000_000_000L;
            // the reference reads a table that holds the rows of both branches, so no filter reaches a branch
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (String predicate : new String[]{
                        "u.ts=$1",
                        "u.ts=now()",
                        "u.ts>=$1 AND u.ts<$2",
                        "u.ts>=$1 AND u.ts<=$2",
                        "u.ts>=$1 AND u.ts<=$2 AND u.ts!=$3",
                        "u.ts>=$1 AND u.ts<=$2 AND u.ts!=$3 AND u.ts!=dateadd('s',1,$1) AND u.ts<=dateadd('s',2,$2)",
                        "(u.ts=$1 OR u.ts=$2) AND u.ts>='2024' AND u.ts!=$3",
                }) {
                    final String sql = "SELECT u.id,k FROM # u " + join + " JOIN lp_sp_keys ON u.id=k WHERE " + predicate + " ORDER BY k,u.id";
                    final String actual = sql.replace("#", "(lp_sp_micro UNION ALL lp_sp_nano)");
                    for (long[] binds : new long[][]{
                            {first + 1_000, first + 2_000, first + 1_001},
                            {first + 999, first + 1_001, first + 1_000},
                            {first + 1_001, first + 1_002, first},
                            {Numbers.LONG_NULL, first + 1_001, first + 1_000},
                            {first, Numbers.LONG_NULL, first + 1_000},
                            {first, first + 2_000, Numbers.LONG_NULL},
                            {Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL},
                    }) {
                        bindVariableService.clear();
                        for (int i = 0; i < binds.length; i++) {
                            bindVariableService.setTimestampNano(i, binds[i]);
                        }
                        assertSqlCursors(sql.replace("#", "lp_sp_all"), actual);
                    }
                }
            }
            bindVariableService.clear();
            bindVariableService.setTimestampNano(0, first + 999);
            bindVariableService.setTimestampNano(1, first + 1_001);
            bindVariableService.setTimestampNano(2, first + 1_000);
            // each branch reads its rows through the guarded filter at its own precision
            final String guard = "(null>=$0::timestamp_ns and $1::timestamp_ns>=null and null!=$2::timestamp_ns)";
            assertQuery("SELECT u.id,k FROM (lp_sp_micro UNION ALL lp_sp_nano) u RIGHT JOIN lp_sp_keys ON u.id=k WHERE u.ts>=$1 AND u.ts<=$2 AND u.ts!=$3 ORDER BY k")
                    .noLeakCheck()
                    .withPlanContaining(guard)
                    .withBatchPlanContaining("guarded_filter(null::TIMESTAMP_NS >= $1 AND null::TIMESTAMP_NS <= $2 AND null::TIMESTAMP_NS != $3")
                    .returns("id\tk\n11\t11\n13\t13\n");
        });
    }

    @Test
    public void testMixedPrecisionLatestBranchKeepsItsFilterAboveTheLatestRows() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            execute("CREATE TABLE lp_sp_events (ts TIMESTAMP,id INT,k SYMBOL) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_events VALUES ('2024-01-01T00:00:00.000000Z',31,'A'),('2024-01-01T00:00:00.000001Z',32,'A'),('2024-01-01T00:00:00.000002Z',33,'B')");
            final String set = "(SELECT ts,id FROM lp_sp_events LATEST ON ts PARTITION BY k UNION ALL SELECT ts,id FROM lp_sp_nano)";
            // the latest rows are 32 and 33; a filter beneath LATEST ON would return 31 for 'A'
            assertMixedFilter(set, "ts < " + nanos(999), "id\n", 0);
            assertMixedFilter(set, "ts <= " + nanos(1_000), "id\n11\n12\n32\n", 0);
            assertMixedFilter(set, "ts > " + nanos(1_000), "id\n13\n33\n", 0);
            assertQuery("SELECT * FROM " + set + " WHERE ts > " + nanos(1_000))
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Filter",
                            "Latest By",
                            "filter: ts > 1704067200000001::TIMESTAMP",
                            "Interval Scan",
                            "lp_sp_nano"
                    )
                    .assertsPlanContaining(
                            "Filter filter: 2024-01-01T00:00:00.000001Z<ts",
                            "Interval forward scan on: lp_sp_nano"
                    );
        });
    }

    @Test
    public void testMixedPrecisionLimitsBeforeEpochAndFarFuture() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            execute("CREATE TABLE lp_sp_old (t TIMESTAMP,id INT)");
            // the extreme microseconds whose nanoseconds TIMESTAMP_NS still holds
            execute("""
                    INSERT INTO lp_sp_old VALUES
                        (-9_223_372_036_854_775,1),(-1_000_001,2),(-1,3),(0,4),(NULL,5),(9_223_372_036_854_775,6)
                    """);
            final String set = "(SELECT t c,id FROM lp_sp_old UNION ALL SELECT ts,id FROM lp_sp_nano)";
            final int[] ids = {1, 2, 3, 4, 5, 6, 11, 12, 13};
            final long[] values = {
                    -9_223_372_036_854_775_000L, -1_000_001_000L, -1_000L, 0, Numbers.LONG_NULL, 9_223_372_036_854_775_000L,
                    BASE_NANOS + 999, BASE_NANOS + 1_000, BASE_NANOS + 1_001
            };
            final long[] constants = {
                    Long.MIN_VALUE + 1, -9_223_372_036_854_775_001L, -9_223_372_036_854_775_000L, -9_223_372_036_854_774_999L,
                    -1_000_001_001L, -1_001, -1_000, -999, -1, 0, 1,
                    9_223_372_036_854_774_999L, 9_223_372_036_854_775_000L, 9_223_372_036_854_775_001L, Long.MAX_VALUE
            };
            final String[] operators = {"=", "!=", "<", "<=", ">", ">="};
            for (long c : constants) {
                final String constant = "(" + withUnderscores(c) + ")::TIMESTAMP_NS";
                for (String operator : operators) {
                    final ComparisonOperator comparison = ComparisonOperator.of(operator);
                    Assert.assertNotNull(comparison);
                    assertMixedFilter(set, "c " + operator + ' ' + constant,
                            expectedIds(ids, values, v -> comparison.test(v, c), comparison == ComparisonOperator.NOT_EQUAL), 0);
                }
                assertMixedFilter(set, "c BETWEEN " + constant + " AND (9_223_372_036_854_775_000)::TIMESTAMP_NS",
                        expectedIds(ids, values, v -> Math.min(c, 9_223_372_036_854_775_000L) <= v
                                && v <= Math.max(c, 9_223_372_036_854_775_000L), false), 0);
            }
            // the branch compares a microsecond beyond the nanosecond range in microseconds; only reading the
            // set's column converts it, and fails
            execute("CREATE TABLE lp_sp_far (t TIMESTAMP,id INT)");
            execute("INSERT INTO lp_sp_far VALUES ('3000-01-01',1),('2024-01-01',2)");
            final String far = "(SELECT t c,id FROM lp_sp_far UNION ALL SELECT ts,id FROM lp_sp_nano)";
            assertQuery("SELECT id FROM " + far + " WHERE c < '2200-01-01' ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("id\n2\n11\n12\n13\n");
            assertQuery("SELECT id FROM " + far + " WHERE c > '2200-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("id\n1\n");
            try (RecordCursorFactory factory = select("SELECT c, id FROM " + far + " WHERE c > '2200-01-01'")) {
                assertRowsOnly(factory, "c\tid\n");
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 32503680000000000 [TIMESTAMP -> TIMESTAMP_NS]");
            }
        });
    }

    @Test
    public void testMixedPrecisionNestedSetsRoundAtEachLevel() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            execute("CREATE TABLE lp_sp_micro2 (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro2 VALUES ('2024-01-01T00:00:00.000001Z',21),('2024-01-01T00:00:00.000003Z',22)");
            execute("CREATE TABLE lp_sp_dates (d DATE,id INT)");
            execute("INSERT INTO lp_sp_dates VALUES ('2024-01-01T00:00:00.000Z',31),('2024-01-01T00:00:00.001Z',32)");
            final String micros = "(SELECT ts,id FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_micro2)"
                    + " UNION ALL SELECT ts,id FROM lp_sp_nano)";
            assertMixedFilter(micros, "ts >= " + nanos(1_001), "id\n3\n13\n22\n", 0);
            assertRowsAndIntervalScans("SELECT id FROM " + micros + " WHERE ts >= " + nanos(1_001) + " ORDER BY id", "id\n3\n13\n22\n", 3);
            assertMixedFilter(micros, "ts = " + nanos(1_000), "id\n2\n12\n21\n", 0);
            // nanoseconds round to microseconds and then to milliseconds
            final String dates = "(SELECT ts,id FROM lp_sp_nano UNION ALL SELECT c,id FROM (SELECT d c,id FROM lp_sp_dates"
                    + " UNION ALL SELECT ts,id FROM lp_sp_micro))";
            assertMixedFilter(dates, "ts > " + nanos(999), "id\n2\n3\n12\n13\n32\n", 0);
            assertMixedFilter(dates, "ts <= '2024-01-01T00:00:00.000999999Z'", "id\n1\n2\n3\n11\n12\n13\n31\n", 0);
            // no microsecond holds the instant, so the inner set reads under a false filter
            assertMixedFilter(dates, "ts = '2024-01-01T00:00:00.001000001Z'", "id\n", 1);
            final String chain = "(SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano UNION ALL SELECT ts,id FROM lp_sp_micro2)";
            assertMixedFilter(chain, "ts BETWEEN " + nanos(999) + " AND " + nanos(2_999), "id\n2\n3\n11\n12\n13\n21\n", 0);
            assertMixedFilter("(SELECT ts,id FROM lp_sp_nano INTERSECT SELECT ts,id FROM lp_sp_micro)", "ts >= " + nanos(999), "id\n", 0);
            assertMixedFilter("(SELECT ts,1 id FROM lp_sp_nano INTERSECT SELECT ts,1 FROM lp_sp_micro)", "ts >= " + nanos(999), "id\n1\n", 0);
            assertMixedFilter("(SELECT ts,id FROM lp_sp_micro EXCEPT SELECT ts,id - 10 FROM lp_sp_nano)", "ts <= " + nanos(1_001), "id\n1\n", 0);
        });
    }

    @Test
    public void testMixedPrecisionStatefulAndSubqueryConjunctsStayAbove() throws Exception {
        assertMemoryLeak(() -> {
            createBoundaryRows();
            final String set = "(SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            // rnd_int(0, 1, 0) * 0 is always 0 but is not one value per execution
            final String random = "SELECT id FROM " + set + " WHERE ts > dateadd('s', rnd_int(0, 1, 0) * 0, " + nanos(999) + "::TIMESTAMP_NS) ORDER BY id";
            assertLogicalResidual(random, "id\n2\n3\n12\n13\n", 1);
            assertRowsAndIntervalScans(random, "id\n2\n3\n12\n13\n", 0);
            // the sub-query binds once; the branch of the set's own precision takes a copy, as it did before
            final String subquery = "SELECT id FROM " + set + " WHERE ts > (SELECT min(ts) FROM lp_sp_nano) ORDER BY id";
            assertQuery(subquery).noLeakCheck().sizeMayVary().returns("id\n2\n3\n12\n13\n");
            assertSqlCursors(subquery.replace(set, SetOperationClause.fence(set)), subquery);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(subquery, sqlExecutionContext).getRecordCursorFactory()) {
                    final ObjList<CursorExpression> cursors = new ObjList<>();
                    collectCursors(compiler.getPlanForTesting(), cursors);
                    if (isBatchEngine()) {
                        // BATCH pushes the shared scalar subquery predicate into both set branches and interval scans
                        Assert.assertEquals(5, cursors.size());
                        for (int i = 1, n = cursors.size(); i < n; i++) {
                            Assert.assertSame(cursors.getQuick(0).getSubquery(), cursors.getQuick(i).getSubquery());
                        }
                        Assert.assertTrue(countSetResiduals(compiler.getPlanForTesting()) <= 1);
                    } else {
                        // the residual over the set, the filter of that branch, and the intervals its scan takes from the filter
                        Assert.assertEquals(3, cursors.size());
                        Assert.assertSame(cursors.getQuick(0).getSubquery(), cursors.getQuick(1).getSubquery());
                        Assert.assertSame(cursors.getQuick(0).getSubquery(), cursors.getQuick(2).getSubquery());
                        Assert.assertEquals(1, countSetResiduals(compiler.getPlanForTesting()));
                    }
                    assertRowsOnly(factory, "id\n2\n3\n12\n13\n");
                }
            }
        });
    }

    @Test
    public void testMixedPrecisionTimestampBoundsBindPerBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES (1,5),('2024-01-01T00:00:00.000000Z',1),('2024-01-01T00:00:00.000001Z',2)");
            execute("INSERT INTO lp_sp_nano VALUES (1,6),('2024-01-01T00:00:00.000000001Z',3),('2024-01-01T00:00:00.000001000Z',4)");
            final String set = " FROM (SELECT id,ts FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_nano)";
            final String nano = "'2024-01-01T00:00:00.000000001Z'";
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts=" + nano + " ORDER BY id", "id\n3\n", 1);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts>=" + nano + " ORDER BY id", "id\n2\n3\n4\n", 2);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts!=" + nano + " ORDER BY id", "id\n1\n2\n4\n5\n6\n", 1);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts IN (" + nano + ") ORDER BY id", "id\n3\n", 1);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts BETWEEN " + nano + " AND '2025' ORDER BY id", "id\n2\n3\n4\n", 2);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts=1 ORDER BY id", "id\n6\n", 1);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts>=1 AND ts<" + nano + " AND id>0 ORDER BY id", "id\n1\n5\n6\n", 2);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts=" + nano + " OR id=5 ORDER BY id", "id\n3\n5\n", 0);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts+0L!=" + nano + " ORDER BY id", "id\n1\n2\n4\n5\n6\n", 0);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT id,ts AS t FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_nano) x"
                    + " WHERE x.t=" + nano + " ORDER BY id", "id\n3\n", 1);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT id,ts FROM (SELECT id,ts FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_nano))"
                    + " WHERE ts=" + nano + " ORDER BY id", "id\n3\n", 1);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT id,ts FROM lp_sp_micro UNION ALL (SELECT id,ts FROM lp_sp_nano LIMIT 2))"
                    + " WHERE ts=" + nano + " ORDER BY id", "id\n3\n", 0);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT id,ts FROM lp_sp_micro EXCEPT SELECT id,ts FROM lp_sp_nano)"
                    + " WHERE ts<" + nano + " ORDER BY id", "id\n1\n5\n", 2);
            assertRowsAndIntervalScans("SELECT a.id FROM lp_sp_micro a JOIN (SELECT id,ts FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_nano) b"
                    + " ON a.id=b.id WHERE b.ts=" + nano, "id\n", 1);
            // BATCH pushes right-side ON predicates of LEFT JOIN into the UNION ALL branches (folding micro to Empty Scan and binding nano to 1 Interval Scan).
            assertRowsAndIntervalScans("SELECT a.id,b.id FROM lp_sp_micro a LEFT JOIN (SELECT id,ts FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_nano) b"
                    + " ON a.id=b.id AND b.ts=" + nano + " ORDER BY a.id", "id\tid1\n1\tnull\n2\tnull\n5\tnull\n", 0, 1);
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            // BATCH pushes mixed-precision bind predicates into lp_sp_micro as ts::TIMESTAMP_NS too, yielding 2 Interval Scans.
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts=$1 ORDER BY id", "id\n6\n", 1, 2);
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts>$1 ORDER BY id", "id\n1\n2\n3\n4\n5\n", 1, 2);
            assertRowsAndIntervalScans("SELECT id FROM lp_sp_micro WHERE ts=$1", "id\n5\n", 1);
            assertRowsAndIntervalScans("SELECT id FROM lp_sp_nano WHERE ts!=$1 ORDER BY id", "id\n3\n4\n", 1);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT id,ts FROM lp_sp_micro UNION ALL SELECT id,ts FROM lp_sp_micro) WHERE ts=$1",
                    "id\n5\n5\n", 2);
        });
    }

    @Test
    public void testNanosecondFloorStridesBindPerBranchOnlyWhenExact() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_values (t TIMESTAMP)");
            execute("INSERT INTO lp_sp_values VALUES (-1001),(-1000),(-999),(-1),(0),(1),(999),(1000),(1001),(NULL)");
            assertFloorPrecisionMismatches("n", "");
            assertFloorPrecisionMismatches("1000n", "");
            assertFloorPrecisionMismatches("2000n", "");
            assertFloorPrecisionMismatches("500n", "");
            assertFloorPrecisionMismatches("3n", "-1001\n-1000\n-1\n1\n1000\n1001\n");
            assertFloorPrecisionMismatches("1500n", "-1000\n-1\n1001\n");

            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES (0,1),(1,2),(2,3),(999,4),(1000,5),(1001,6)");
            execute("INSERT INTO lp_sp_nano VALUES (0,11),(1,12),(999,13),(1000,14),(1001,15),(1500,16)");
            execute("CREATE TABLE lp_sp_one (x INT)");
            execute("INSERT INTO lp_sp_one VALUES (1)");
            final String set = "(SELECT ts c,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            assertNanosecondFloorBinding(set, "n", "1970-01-01T00:00:00.000001Z", "2\n14\n", 2, 0);
            assertNanosecondFloorBinding(set, "1000n", "1970-01-01T00:00:00.000001Z", "2\n14\n15\n16\n", 2, 0);
            assertNanosecondFloorBinding(set, "2000n", "1970-01-01T00:00:00.000000Z", "1\n2\n11\n12\n13\n14\n15\n16\n", 2, 0);
            assertNanosecondFloorBinding(set, "500n", "1970-01-01T00:00:00.000001Z", "2\n14\n15\n", 1, 1, 0);
            // BATCH narrows [999ns, 1002ns) and [1500ns, 3000ns) to exact microsecond intervals on lp_sp_micro too, yielding 2 Interval Scans.
            assertNanosecondFloorBinding(set, "3n", "1970-01-01T00:00:00.000000999Z", "2\n13\n14\n15\n", 1, 2, 1);
            assertNanosecondFloorBinding(set, "1500n", "1970-01-01T00:00:00.000001500Z", "3\n16\n", 1, 2, 1);
        });
    }

    @Test
    public void testNullBranchFiltersOverUnifiedType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES ('2024-01-01T00:00:00',1),('2024-01-01T01:00:00',2)");
            final String set = " FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT null,id+2 FROM lp_sp_micro)";
            assertQuery("SELECT id" + set + " WHERE typeOf(ts)='TIMESTAMP' ORDER BY id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n1\n2\n3\n4\n");
            assertQuery("SELECT id" + set + " WHERE ts IS NULL ORDER BY id")
                    .noLeakCheck()
                    .returns("id\n3\n4\n");
            assertRowsAndIntervalScans("SELECT id" + set + " WHERE ts>'2024-01-01T00:30' ORDER BY id", "id\n2\n", 1);
            assertLogicalResidual("SELECT id" + set + " WHERE ts>'2024-01-01T00:30' ORDER BY id", "id\n2\n", 0);
        });
    }

    @Test
    public void testPrecisionAndNullCastsDistributeIntoBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES ('2024-01-01T00:00:00',1),('2024-01-01T01:00:00',2)");
            execute("INSERT INTO lp_sp_nano VALUES ('2024-01-01T00:00:00',3),('2024-01-01T02:00:00',4)");
            final String mixed = "SELECT id FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)"
                    + " WHERE hour(ts)>0 ORDER BY id";
            assertRowsAndIntervalScans(mixed, "id\n2\n4\n", 0);
            assertLogicalResidual(mixed, "id\n2\n4\n", 0);
            final String nulls = " FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT null ts,id FROM lp_sp_nano)"
                    + " WHERE hour(ts)>0 ORDER BY id";
            assertRowsAndIntervalScans("SELECT ts,id" + nulls, "ts\tid\n2024-01-01T01:00:00.000000Z\t2\n", 0);
            assertLogicalResidual("SELECT id" + nulls, "id\n2\n", 0);
            assertRowsAndIntervalScans("SELECT id FROM (SELECT ts,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)"
                    + " WHERE ts>'2024-01-01T00:00:00.000000000Z' ORDER BY id", "id\n2\n4\n", 2);
        });
    }

    @Test
    public void testPrecisionDependentFiltersBindOverUnifiedType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT,d DATE) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO lp_sp_micro VALUES
                        (1,1,'1970-01-01T00:00:00.001Z'),
                        ('2024-01-01T00:00:00.000000Z',2,'2024-01-01T00:00:00.000Z'),
                        ('2024-01-01T00:00:00.000001Z',3,NULL)
                    """);
            execute("INSERT INTO lp_sp_nano VALUES (1,11),('2024-01-01T00:00:00.000000001Z',12),('2024-01-01T00:00:00.000001000Z',13)");
            execute("CREATE TABLE lp_sp_one (x INT)");
            execute("INSERT INTO lp_sp_one VALUES (1)");
            final String precisions = "(SELECT ts c,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)";
            assertPrecisionFilter(precisions, "typeOf({c})='TIMESTAMP'", "");
            assertPrecisionFilter(precisions, "{c}::STRING LIKE '%000Z'", "1\n2\n3\n13\n");
            assertPrecisionFilter(precisions, "{c}=1", "11\n");
            assertPrecisionFilter(precisions, "{c}::LONG=1000", "1\n");
            final String dates = "(SELECT d c,id FROM lp_sp_micro UNION ALL SELECT ts,id+10 FROM lp_sp_micro)";
            assertPrecisionFilter(dates, "typeOf({c})='TIMESTAMP'", "1\n2\n3\n11\n12\n13\n");
            assertPrecisionFilter(dates, "{c}::STRING LIKE '%000Z'", "1\n2\n12\n");
            assertPrecisionFilter(dates, "{c}=1", "11\n");
            assertPrecisionFilter(dates, "{c}::LONG=1000", "1\n");
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE c::LONG=1000 ORDER BY id", "id\n1\n", 1);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE year(c)=2024 AND hour(c)=0 ORDER BY id", "id\n2\n3\n12\n13\n", 0);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE c>1+1 ORDER BY id", "id\n1\n2\n3\n12\n13\n", 1);
            assertRowsAndIntervalScans("SELECT id FROM " + precisions + " WHERE c>dateadd('y',-100,now()) ORDER BY id",
                    "id\n1\n2\n3\n11\n12\n13\n", 2);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE c<'2024-01-01'::TIMESTAMP_NS+1 ORDER BY id", "id\n1\n2\n11\n", 0);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE timestamp_floor('h',c)='2024-01-01' ORDER BY id", "id\n2\n3\n12\n13\n", 0);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE dateadd('h',1,c)>'2024-01-01T00:30' ORDER BY id", "id\n2\n3\n12\n13\n", 0);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE extract(hour FROM c)=0 ORDER BY id", "id\n1\n2\n3\n11\n12\n13\n", 0);
            assertPrecisionFilter(precisions, "dateadd('n',1,{c})='2024-01-01T00:00:00.000000001Z'", "2\n");
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE dateadd('n',1,c)='2024-01-01T00:00:00.000000001Z' ORDER BY id", "id\n2\n", 1);
            assertPrecisionFilter(precisions, "timestamp_floor('3n',{c})='1970-01-01T00:00:00.000000999Z'::TIMESTAMP_NS", "1\n");
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE timestamp_floor('3n',c)='1970-01-01T00:00:00.000000999Z'::TIMESTAMP_NS ORDER BY id",
                    "id\n1\n", 1);
            assertPrecisionFilter(precisions, "timestamp_floor('3U',{c})='1970-01-01T00:00:00.000000Z'", "1\n11\n");
            assertPrecisionFilter(precisions, "timestamp_ceil('n',{c})='1970-01-01T00:00:00.000001Z'", "1\n");
            assertPrecisionFilter(precisions, "timestamp_ceil('U',{c})='2024-01-01T00:00:00.000001Z'", "2\n12\n");
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE timestamp_ceil('U',c)='2024-01-01T00:00:00.000002000Z'::TIMESTAMP_NS ORDER BY id",
                    "id\n3\n13\n", 1);
            assertLogicalResidual("SELECT id FROM " + precisions + " WHERE timestamp_ceil('T',c)='2024-01-01T00:00:00.001Z' ORDER BY id",
                    "id\n2\n3\n12\n13\n", 0);
            assertPrecisionFilter(precisions, "date_trunc('nanosecond',{c})='1970-01-01T00:00:00.000001Z'", "1\n");
            assertPrecisionFilter(precisions, "to_utc({c},'Europe/Berlin')='1969-12-31T23:00:00.000001Z'", "1\n");
            assertPrecisionFilter(precisions, "to_timezone({c},'Europe/Berlin')='1970-01-01T01:00:00.000001Z'", "1\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T00:00:00.000000001Z");
            assertRowsAndIntervalScans("SELECT id FROM " + precisions + " WHERE c>=$1 ORDER BY id", "id\n3\n12\n13\n", 2);
            assertLogicalResidual("SELECT id FROM " + dates + " WHERE c>=$1 ORDER BY id", "id\n13\n", 0);
            assertPrecisionFilter(dates, "{c}>=$1", "13\n");
        });
    }

    @Test
    public void testRetainedBranchPredicatesSurviveCompilerReuseAndParameterRebind() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setTimestamp(0, 1_704_153_600_000_000L);
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("SELECT id FROM (SELECT ta ts,id FROM lp_sp_a UNION ALL SELECT tb ts,id FROM lp_sp_b)"
                            + " WHERE ts>=$1 AND hour(ts)=0 ORDER BY id", sqlExecutionContext).getRecordCursorFactory();
                    assertRowsOnly(retained, "id\n2\n2\n2\n3\n3\n4\n4\n5\n");
                    try (RecordCursorFactory ignored = compiler.compile("SELECT id FROM lp_sp_a WHERE id>1", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(ignored);
                    }
                    compiler.clear();
                }
                bindVariableService.setTimestamp(0, 1_704_240_000_000_000L);
                assertRowsOnly(retained, "id\n3\n3\n4\n4\n5\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testRuntimeTextBindsAgainOverEachBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_dates (d DATE,id INT)");
            execute("INSERT INTO lp_sp_dates VALUES ('2024-01-01T00:00:00.000Z',1),('2024-01-01T00:00:00.001Z',2),('2024-01-01T00:00:00.002Z',3),(NULL,4)");
            execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_micro VALUES ('2024-01-01T00:00:00.000999Z',11),('2024-01-01T00:00:00.001000Z',12),('2024-01-01T00:00:00.001001Z',13)");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_nano VALUES ('2024-01-01T00:00:00.000999999Z',21),('2024-01-01T00:00:00.001000000Z',22),('2024-01-01T00:00:00.001000001Z',23)");
            final String[] sets = {
                    "(SELECT d c,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_micro)",
                    "(SELECT d c,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_nano)",
                    "(SELECT ts c,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)",
                    "(SELECT ts c,id FROM lp_sp_micro UNION ALL SELECT d,id FROM lp_sp_dates UNION ALL SELECT ts,id FROM lp_sp_nano)",
                    "(SELECT ts::DATE c,id FROM lp_sp_micro UNION ALL SELECT ts,id FROM lp_sp_nano)"
            };
            final int[][] ids = {
                    {1, 2, 3, 4, 11, 12, 13}, {1, 2, 3, 4, 21, 22, 23}, {11, 12, 13, 21, 22, 23}, {1, 2, 3, 4, 11, 12, 13, 21, 22, 23},
                    {11, 12, 13, 21, 22, 23}
            };
            // the instants each set returns, in nanoseconds after 2024-01-01, ordered by id
            final long[][] values = {
                    {0, 1_000_000, 2_000_000, Numbers.LONG_NULL, 999_000, 1_000_000, 1_001_000},
                    {0, 1_000_000, 2_000_000, Numbers.LONG_NULL, 999_999, 1_000_000, 1_000_001},
                    {999_000, 1_000_000, 1_001_000, 999_999, 1_000_000, 1_000_001},
                    {0, 1_000_000, 2_000_000, Numbers.LONG_NULL, 999_000, 1_000_000, 1_001_000, 999_999, 1_000_000, 1_000_001},
                    {0, 1_000_000, 1_000_000, 999_999, 1_000_000, 1_000_001}
            };
            // the column type of the set, which reads the text in every branch as the filter above the set reads it
            final String[] setTypes = {"TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP_NS", "TIMESTAMP_NS", "TIMESTAMP_NS"};
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (int i = 0; i < sets.length; i++) {
                        // text at a millisecond, at a microsecond off it, between microseconds, and NULL text
                        for (long c : new long[]{1_000_000, 999_000, 1_001_000, 999_999, 1_000_001, 999_500, Numbers.LONG_NULL}) {
                            assertModelBinds(sets[i], ids[i], values[i], c, 2_000_000, false);
                        }
                        // runtime-constant text finer than every branch, and NULL
                        for (long c : new long[]{999_999, Numbers.LONG_NULL}) {
                            assertModelBinds(sets[i], ids[i], values[i], c, 2_000_000, true);
                        }
                        assertInvalidTextFails(sets[i], setTypes[i]);
                        // the epoch number of 2024-01-01 in the unit of the set's type, and a PostgreSQL date with a
                        // zone name, read in every branch as the set's type reads them
                        final String epoch = setTypes[i].equals("TIMESTAMP") ? "1704067200000000" : "1704067200000000000";
                        for (String text : new String[]{epoch, "2024-01-01 UTC"}) {
                            assertModelBinds(sets[i], ids[i], values[i], 0, text, 2_000_000, false);
                        }
                    }
                }
                // the filter binds into the DATE branch over the text the set's type reads, where the JIT compiles no
                // comparison with converted text, so the branch filters in Java; under a TIMESTAMP_NS set the branch
                // compares its DATE at that precision
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                bindVariableService.clear();
                bindVariableService.setStr(0, "2024-01-01T00:00:00.000999500Z");
                assertQuery("SELECT * FROM " + sets[0] + " WHERE c >= $1")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------------------
                                | Id | Operation        | Table       | Workers |
                                -------------------------------------------------
                                |  0 | Union All        |             |       1 |
                                |  1 | ├─Projection     |             |       1 |
                                |  2 | │ └─Projection   |             |       1 |
                                |* 3 | │   └─Table Scan | lp_sp_dates |       1 |
                                |* 4 | └─Interval Scan  | lp_sp_micro |       1 |
                                -------------------------------------------------
                                
                                  1 - columns: [c::TIMESTAMP, id]
                                  2 - columns: [d AS c, id]
                                  3 - filter: d >= timestamp_text_ceil($1, TIMESTAMP)
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP)
                                """)
                        .assertsPlan("""
                                Union All
                                    SelectedRecord
                                        Async Filter workers: 1
                                          filter: d>=$0::string
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_sp_dates
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: lp_sp_micro
                                          intervals: [("2024-01-01T00:00:00.001000Z","MAX")]
                                """);
                assertQuery("SELECT * FROM " + sets[3] + " WHERE c >= $1")
                        .noLeakCheck()
                        .withBatchPlan("""
                                ------------------------------------------------------
                                | Id | Operation             | Table       | Workers |
                                ------------------------------------------------------
                                |  0 | Union All             |             |       1 |
                                |  1 | ├─Projection          |             |       1 |
                                |  2 | │ └─Union All         |             |       1 |
                                |  3 | │   ├─Projection      |             |       1 |
                                |* 4 | │   │ └─Interval Scan | lp_sp_micro |       1 |
                                |  5 | │   └─Projection      |             |       1 |
                                |* 6 | │     └─Table Scan    | lp_sp_dates |       1 |
                                |* 7 | └─Interval Scan       | lp_sp_nano  |       1 |
                                ------------------------------------------------------
                                
                                  1 - columns: [c::TIMESTAMP_NS, id]
                                  3 - columns: [ts AS c, id]
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP_NS)
                                  5 - columns: [d::TIMESTAMP, id]
                                  6 - filter: d >= timestamp_text_ceil($1, TIMESTAMP_NS)
                                  7 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP_NS)
                                """)
                        .assertsPlan("""
                                Union All
                                    Union All
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: lp_sp_micro
                                                  intervals: [("2024-01-01T00:00:00.001000Z","MAX")]
                                        Async Filter workers: 1
                                          filter: d::timestamp_ns>=$0::string
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_sp_dates
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: lp_sp_nano
                                          intervals: [("2024-01-01T00:00:00.000999500Z","MAX")]
                                """);
                // a DATE the branch computes from its designated timestamp filters above the computation, so the
                // branch scans every frame
                assertQuery("SELECT * FROM " + sets[4] + " WHERE c >= $1")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------------------
                                | Id | Operation        | Table       | Workers |
                                -------------------------------------------------
                                |  0 | Union All        |             |       1 |
                                |  1 | ├─Projection     |             |       1 |
                                |  2 | │ └─Projection   |             |       1 |
                                |* 3 | │   └─Table Scan | lp_sp_micro |       1 |
                                |* 4 | └─Interval Scan  | lp_sp_nano  |       1 |
                                -------------------------------------------------
                                
                                  1 - columns: [c::TIMESTAMP_NS, id]
                                  2 - columns: [ts::DATE AS c, id]
                                  3 - filter: ts::DATE >= timestamp_text_ceil($1, TIMESTAMP_NS)
                                  4 - intervals: ts >= timestamp_text_ceil($1, TIMESTAMP_NS)
                                """)
                        .assertsPlan("""
                                Union All
                                    Filter filter: c::timestamp_ns>=$0::string
                                        VirtualRecord
                                          functions: [ts::date,id]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_sp_micro
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: lp_sp_nano
                                          intervals: [("2024-01-01T00:00:00.000999500Z","MAX")]
                                """);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testRuntimeTextPrunesParquetRowGroupsOfDateBranch() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_parquet (d DATE,id INT,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // a row a millisecond from 2024-01-01 in ten row groups of 100 rows, and a later partition, which stays native
            execute("INSERT INTO lp_sp_parquet SELECT t::DATE, x::INT + 99, t FROM (SELECT timestamp_sequence('2024-01-01', 1_000) t, x FROM long_sequence(1_000))");
            execute("INSERT INTO lp_sp_parquet VALUES (NULL, 1_100, '2024-01-02')");
            execute("ALTER TABLE lp_sp_parquet CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
            execute("INSERT INTO lp_sp_nano VALUES ('2024-01-01T00:00:00.199499999Z',21),('2024-01-01T00:00:00.199500000Z',22),('2024-01-01T00:00:00.199500001Z',23)");
            final String set = "(SELECT d c,id FROM lp_sp_parquet UNION ALL SELECT ts,id FROM lp_sp_nano)";
            // the instants the set returns, in nanoseconds after 2024-01-01, ordered by id
            final int[] ids = new int[1_004];
            final long[] values = new long[1_004];
            for (int i = 0; i < 3; i++) {
                ids[i] = 21 + i;
                values[i] = 199_499_999 + i;
            }
            for (int i = 0; i < 1_000; i++) {
                ids[3 + i] = 100 + i;
                values[3 + i] = i * 1_000_000L;
            }
            ids[1_003] = 1_100;
            values[1_003] = Numbers.LONG_NULL;
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    // text between the last row of a row group and the first of the next, finer than the DATE column,
                    // at the first row of a row group, and a nanosecond before it
                    for (long c : new long[]{199_500_000, 200_000_000, 199_999_999}) {
                        assertModelBinds(set, ids, values, c, 500_000_000, false);
                    }
                    assertModelBinds(set, ids, values, 199_500_000, 500_000_000, true);
                    // the DATE branch reads the bound at the millisecond the comparison takes, so the pruner drops
                    // every row group whose rows the filter drops
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2024-01-01T00:00:00.199500Z");
                    assertRowGroupsSkipped("SELECT id FROM " + set + " WHERE c >= $1 ORDER BY id",
                            expectedIds(ids, values, v -> v >= 199_500_000, false), 2);
                    assertRowGroupsSkipped("SELECT id FROM " + set + " WHERE c < $1 ORDER BY id",
                            expectedIds(ids, values, v -> v < 199_500_000, false), 8);
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testSharedDefinitionsKeepConsumerPredicatesIndependent() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndIntervalScans("WITH q AS (SELECT ta ts,id FROM lp_sp_a UNION ALL SELECT tb ts,id FROM lp_sp_b)"
                            + " SELECT * FROM (SELECT id FROM q WHERE ts='2024-01-02T00:00:00.000000Z'"
                            + " UNION ALL SELECT id FROM q WHERE ts='2024-01-04T00:00:00.000000Z') ORDER BY id",
                    "id\n2\n2\n2\n5\n", 4);
        });
    }

    @Test
    public void testStatefulFiltersStayAboveMixedPrecisionSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_rollup (ts TIMESTAMP_NS,a INT,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lp_sp_plain (ts TIMESTAMP,a INT,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_sp_rollup VALUES ('2024-01-01',1,3)");
            execute("INSERT INTO lp_sp_plain VALUES ('2024-01-01',1,3)");
            final String[] producers = {
                    "SELECT ts,a,SUM(v) s FROM lp_sp_rollup GROUP BY ROLLUP(ts,a)",
                    "SELECT ts,a,SUM(v) s FROM lp_sp_rollup GROUP BY GROUPING SETS ((ts,a),(ts),())",
                    "SELECT ts,a,v FROM lp_sp_rollup"
            };
            final String[] stableCounts = {"4", "4", "2"};
            for (int i = 0; i < producers.length; i++) {
                final String set = " FROM (" + producers[i] + " UNION ALL SELECT ts,a,v FROM lp_sp_plain)";
                // every row of the set reads hour 0, and only the sequence's first value is 0
                assertQuery("SELECT count()" + set + " WHERE coalesce(hour(ts),0)=timestamp_sequence(0,1)::LONG")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                assertQuery("SELECT count()" + set + " WHERE coalesce(hour(ts),0)=0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + stableCounts[i] + "\n");
            }
            // both rows of the set join the single plain row; a WHERE or an ON conjunct over the set alone reaches
            // the join binder, which must keep a sequence to one instance as well
            final String join = " FROM (SELECT ts,a,v FROM lp_sp_rollup UNION ALL SELECT ts,a,v FROM lp_sp_plain) s"
                    + " JOIN lp_sp_plain p ON s.a = p.a";
            for (String conjunct : new String[]{" WHERE ", " AND "}) {
                assertQuery("SELECT count()" + join + conjunct + "coalesce(hour(s.ts),0)=timestamp_sequence(0,1)::LONG")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                assertQuery("SELECT count()" + join + conjunct + "coalesce(hour(s.ts),0)=0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2\n");
            }
        });
    }

    @Test
    public void testTextAndTimestampFiltersBindOverUnifiedType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_sp_ts (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_sp_ts VALUES ('2024-01-01T03:00:00'),('2024-01-02T02:00:00')");
            execute("CREATE TABLE lp_sp_text (sym SYMBOL,s STRING,v VARCHAR,u UUID,ip IPv4)");
            execute("""
                    INSERT INTO lp_sp_text VALUES
                        ('1q','1q','1q','10000000-0000-0000-0000-000000000000','1.1.1.1'),
                        ('q','q','q','f0000000-0000-0000-0000-000000000000','9.9.9.9')
                    """);
            execute("CREATE TABLE lp_sp_one (x INT)");
            execute("INSERT INTO lp_sp_one VALUES (1)");
            final ObjList<String> columns = new ObjList<>("sym", "s", "v", "u", "ip");
            final ObjList<String> lows = new ObjList<>("1q", "1q", "1q", "10000000-0000-0000-0000-000000000000", "1.1.1.1");
            final ObjList<String> highs = new ObjList<>("q", "q", "q", "f0000000-0000-0000-0000-000000000000", "9.9.9.9");
            for (int i = 0, n = columns.size(); i < n; i++) {
                final String column = columns.getQuick(i);
                final String high = highs.getQuick(i);
                final String in = " IN ('2024-01-02T02','" + high + "')";
                for (int order = 0; order < 2; order++) {
                    final String set = order == 0
                            ? "(SELECT " + column + " c FROM lp_sp_text UNION ALL SELECT ts FROM lp_sp_ts)"
                            : "(SELECT ts c FROM lp_sp_ts UNION ALL SELECT " + column + " FROM lp_sp_text)";
                    assertQuery("SELECT c, c>'2024-01-02T02' gt, c='2024-01-02T02' eq, c" + in + " inl, c LIKE '2024-01-02%' lk FROM "
                            + set + " ORDER BY c")
                            .noLeakCheck()
                            .expectSize()
                            .returns("c\tgt\teq\tinl\tlk\n"
                                    + lows.getQuick(i) + "\tfalse\tfalse\tfalse\tfalse\n"
                                    + "2024-01-01T03:00:00.000000Z\tfalse\tfalse\tfalse\tfalse\n"
                                    + "2024-01-02T02:00:00.000000Z\ttrue\tfalse\tfalse\ttrue\n"
                                    + high + "\ttrue\tfalse\ttrue\tfalse\n");
                    assertUnifiedFilter(set, ">'2024-01-02T02'", "2024-01-02T02:00:00.000000Z\n" + high + "\n");
                    assertUnifiedFilter(set, "='2024-01-02T02'", "");
                    assertUnifiedFilter(set, in, high + "\n");
                    assertUnifiedFilter(set, " LIKE '2024-01-02%'", "2024-01-02T02:00:00.000000Z\n");
                }
            }
        });
    }

    private static void collectCursors(LogicalPlan plan, ObjList<CursorExpression> sink) {
        plan.visitReads(new PlanExpressionVisitor() {
            @Override
            public int visitColumnId(int columnId, int position) {
                return columnId;
            }

            @Override
            public BoundExpression visitExpression(BoundExpression expression) {
                expression.walk(node -> {
                    if (node instanceof CursorExpression cursor) {
                        sink.add(cursor);
                    }
                    return TreeWalk.CONTINUE;
                });
                return expression;
            }
        });
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectCursors(plan.inputAt(i), sink);
        }
    }

    private static int countSetResiduals(LogicalPlan plan) {
        int count = plan instanceof FilterPlan filter && filter.getChild() instanceof SetOperationPlan ? 1 : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            count += countSetResiduals(plan.inputAt(i));
        }
        return count;
    }

    // The ids, in their order, whose value the predicate keeps, or whose value is NULL when isNullKept.
    private static String expectedIds(int[] ids, long[] values, LongPredicate predicate, boolean isNullKept) {
        final StringBuilder expected = new StringBuilder("id\n");
        for (int i = 0; i < ids.length; i++) {
            if (values[i] == Numbers.LONG_NULL ? isNullKept : predicate.test(values[i])) {
                expected.append(ids[i]).append('\n');
            }
        }
        return expected.toString();
    }

    // The nanosecond literal of 2024-01-01 plus the offset, which is under a second.
    private static String nanos(long offset) {
        return String.format("'2024-01-01T00:00:00.%09dZ'", offset);
    }

    private static String withUnderscores(long value) {
        final String digits = value < 0 ? Long.toString(value).substring(1) : Long.toString(value);
        final StringBuilder text = new StringBuilder(value < 0 ? "-" : "");
        for (int i = 0; i < digits.length(); i++) {
            if (i > 0 && (digits.length() - i) % 3 == 0) {
                text.append('_');
            }
            text.append(digits.charAt(i));
        }
        return text.toString();
    }

    private void assertFloorPrecisionMismatches(String stride, String expected) throws Exception {
        assertQuery("SELECT t::LONG v FROM lp_sp_values WHERE timestamp_floor('" + stride + "',t)!=timestamp_floor('" + stride + "',t::TIMESTAMP_NS) ORDER BY v")
                .noLeakCheck()
                .returns("v\n" + expected);
    }

    @Test
    public void testSetOperationLoweringSymbolRestorationAndDistinctSafety() throws Exception {
        assertMemoryLeak(() -> {
            // C3: (t1_sym UNION t2_sym) UNION ALL t3_str restores SYMBOL on inner UNION and must re-record casts on outer UNION ALL
            execute("CREATE TABLE t1_sym (s SYMBOL)");
            execute("CREATE TABLE t2_sym (s SYMBOL)");
            execute("CREATE TABLE t3_str (s STRING)");
            execute("CREATE TABLE t3_var (s VARCHAR)");
            execute("CREATE TABLE t3_int (s INT)");
            execute("INSERT INTO t1_sym VALUES ('a'), ('b'), ('a'), (NULL)");
            execute("INSERT INTO t2_sym VALUES ('b'), ('c'), (NULL)");
            execute("INSERT INTO t3_str VALUES ('c'), ('d'), (NULL)");
            execute("INSERT INTO t3_var VALUES ('c'), ('e')");
            execute("INSERT INTO t3_int VALUES (1), (2)");

            assertQuery("SELECT s FROM t1_sym UNION SELECT s FROM t2_sym UNION ALL SELECT s FROM t3_str ORDER BY s")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            s
                            
                            
                            a
                            b
                            c
                            c
                            d
                            """);
            assertQuery("SELECT s FROM t1_sym UNION SELECT s FROM t2_sym UNION ALL SELECT s FROM t3_var ORDER BY s")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            s
                            
                            a
                            b
                            c
                            c
                            e
                            """);
            assertQuery("SELECT s FROM t1_sym UNION SELECT s FROM t2_sym UNION ALL SELECT s FROM t3_int ORDER BY s")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            s
                            
                            1
                            2
                            a
                            b
                            c
                            """);
            assertQuery("SELECT s FROM ((SELECT s FROM t1_sym UNION SELECT s FROM t2_sym) UNION ALL (SELECT s FROM t1_sym UNION SELECT s FROM t2_sym)) UNION ALL SELECT s FROM t3_str ORDER BY s")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            s
                            
                            
                            
                            a
                            a
                            b
                            b
                            c
                            c
                            c
                            d
                            """);

            // H1a: intra-projection alias inside DISTINCT must not crash with Index -1
            execute("CREATE TABLE t_alias (x LONG)");
            execute("INSERT INTO t_alias VALUES (1), (1), (2), (3), (2)");
            assertQuery("SELECT DISTINCT c FROM (SELECT a + 1 AS b, b AS c FROM (SELECT x AS a FROM t_alias)) ORDER BY c")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            c
                            2
                            3
                            4
                            """);
            assertQuery("SELECT DISTINCT c FROM (SELECT k, k + 1 AS b, b AS c FROM (SELECT x AS k FROM t_alias GROUP BY x)) ORDER BY c")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            c
                            2
                            3
                            4
                            """);
            assertQuery("SELECT DISTINCT c FROM (SELECT k, k AS b, b AS c FROM (SELECT x AS k FROM t_alias GROUP BY x)) ORDER BY c")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            c
                            1
                            2
                            3
                            """);

            // H1b: lossy cast over a grouping key must NOT drop DISTINCT
            execute("CREATE TABLE t_lossy (k LONG)");
            execute("INSERT INTO t_lossy VALUES (1), (65537), (16777216), (16777217), (NULL)");
            assertQuery("SELECT DISTINCT CAST(k AS FLOAT) f FROM (SELECT k FROM t_lossy GROUP BY k) ORDER BY f")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            f
                            null
                            1.0
                            65537.0
                            1.6777216E7
                            """);
            // In QuestDB's PG cast syntax, k::FLOAT casts to DOUBLE (53-bit significand: 2^53 and 2^53+1 collide)
            execute("CREATE TABLE t_lossy_dbl (k LONG)");
            execute("INSERT INTO t_lossy_dbl VALUES (1), (9007199254740992), (9007199254740993), (NULL)");
            assertQuery("SELECT DISTINCT k::FLOAT d FROM (SELECT k FROM t_lossy_dbl GROUP BY k) ORDER BY d")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            d
                            null
                            1.0
                            9.007199254740992E15
                            """);
            assertQuery("SELECT DISTINCT k::SHORT s FROM (SELECT k FROM t_lossy GROUP BY k) ORDER BY s")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            s
                            0
                            1
                            """);
        });
    }

    private void assertLogicalResidual(String sql, String expected, int expectedResiduals) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                // BATCH pushes additional set predicates into branches, eliminating legacy residual filters
                if (isBatchEngine()) {
                    Assert.assertTrue(
                            "BATCH must not keep more set residuals than legacy",
                            countSetResiduals(compiler.getPlanForTesting()) <= expectedResiduals
                    );
                } else {
                    Assert.assertEquals(expectedResiduals, countSetResiduals(compiler.getPlanForTesting()));
                }
                assertRowsOnly(factory, expected);
            }
        }
    }

    private void assertMixedFilter(String set, String predicate, String expected, int residuals) throws Exception {
        final String sql = "SELECT id FROM " + set + " WHERE " + predicate + " ORDER BY id";
        assertQuery(sql).noLeakCheck().sizeMayVary().returns(expected);
        assertSqlCursors("SELECT id FROM " + SetOperationClause.fence(set) + " WHERE " + predicate + " ORDER BY id", sql);
        assertLogicalResidual(sql, expected, residuals);
    }

    /**
     * Every operator against the constant {@code c}, nanoseconds after 2024-01-01, matched against the same
     * comparison of the instants the set returns, {@code values} in nanoseconds; {@code other} is a second IN element,
     * {@code lo} and {@code hi} the other BETWEEN bounds, which BETWEEN takes in either order. A NULL value fails every comparison and passes its negation.
     */
    private void assertModelFilters(String set, String column, int[] ids, long[] values, long c, long other, long lo, long hi) throws Exception {
        final String constant = nanos(c);
        assertMixedFilter(set, column + " = " + constant, expectedIds(ids, values, v -> v == c, false), 0);
        assertMixedFilter(set, column + " != " + constant, expectedIds(ids, values, v -> v != c, true), 0);
        assertMixedFilter(set, column + " < " + constant, expectedIds(ids, values, v -> v < c, false), 0);
        assertMixedFilter(set, column + " <= " + constant, expectedIds(ids, values, v -> v <= c, false), 0);
        assertMixedFilter(set, column + " > " + constant, expectedIds(ids, values, v -> v > c, false), 0);
        assertMixedFilter(set, column + " >= " + constant, expectedIds(ids, values, v -> v >= c, false), 0);
        assertMixedFilter(set, constant + " < " + column, expectedIds(ids, values, v -> v > c, false), 0);
        assertMixedFilter(set, column + " IN (" + constant + ", " + nanos(other) + ')',
                expectedIds(ids, values, v -> v == c || v == other, false), 0);
        assertMixedFilter(set, column + " NOT IN (" + constant + ", " + nanos(other) + ')',
                expectedIds(ids, values, v -> v != c && v != other, true), 0);
        assertMixedFilter(set, column + " BETWEEN " + constant + " AND " + nanos(hi),
                expectedIds(ids, values, v -> Math.min(c, hi) <= v && v <= Math.max(c, hi), false), 0);
        assertMixedFilter(set, column + " BETWEEN " + nanos(lo) + " AND " + constant,
                expectedIds(ids, values, v -> Math.min(lo, c) <= v && v <= Math.max(lo, c), false), 0);
        assertMixedFilter(set, column + " NOT BETWEEN " + constant + " AND " + nanos(hi),
                expectedIds(ids, values, v -> v < Math.min(c, hi) || Math.max(c, hi) < v, true), 0);
    }

    /**
     * Text that spells no instant fails where the first branch of the set reads it, at the text, as the filter above the
     * set fails: a comparison reads the text by the rule of the set's type, which it names, in every branch, and an IN
     * list over runtime text stays above a branch of another type, so it reads the text at the set's type too.
     */
    private void assertInvalidTextFails(String set, String setType) throws Exception {
        final String[] predicates = {"c >= $1", "c = $1", "NOT c < $1", "c BETWEEN $2 AND $1", "c IN ($2, $1)"};
        final String[] textTypes = {"STRING", "VARCHAR"};
        for (String text : new String[]{"no instant", "2024-01-01 Mars/Olympus"}) {
            for (String textType : textTypes) {
                bindVariableService.clear();
                if (textType.equals("STRING")) {
                    bindVariableService.setStr(0, text);
                    bindVariableService.setStr(1, "2024-01-01T00:00:00.000Z");
                } else {
                    bindVariableService.setVarchar(0, new Utf8String(text));
                    bindVariableService.setVarchar(1, new Utf8String("2024-01-01T00:00:00.000Z"));
                }
                for (String predicate : predicates) {
                    final String sql = "SELECT id FROM " + set + " WHERE " + predicate + " ORDER BY id";
                    final String fenced = "SELECT id FROM (SELECT * FROM " + set + " LIMIT 100) WHERE " + predicate + " ORDER BY id";
                    final String message = "inconvertible value: `" + text + "` [" + textType + " -> " + setType + ']';
                    assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), message);
                    assertExceptionNoLeakCheck(fenced, fenced.indexOf("$1"), message);
                }
            }
        }
    }

    /**
     * Every operator against text {@code $1} gives, which spells {@code c} nanoseconds after 2024-01-01, or is NULL for
     * {@link Numbers#LONG_NULL}, as a STRING and a VARCHAR parameter, or, when {@code isFormatted}, as runtime-constant
     * text that {@code to_str} formats from a TIMESTAMP_NS parameter, matched against the same comparison of the
     * instants the set returns, {@code values} in nanoseconds, and against the set filtered above a fence; {@code $2}
     * gives {@code other}, the other BETWEEN bound, which BETWEEN takes in either order, and IN element. Text alone
     * after IN spells the interval of the one nanosecond it spells. NULL equals NULL, so it is also at most and at least
     * NULL, but it is neither less nor greater than any value, nor between any bounds.
     */
    private void assertModelBinds(String set, int[] ids, long[] values, long c, long other, boolean isFormatted) throws Exception {
        assertModelBinds(set, ids, values, c, c == Numbers.LONG_NULL ? null : nanos(c).substring(1, 31), other, isFormatted);
    }

    /**
     * {@link #assertModelBinds(String, int[], long[], long, long, boolean)} for {@code text} that spells the instant
     * {@code c}, which an IN reads as a comparison does, alone after IN too.
     */
    private void assertModelBinds(String set, int[] ids, long[] values, long c, String text, long other, boolean isFormatted) throws Exception {
        final String[] predicates = {
                "c = $1", "c != $1", "c < $1", "c <= $1", "c > $1", "c >= $1", "$1 < c", "NOT c < $1",
                "c BETWEEN $1 AND $2", "c BETWEEN $2 AND $1", "c NOT BETWEEN $1 AND $2", "c IN ($1, $2)", "c NOT IN ($2, $1)", "c IN $1"
        };
        final long nul = Numbers.LONG_NULL;
        final LongPredicate isLess = v -> v != nul && c != nul && v < c;
        final LongPredicate isGreater = v -> v != nul && c != nul && v > c;
        final LongPredicate isBetween = v -> v != nul && c != nul && Math.min(c, other) <= v && v <= Math.max(c, other);
        final LongPredicate[] models = {
                v -> v == c,
                v -> v != c,
                isLess,
                v -> v == c || isLess.test(v),
                isGreater,
                v -> v == c || isGreater.test(v),
                isGreater,
                isLess.negate(),
                isBetween,
                isBetween,
                isBetween.negate(),
                v -> v == c || v == other,
                v -> v != c && v != other,
                v -> v == c
        };
        final String otherText = nanos(other).substring(1, 31);
        final String format = ", 'yyyy-MM-ddTHH:mm:ss.SSSUUUNNN')";
        for (int form = 0, n = isFormatted ? 1 : 2; form < n; form++) {
            bindVariableService.clear();
            if (isFormatted) {
                bindVariableService.setTimestampNano(0, c == nul ? nul : BASE_NANOS + c);
                bindVariableService.setTimestampNano(1, BASE_NANOS + other);
            } else if (form == 0) {
                bindVariableService.setStr(0, text);
                bindVariableService.setStr(1, otherText);
            } else {
                bindVariableService.setVarchar(0, text == null ? null : new Utf8String(text));
                bindVariableService.setVarchar(1, new Utf8String(otherText));
            }
            for (int i = 0; i < predicates.length; i++) {
                final String predicate = isFormatted
                        ? predicates[i].replace("$1", "to_str($1" + format).replace("$2", "to_str($2" + format)
                        : predicates[i];
                final String sql = "SELECT id FROM " + set + " WHERE " + predicate + " ORDER BY id";
                assertQuery(sql).noLeakCheck().sizeMayVary().returns(expectedIds(ids, values, models[i], models[i].test(nul)));
                assertSqlCursors("SELECT id FROM " + SetOperationClause.fence(set) + " WHERE " + predicate + " ORDER BY id", sql);
            }
        }
    }

    private void assertNanosecondFloorBinding(String set, String stride, String floor, String expected, int intervalScans, int residuals) throws Exception {
        assertNanosecondFloorBinding(set, stride, floor, expected, intervalScans, intervalScans, residuals);
    }

    private void assertNanosecondFloorBinding(String set, String stride, String floor, String expected, int legacyIntervalScans, int batchIntervalScans, int residuals) throws Exception {
        final String predicate = "timestamp_floor('" + stride + "',{c})='" + floor + "'";
        assertPrecisionFilter(set, predicate, expected);
        final String sql = "SELECT id FROM " + set + " WHERE " + predicate.replace("{c}", "c") + " ORDER BY id";
        assertRowsAndIntervalScans(sql, "id\n" + expected, legacyIntervalScans, batchIntervalScans);
        assertLogicalResidual(sql, "id\n" + expected, residuals);
    }

    private void assertPrecisionFilter(String set, String predicate, String expected) throws Exception {
        final String rows = "id\n" + expected;
        assertQuery("SELECT id FROM " + set + " WHERE " + predicate.replace("{c}", "c") + " ORDER BY id")
                .noLeakCheck()
                .sizeMayVary()
                .returns(rows);
        assertQuery("SELECT u.id FROM " + set + " u JOIN lp_sp_one k ON " + predicate.replace("{c}", "u.c") + " ORDER BY u.id")
                .noLeakCheck()
                .sizeMayVary()
                .returns(rows);
        assertQuery("SELECT id FROM (SELECT id," + predicate.replace("{c}", "c") + " k FROM " + set + ") WHERE k ORDER BY id")
                .noLeakCheck()
                .sizeMayVary()
                .returns(rows);
    }

    private void assertRowsAndIntervalScans(String sql, String expected, int intervalScans) throws Exception {
        assertRowsAndIntervalScans(sql, expected, intervalScans, intervalScans);
    }

    private void assertRowsAndIntervalScans(String sql, String expected, int legacyIntervalScans, int batchIntervalScans) throws Exception {
        final int jitMode = sqlExecutionContext.getJitMode();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        try {
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                sqlExecutionContext.setQueryEngine(queryEngine);
                final int expectedIntervalScans = queryEngine == QueryEngine.BATCH ? batchIntervalScans : legacyIntervalScans;
                try (RecordCursorFactory factory = select(sql)) {
                    assertRowsOnly(factory, expected);
                    final TextPlanSink sink = new TextPlanSink();
                    final int count = countIntervalScans(factory, sink);
                    Assert.assertEquals(queryEngine + ": " + sql + "\n" + sink.getSink(), expectedIntervalScans, count);
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    // The rows of one pass of the query and the parquet row groups the pass skips.
    private void assertRowGroupsSkipped(String sql, String expected, int rowGroupsSkipped) throws Exception {
        ParquetRowGroupFilter.resetRowGroupsSkipped();
        printSql(sql);
        TestUtils.assertEquals(expected, sink);
        Assert.assertEquals(sql, rowGroupsSkipped, ParquetRowGroupFilter.getRowGroupsSkipped());
    }

    private void assertUnifiedFilter(String set, String predicate, String expected) throws Exception {
        final String rows = "c\n" + expected;
        assertQuery("SELECT c FROM " + set + " WHERE c" + predicate + " ORDER BY c")
                .noLeakCheck()
                .returns(rows);
        assertQuery("SELECT c FROM (SELECT c::STRING c FROM " + set + ") WHERE c" + predicate + " ORDER BY c")
                .noLeakCheck()
                .returns(rows);
        assertQuery("SELECT u.c FROM " + set + " u JOIN lp_sp_one k ON u.c" + predicate + " ORDER BY u.c")
                .noLeakCheck()
                .returns(rows);
    }

    // The interval scans of the factory's plan, which it prints into the sink.
    private int countIntervalScans(RecordCursorFactory factory, TextPlanSink sink) {
        sink.of(factory, sqlExecutionContext);
        final String marker = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                ? "Interval Scan"
                : "Interval forward scan";
        int count = 0;
        for (int line = 1; line <= sink.getLineCount(); line++) {
            if (sink.getLine(line).toString().contains(marker)) {
                count++;
            }
        }
        return count;
    }

    // The microsecond and nanosecond rows on either side of the first microsecond boundary of 2024.
    private void createBoundaryRows() throws Exception {
        execute("CREATE TABLE lp_sp_micro (ts TIMESTAMP,id INT) TIMESTAMP(ts)");
        execute("CREATE TABLE lp_sp_nano (ts TIMESTAMP_NS,id INT) TIMESTAMP(ts)");
        execute("INSERT INTO lp_sp_micro VALUES ('2024-01-01T00:00:00.000000Z',1),('2024-01-01T00:00:00.000001Z',2),('2024-01-01T00:00:00.000002Z',3)");
        execute("INSERT INTO lp_sp_nano VALUES ('2024-01-01T00:00:00.000000999Z',11),('2024-01-01T00:00:00.000001000Z',12),('2024-01-01T00:00:00.000001001Z',13)");
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_sp_a (ta TIMESTAMP,id INT) TIMESTAMP(ta) PARTITION BY DAY");
        execute("CREATE TABLE lp_sp_b (tb TIMESTAMP,id INT) TIMESTAMP(tb) PARTITION BY DAY");
        execute("INSERT INTO lp_sp_a VALUES ('2024-01-01',1),('2024-01-02',2),('2024-01-02',2),('2024-01-03',3),('2024-01-03',3)");
        execute("INSERT INTO lp_sp_b VALUES ('2024-01-02',2),('2024-01-03',4),('2024-01-03',4),('2024-01-04',5)");
    }
}
