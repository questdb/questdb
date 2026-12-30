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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class AggregatePruningTest extends AbstractCairoTest {
    @Test
    public void testUnusedAggregatesReleaseInputColumns() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertPruned("SELECT total FROM (SELECT sum(v) total,avg(unused) ignored FROM lp_agg_prune)",
                    "total\n60\n", 1, 0, null);
            assertPruned("SELECT total FROM (SELECT g,sum(v) total,avg(unused) ignored FROM lp_agg_prune) ORDER BY total",
                    "total\n30\n30\n", 1, 1, null);
        });
    }

    @Test
    public void testPruningEveryAggregatePreservesGlobalAndGroupedCardinality() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertPruned("SELECT 7 value FROM (SELECT sum(v) total FROM lp_agg_prune)",
                    "value\n7\n", 0, 0, null);
            assertPruned("SELECT 7 value FROM (SELECT sum(v) total FROM lp_agg_prune WHERE v<0)",
                    "value\n7\n", 0, 0, null);
            assertPruned("SELECT 7 value FROM (SELECT g,sum(v) total FROM lp_agg_prune)",
                    "value\n7\n7\n", 0, 1, null);
            assertPruned("SELECT 7 value FROM (SELECT g,sum(v) total FROM lp_agg_prune WHERE v<0)",
                    "value\n", 0, 1, null);
        });
    }

    @Test
    public void testCountOverJoinReadsNoColumns() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String query = "SELECT count(*) c FROM lp_agg_prune a CROSS JOIN lp_agg_prune b";
            assertQuery(query).noLeakCheck().assertsLogicalPlan("""
                    Aggregate
                      keys: []
                      values: [count() AS c]
                      Join
                        Master a
                          Scan
                            table: lp_agg_prune
                            columns: []
                        CROSS b
                          Scan
                            table: lp_agg_prune
                            columns: []
                    """);
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns("c\n9\n");
        });
    }

    @Test
    public void testScanAuthorizesReferencedColumnsThatPruningDrops() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertAuthorizedColumns("SELECT count(*) c FROM lp_agg_prune a CROSS JOIN (SELECT v FROM lp_agg_prune) b", """
                    []
                    [v]
                    """);
            assertAuthorizedColumns("SELECT count(*) c FROM (SELECT * FROM lp_agg_prune)", """
                    [unused,g,v,ts]
                    """);
            assertAuthorizedColumns("SELECT v FROM (SELECT v, g, ts FROM lp_agg_prune) WHERE g > 0", """
                    [v,g,ts]
                    """);
            assertAuthorizedColumns("SELECT DISTINCT g FROM (lp_agg_prune UNION ALL lp_agg_prune)", """
                    [g]
                    [g]
                    """);
        });
    }

    @Test
    public void testWideScanAuthorizesColumnsInFirstReferenceOrder() throws Exception {
        assertMemoryLeak(() -> {
            final int columnCount = 300;
            final StringSink ddl = new StringSink();
            final StringSink tableOrder = new StringSink();
            final StringSink reversedSelect = new StringSink();
            final StringSink reversedOrder = new StringSink();
            ddl.put("CREATE TABLE lp_wide (");
            tableOrder.put('[');
            reversedSelect.put("SELECT ");
            reversedOrder.put('[');
            for (int i = 0; i < columnCount; i++) {
                final String separator = i > 0 ? "," : "";
                ddl.put(separator).put('c').put(i).put(" INT");
                tableOrder.put(separator).put('c').put(i);
                reversedSelect.put(separator).put('c').put(columnCount - 1 - i);
                reversedOrder.put(separator).put('c').put(columnCount - 1 - i);
            }
            ddl.put(')');
            execute(ddl);
            reversedSelect.put(" FROM lp_wide");
            tableOrder.put("]\n");
            reversedOrder.put("]\n");
            assertAuthorizedColumns("SELECT * FROM lp_wide", tableOrder);
            assertAuthorizedColumns(reversedSelect, reversedOrder);
            assertAuthorizedColumns("SELECT c299, c0, c299 + c5 x, c0 y FROM lp_wide", """
                    [c299,c0,c5]
                    """);
        });
    }

    @Test
    public void testOrderingDependsOnRetainedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertPruned("SELECT total FROM (SELECT sum(v) total,last(unused) ignored"
                            + " FROM (SELECT * FROM lp_agg_prune ORDER BY unused DESC))",
                    "total\n60\n", 1, 0, null);
            assertPruned("SELECT first_value FROM (SELECT first(v) first_value,avg(unused) ignored"
                            + " FROM (SELECT * FROM lp_agg_prune ORDER BY v DESC))",
                    "first_value\n30\n", 1, 0, null);
        });
    }

    @Test
    public void testCalendarFillRetainsOriginalTargetValueAfterPruning() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertPruned("SELECT b FROM (SELECT ts,sum(v) a,sum(v) b FROM lp_agg_prune"
                            + " SAMPLE BY 1h FILL(11,22) ALIGN TO CALENDAR) ORDER BY ts",
                    "b\n30\n22\n30\n", 1, 1, """
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: value
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [sum(v)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_agg_prune
                            """, """
                            -----------------------------------------------------
                            | Id | Operation           | Table        | Workers |
                            -----------------------------------------------------
                            |  0 | Projection          |              |       1 |
                            |  1 | └─Fill              |              |       1 |
                            |  2 |   └─Stream Group By |              |       1 |
                            |  3 |     └─Table Scan    | lp_agg_prune |       1 |
                            -----------------------------------------------------
                            
                              0 - columns: [b]
                              1 - stride: 1h
                                  fill: [22]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(v) AS b]
                            """);
            assertPruned("SELECT a,b FROM (SELECT ts,sum(v) a,sum(v) b,count() ignored FROM lp_agg_prune"
                            + " SAMPLE BY 1h FILL(PREV,PREV(a),0) ALIGN TO CALENDAR) ORDER BY ts",
                    "a\tb\n30\t30\n30\t30\n30\t30\n", 2, 1, null);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT b FROM (SELECT ts,sum(v) a,max(CAST(v AS LONG)) b,count() ignored"
                                + " FROM lp_agg_prune SAMPLE BY 1h FILL(PREV,PREV(a),0) ALIGN TO CALENDAR) ORDER BY ts",
                        sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(1, assertRetainedAggregates(compiler.getPlanForTesting(), 2, 1));
                    assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp()
                            .sizeMayVary().returns("b\n20\n30\n30\n");
                }
            }
            assertPruned("SELECT 7 value FROM (SELECT ts,sum(v) total FROM lp_agg_prune"
                            + " SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR)",
                    "value\n7\n7\n7\n", 0, 1, null);
        });
    }

    private static void collectAuthorizedColumns(LogicalPlan plan, StringSink sink) {
        if (plan instanceof ScanPlan scan) {
            final ObjList<CharSequence> names = new ObjList<>();
            scan.collectAuthorizedColumnNames(names);
            sink.put(names.toString()).put('\n');
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectAuthorizedColumns(plan.inputAt(i), sink);
        }
    }

    private void assertAuthorizedColumns(CharSequence sql, CharSequence expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            collectAuthorizedColumns(compiler.getPlanForTesting(), sink);
            TestUtils.assertEquals(expected, sink);
        }
    }

    private static int assertRetainedAggregates(LogicalPlan plan, int count, int keys) {
        int found = 0;
        if (plan instanceof AggregatePlan aggregate) {
            Assert.assertEquals(count, aggregate.getAggregates().size());
            Assert.assertEquals(keys, aggregate.getGroupingExpressions().size());
            Assert.assertEquals(keys + count, aggregate.getOutput().getColumnCount());
            found++;
        } else if (plan instanceof ScanPlan) {
            Assert.assertEquals(-1, plan.getOutput().getColumnIndexQuiet("unused"));
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            found += assertRetainedAggregates(plan.inputAt(i), count, keys);
        }
        return found;
    }

    private void assertPruned(String sql, String expected, int count, int keys, String plan) throws Exception {
        assertPruned(sql, expected, count, keys, plan, null);
    }

    private void assertPruned(String sql, String expected, int count, int keys, String plan, String batchPlan) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(sql, 1, assertRetainedAggregates(compiler.getPlanForTesting(), count, keys));
            if (plan != null) {
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlan(batchPlan)
                        .assertsPlan(plan);
            }
            assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
        }
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_agg_prune(unused INT,g INT,v INT,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("INSERT INTO lp_agg_prune VALUES(100,1,10,'2024-01-01T00:10:00Z'),"
                + "(200,1,20,'2024-01-01T00:40:00Z'),(300,2,30,'2024-01-01T02:10:00Z')");
    }
}
