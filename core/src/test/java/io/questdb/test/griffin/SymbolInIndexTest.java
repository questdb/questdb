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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class SymbolInIndexTest extends AbstractCairoTest {
    @Test
    public void testLiteralValuesDeduplicateBeforeFactorySelection() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A')",
                    "DeferredSingleSymbolFilterPageFrame",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            1
                            4
                            5
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','A')",
                    "DeferredSingleSymbolFilterPageFrame",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            1
                            4
                            5
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN (NULL,NULL)",
                    "DeferredSingleSymbolFilterPageFrame",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            3
                            """
            );
            final ObjList<String> values = new ObjList<>("'A','B'", "'B','A','B'", "NULL,'A',NULL", "'','''','中'", "'missing','A'", "'A'::CHAR,NULL::CHAR");
            final ObjList<String> valuesRows = new ObjList<>("id\n1\n2\n4\n5\n8\n", "id\n1\n2\n4\n5\n8\n", "id\n1\n3\n4\n5\n", "id\n6\n7\n9\n", "id\n1\n4\n5\n", "id\n1\n3\n4\n5\n");
            final String[] shapes = {"SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in"};
            for (int i = 0; i < values.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_in WHERE s IN (" + values.getQuick(i) + ')',
                        "FilterOnValues",
                        shapes[i],
                        valuesRows.getQuick(i)
                );
            }
            assertRows("SELECT id FROM lp_in WHERE s IN ('B','A','B') ORDER BY ts", "id\n1\n2\n4\n5\n8\n");
            assertRows("SELECT id FROM lp_in WHERE s IN (NULL,'A',NULL) ORDER BY ts", "id\n1\n3\n4\n5\n");
            assertRows("SELECT id FROM lp_in WHERE s IN ('','''','中') ORDER BY ts", "id\n6\n7\n9\n");
        });
    }

    @Test
    public void testDeferredKeysDeduplicateAndRebindAfterCompilerClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            bindVariableService.setStr(0, "A");
            bindVariableService.setStr(1, "B");
            final String sql = "SELECT id FROM lp_in WHERE s IN ($1,$2,$1) ORDER BY ts";
            assertIndex(
                    sql,
                    "FilterOnValues",
                    "SelectedRecord > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            1
                            2
                            4
                            5
                            8
                            """
            );
            try (RecordCursorFactory factory = compileRetained(sql)) {
                assertRowsOnly(factory, "id\n1\n2\n4\n5\n8\n");
                bindVariableService.setStr(1, "A");
                assertRowsOnly(factory, "id\n1\n4\n5\n");
                bindVariableService.setStr(0, null);
                bindVariableService.setStr(1, null);
                assertRowsOnly(factory, "id\n3\n");
                bindVariableService.setStr(0, "later");
                bindVariableService.setStr(1, "missing");
                assertRowsOnly(factory, "id\n");
                execute("INSERT INTO lp_in VALUES(101,11,'later','X','eleven','2020-01-03')");
                assertRowsOnly(factory, "id\n11\n");
                bindVariableService.setStr(1, "A");
                assertRowsOnly(factory, "id\n1\n4\n5\n11\n");
            }
        });
    }

    @Test
    public void testRebindAfterEarlyStopReadsOnlyNewKeyRows() throws Exception {
        assertMemoryLeak(() -> {
            final int[] keyARowCounts = {80, 4_112};
            final ObjList<String> keyBRows = new ObjList<>(
                    """
                            v\ts
                            81\tB
                            82\tB
                            83\tB
                            """,
                    """
                            v\ts
                            4113\tB
                            4114\tB
                            4115\tB
                            """
            );
            for (int i = 0; i < keyARowCounts.length; i++) {
                final String table = "lp_in_stop" + i;
                execute("CREATE TABLE " + table + " AS (SELECT x v, (CASE WHEN x <= " + keyARowCounts[i] + " THEN 'A' ELSE 'B' END)::SYMBOL s,"
                        + " x::TIMESTAMP ts FROM long_sequence(" + (keyARowCounts[i] + 48) + ")), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
                final String sql = "SELECT v, s FROM " + table + " WHERE s IN ($1,$2) AND v > 0 ORDER BY ts, v LIMIT $3";
                bindVariableService.clear();
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation      | Table       | Workers |
                                -----------------------------------------------
                                |  0 | Projection     |             |       1 |
                                |  1 | └─Top K        |             |       1 |
                                |* 2 |   └─Index Scan |\s""" + table + """
                                \s|       1 |
                                -----------------------------------------------
                                
                                  0 - columns: [v, s]
                                  1 - keys: [ts, v]
                                      limit: $3
                                  2 - keys: s IN ($1, $2)
                                      filter: v > 0
                                """)
                        .assertsPlan("""
                                SelectedRecord
                                    Encode sort light lo: $2::long partiallySorted: true
                                      keys: [ts, v]
                                        FilterOnValues
                                            Table-order scan
                                              filter: 0<v
                                                Index forward scan on: s deferred: true
                                                  filter: s=$0::string
                                                Index forward scan on: s deferred: true
                                                  filter: s=$1::string
                                            Frame forward scan on:\s""" + table + '\n');
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("A,B", """
                        v\ts
                        1\tA
                        2\tA
                        3\tA
                        """, binds -> {
                    setStrBinds(binds, "A", "B");
                    binds.setLong(2, 3);
                }));
                cases.add(BindVarTuple.ok("B,Z", keyBRows.getQuick(i), binds -> {
                    setStrBinds(binds, "B", "Z");
                    binds.setLong(2, 3);
                }));
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .assertBinds(cases);
            }
        });
    }

    @Test
    public void testRepeatedBindValuesReadEachKeyOnce() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final String sql = "SELECT id FROM lp_in WHERE s IN ($1,$2,$3)";
            final String interval = " AND ts>='2020-01-02T00:00:00.000000Z' AND ts<'2020-01-03T00:00:00.000000Z'";
            final ObjList<String> tails = new ObjList<>("", " ORDER BY ts", interval + " ORDER BY s", interval + " ORDER BY s DESC,ts DESC");
            final ObjList<String> planFragments = new ObjList<>("FilterOnValues", "FilterOnValues", "FilterOnValues symbolOrder: asc", "FilterOnValues symbolOrder: desc");
            final ObjList<String> batchPlanFragments = new ObjList<>("Index Scan", "Frame Scan", "order: s, ts", "order: s desc, ts desc");
            final ObjList<String> singleKeyRows = new ObjList<>("id\n1\n4\n5\n", "id\n1\n4\n5\n", "id\n4\n5\n", "id\n5\n4\n");
            final ObjList<String> twoKeyRows = new ObjList<>("id\n1\n2\n4\n5\n8\n", "id\n1\n2\n4\n5\n8\n", "id\n4\n5\n8\n", "id\n8\n5\n4\n");
            for (int i = 0; i < tails.size(); i++) {
                final String tailSql = sql + tails.getQuick(i);
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("A,A,A", singleKeyRows.getQuick(i), binds -> setStrBinds(binds, "A", "A", "A")));
                cases.add(BindVarTuple.ok("A,A,B", twoKeyRows.getQuick(i), binds -> setStrBinds(binds, "A", "A", "B")));
                cases.add(BindVarTuple.ok("A,B,B", twoKeyRows.getQuick(i), binds -> setStrBinds(binds, "A", "B", "B")));
                cases.add(BindVarTuple.ok("A,B,A", twoKeyRows.getQuick(i), binds -> setStrBinds(binds, "A", "B", "A")));
                cases.add(BindVarTuple.ok("B,A,B", twoKeyRows.getQuick(i), binds -> setStrBinds(binds, "B", "A", "B")));
                assertQuery(tailSql)
                        .noLeakCheck()
                        .withBatchPlanContaining("s IN ($1, $2, $3)", batchPlanFragments.getQuick(i))
                        .assertsPlanContaining(planFragments.getQuick(i));
                assertQuery(tailSql)
                        .noLeakCheck()
                        .assertBinds(cases);
            }
        });
    }

    @Test
    public void testGroupByReadsKeysInTableOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT ('k' || (x % 5))::SYMBOL s, x v, x::TIMESTAMP ts FROM long_sequence(1_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(64, 64);
            assertQuery("SELECT s, count(), sum(v) FROM t WHERE s IN ('k1','k3') AND v > 10 GROUP BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            GroupBy vectorized: false
                              keys: [s]
                              values: [count(*),sum(v)]
                                FilterOnValues
                                    Table-order scan
                                      filter: 10<v
                                        Index forward scan on: s deferred: true
                                          filter: s='k3'
                                        Index forward scan on: s deferred: true
                                          filter: s='k1'
                                    Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  values: [count(), sum(v)]
                              1 - key filter: s IN ('k1', 'k3')
                                  filter: v > 10
                                  selectivity: at least 200 of 1000 sampled rows, threshold 1/20
                            """)
                    .returns("""
                            s\tcount\tsum
                            k3\t198\t100089
                            k1\t198\t99693
                            """);
            assertQuery("SELECT count(), sum(v), max(ts) FROM t WHERE s IN ('k1','k3') AND v > 10")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("FilterOnValues symbolOrder: desc", "Cursor-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "key filter: s IN ('k1', 'k3')", "filter: v > 10", "selectivity:")
                    .returns("""
                            count\tsum\tmax
                            396\t199782\t1970-01-01T00:00:00.000998Z
                            """);
            assertQuery("SELECT count(), sum(v), max(ts) FROM t WHERE s IN ('k1','k3')")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("FilterOnValues symbolOrder: desc", "Cursor-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "filter: s IN ('k1', 'k3')", "selectivity:")
                    .returns("""
                            count\tsum\tmax
                            400\t199800\t1970-01-01T00:00:00.000998Z
                            """);
            assertQuery("SELECT DISTINCT s FROM t WHERE s IN ('k0','k2','k4')")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Table-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "filter: s IN ('k0', 'k2', 'k4')", "selectivity:")
                    .returns("""
                            s
                            k0
                            k4
                            k2
                            """);
        });
    }

    @Test
    public void testLiteralParameterSpellingKeepsDistinctIdentity() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            bindVariableService.setStr(0, "A");
            try (RecordCursorFactory factory = compileRetained("SELECT id FROM lp_in WHERE s IN ('$1',$1) ORDER BY ts")) {
                assertRowsOnly(factory, "id\n1\n4\n5\n10\n");
                bindVariableService.setStr(0, "B");
                assertRowsOnly(factory, "id\n2\n8\n10\n");
                bindVariableService.setStr(0, "$1");
                assertRowsOnly(factory, "id\n10\n");
            }
        });
    }

    @Test
    public void testOrderAdviceAcrossPartitionsAndIntervals() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> orders = new ObjList<>("ts", "ts DESC", "s", "s DESC", "s,ts", "s DESC,ts DESC", "s,ts DESC", "id DESC");
            final ObjList<String> ordersRows = new ObjList<>("id\n1\n2\n4\n5\n8\n", "id\n8\n5\n4\n2\n1\n", "id\n1\n4\n5\n2\n8\n", "id\n2\n8\n1\n4\n5\n", "id\n1\n4\n5\n2\n8\n", "id\n8\n2\n5\n4\n1\n", "id\n5\n4\n1\n8\n2\n", "id\n8\n5\n4\n2\n1\n");
            final ObjList<String> ordersRows2 = new ObjList<>("id\n4\n5\n8\n", "id\n8\n5\n4\n", "id\n4\n5\n8\n", "id\n8\n4\n5\n", "id\n4\n5\n8\n", "id\n8\n5\n4\n", "id\n5\n4\n8\n", "id\n8\n5\n4\n");
            final String[] shapes3 = {"SelectedRecord > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval forward scan on: lp_in", "SelectedRecord > Encode sort light > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval backward scan on: lp_in", "SelectedRecord > SelectedRecord > FilterOnValues symbolOrder: asc > Cursor-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval forward scan on: lp_in", "SelectedRecord > SelectedRecord > FilterOnValues symbolOrder: desc > Cursor-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval forward scan on: lp_in", "SelectedRecord > FilterOnValues symbolOrder: asc > Cursor-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval forward scan on: lp_in", "SelectedRecord > FilterOnValues symbolOrder: desc > Cursor-order scan > Index backward scan on: s deferred: true > Index backward scan on: s deferred: true > Interval backward scan on: lp_in", "SelectedRecord > FilterOnValues symbolOrder: asc > Cursor-order scan > Index backward scan on: s deferred: true > Index backward scan on: s deferred: true > Interval backward scan on: lp_in", "Encode sort light > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval forward scan on: lp_in"};
            final String[] shapes2 = {"SelectedRecord > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame backward scan on: lp_in", "SelectedRecord > Encode sort light > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "Encode sort light > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in"};
            for (int i = 0; i < orders.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_in WHERE s IN ('A','B') ORDER BY " + orders.getQuick(i),
                        "FilterOnValues",
                        shapes2[i],
                        ordersRows.getQuick(i)
                );
                assertIndex(
                        "SELECT id FROM lp_in WHERE s IN ('A','B') AND ts>='2020-01-02T00:00:00.000000Z'"
                                + " AND ts<'2020-01-03T00:00:00.000000Z' ORDER BY " + orders.getQuick(i),
                        "FilterOnValues",
                        shapes3[i],
                        ordersRows2.getQuick(i)
                );
            }
            assertRows("SELECT id FROM lp_in WHERE s IN ('A','B') ORDER BY ts DESC LIMIT 3", "id\n8\n5\n4\n");
            assertRows("SELECT id FROM lp_in WHERE s IN ('A','B') ORDER BY s DESC,ts DESC LIMIT 3", "id\n8\n2\n5\n");
            bindVariableService.setTimestamp(0, 1_577_923_200_000_000L);
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','B') AND ts>=$1 ORDER BY ts DESC",
                    "FilterOnValues",
                    "SelectedRecord > Encode sort light > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Interval backward scan on: lp_in",
                    """
                            id
                            8
                            5
                            4
                            """
            );
        });
    }

    @Test
    public void testResidualsAndLimitBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> tails = new ObjList<>("", " LIMIT 3", " LIMIT -3", " LIMIT 1,4", " ORDER BY ts DESC LIMIT 2", " ORDER BY id DESC LIMIT -2");
            final ObjList<String> tailsRows = new ObjList<>("id\n1\n2\n4\n5\n8\n", "id\n1\n2\n4\n", "id\n4\n5\n8\n", "id\n2\n4\n5\n", "id\n8\n5\n", "id\n2\n1\n");
            final String[] shapes4 = {"SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "Limit value: 3 > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "Limit value: -3 > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "Limit left: 1 right: 4 > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Encode sort light lo: 2 > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame backward scan on: lp_in", "Encode sort light lo: -2 > SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in"};
            for (int i = 0; i < tails.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_in WHERE s IN ('A','B') AND length(v)>0" + tails.getQuick(i),
                        "FilterOnValues",
                        shapes4[i],
                        tailsRows.getQuick(i)
                );
            }
            bindVariableService.setBoolean(0, true);
            try (RecordCursorFactory factory = compileRetained("SELECT id FROM lp_in WHERE s IN ('A','B') AND $1 ORDER BY ts")) {
                assertRowsOnly(factory, "id\n1\n2\n4\n5\n8\n");
                bindVariableService.setBoolean(0, false);
                assertRowsOnly(factory, "id\n");
            }
            assertIndex(
                    "SELECT id FROM (SELECT id,s FROM lp_in LIMIT 3) WHERE s IN ('A','B')",
                    "Limit",
                    "SelectedRecord > Filter filter: s in [A,B] > Limit value: 3 > PageFrame > Row forward scan > Frame forward scan on: lp_in",
                    """
                            id
                            1
                            2
                            """
            );
            assertRows("SELECT id FROM (SELECT id,s FROM lp_in WHERE s IN ('A','B') LIMIT 3) WHERE id>2", "id\n4\n");
        });
    }

    @Test
    public void testNoTimestampAndDeletedColumnLayouts() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            execute("CREATE TABLE lp_in_unordered(unused INT,id INT,s SYMBOL INDEX,v VARCHAR)");
            execute("INSERT INTO lp_in_unordered SELECT unused,id,s,v FROM lp_in");
            execute("ALTER TABLE lp_in_unordered DROP COLUMN unused");
            assertIndex(
                    "SELECT id FROM lp_in_unordered WHERE s IN ('A','B')",
                    "FilterOnValues",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in_unordered",
                    """
                            id
                            1
                            2
                            4
                            5
                            8
                            """
            );
            assertIndexExactPlan(
                    "SELECT s AS key,id FROM lp_in_unordered WHERE s IN ('A','B') AND length(v)>0 ORDER BY id",
                    "FilterOnValues",
                    """
                            SelectedRecord
                                Encode sort light
                                  keys: [id]
                                    SelectedRecord
                                        FilterOnValues
                                            Table-order scan
                                              filter: 0<length(v)
                                                Index forward scan on: s deferred: true
                                                  filter: s='A'
                                                Index forward scan on: s deferred: true
                                                  filter: s='B'
                                            Frame forward scan on: lp_in_unordered
                            """,
                    """
                            key	id
                            A	1
                            B	2
                            A	4
                            A	5
                            B	8
                            """
            );
            assertRows("SELECT id FROM lp_in_unordered WHERE s IN ('A','B') AND id>2 ORDER BY id", "id\n4\n5\n8\n");
        });
    }

    @Test
    public void testCoveringResidualLimitsKeepMultiKeyBackwardScanSerial() throws Exception {
        assertMemoryLeak(() -> {
            createRows(true);
            final boolean wasParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int previousMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setParallelFilterEnabled(true);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                final String sql = "SELECT id FROM lp_in WHERE s IN ('A','B') AND length(v)>0";
                assertIndex(
                        sql,
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                2
                                4
                                5
                                8
                                """
                );
                assertIndex(
                        sql + " LIMIT 3",
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                2
                                4
                                """
                );
                assertIndex(
                        sql + " LIMIT -3",
                        "Filter filter:",
                        "Limit value: -3 > SelectedRecord > Filter filter: 0<length(v) > CoveringIndex on: s with: id, v",
                        """
                                id
                                4
                                5
                                8
                                """
                );
                assertIndexExactPlan(
                        sql + " ORDER BY ts LIMIT 3",
                        "Async Filter",
                        """
                                SelectedRecord
                                    SelectedRecord
                                        Async Filter workers: 1
                                          limit: 3
                                          filter: 0<length(v)
                                            CoveringIndex on: s with: id, v, ts
                                              filter: s IN ['A','B']
                                """,
                        """
                                id
                                1
                                2
                                4
                                """
                );
                assertIndexExactPlan(
                        sql + " ORDER BY ts DESC LIMIT 3",
                        "Async Top K",
                        """
                                SelectedRecord
                                    SelectedRecord
                                        Async Top K lo: 3 workers: 1
                                          filter: 0<length(v)
                                          keys: [ts desc]
                                            CoveringIndex on: s with: id, v, ts
                                              filter: s IN ['A','B']
                                """,
                        """
                                id
                                8
                                5
                                4
                                """
                );
                assertIndex(
                        sql + " ORDER BY id DESC LIMIT 3",
                        "CoveringIndex",
                        "SelectedRecord > Async Top K lo: 3 workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                8
                                5
                                4
                                """
                );
                assertRows(sql + " LIMIT 3", "id\n1\n2\n4\n");
                assertRows(sql + " LIMIT -3", "id\n4\n5\n8\n");
                bindVariableService.setLong(0, 3);
                assertIndex(
                        sql + " LIMIT $1",
                        "Filter filter:",
                        "Limit value: $0::long > SelectedRecord > Filter filter: 0<length(v) > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                2
                                4
                                """
                );
                try (RecordCursorFactory factory = compileRetained(sql + " LIMIT $1")) {
                    assertRowsOnly(factory, "id\n1\n2\n4\n");
                    bindVariableService.setLong(0, -3);
                    assertRowsOnly(factory, "id\n4\n5\n8\n");
                }
                sqlExecutionContext.setParallelFilterEnabled(false);
                assertIndex(
                        sql,
                        "Filter filter:",
                        "SelectedRecord > Filter filter: 0<length(v) > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                2
                                4
                                5
                                8
                                """
                );
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(wasParallel);
                sqlExecutionContext.setJitMode(previousMode);
            }
        });
    }

    @Test
    public void testCoveringKeyOrderAndNullColumnTopBackup() throws Exception {
        assertMemoryLeak(() -> {
            createRows(true);
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','B')",
                    "CoveringIndex",
                    "SelectedRecord > CoveringIndex on: s with: id",
                    """
                            id
                            1
                            2
                            4
                            5
                            8
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','B') ORDER BY s,ts DESC",
                    "CoveringIndex",
                    "SelectedRecord > Encode sort > CoveringIndex on: s with: id, ts",
                    """
                            id
                            5
                            4
                            1
                            8
                            2
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','B') AND ts>='2020-01-02T00:00:00.000000Z'"
                            + " AND ts<'2020-01-03T00:00:00.000000Z' ORDER BY s,ts DESC",
                    "FilterOnValues",
                    "SelectedRecord > FilterOnValues symbolOrder: asc > Cursor-order scan > Index backward scan on: s deferred: true > Index backward scan on: s deferred: true > Interval backward scan on: lp_in",
                    """
                            id
                            5
                            4
                            8
                            """
            );
            execute("CREATE TABLE lp_in_top(id INT,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO lp_in_top VALUES(1,'2020-01-01T00:00:01'),(2,'2020-01-01T00:00:02')");
            execute("ALTER TABLE lp_in_top ADD COLUMN s SYMBOL");
            execute("INSERT INTO lp_in_top VALUES(3,'2020-01-01T00:00:03','A'),(4,'2020-01-02T00:00:01','B')");
            execute("ALTER TABLE lp_in_top ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE(id,ts)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertCoveringBackup(
                    "SELECT id FROM lp_in_top WHERE s IN (NULL,'A') AND id>1",
                    "SelectedRecord > Filter filter: 1<id > CoveringIndex backup: true on: s with: id",
                    """
                            id
                            2
                            3
                            """
            );
            bindVariableService.setStr(0, "A");
            final String sql = "SELECT id FROM lp_in_top WHERE s IN ($1,'B') AND id>1 LIMIT 3";
            assertCoveringBackup(
                    sql,
                    "Limit value: 3 > SelectedRecord > Filter filter: 1<id > CoveringIndex backup: true on: s with: id",
                    """
                            id
                            3
                            4
                            """
            );
            try (RecordCursorFactory factory = compileRetained(sql)) {
                assertRowsOnly(factory, "id\n3\n4\n");
                bindVariableService.setStr(0, null);
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess()
                        .skipRandomAccessProbe().sizeMayVary().returns("id\n2\n4\n");
                bindVariableService.setStr(0, "B");
                assertRowsOnly(factory, "id\n4\n");
                bindVariableService.setStr(0, "missing");
                assertRowsOnly(factory, "id\n4\n");
            }
        });
    }

    @Test
    public void testSelectedColumnKeepsIndexHeuristics() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            assertIndex(
                    "SELECT id FROM lp_in WHERE s IN ('A','B') AND t='Y'",
                    "on: s",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            2
                            4
                            8
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE t='Y' AND s IN ('A','B')",
                    "on: s",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            2
                            4
                            8
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in WHERE t IN ('X','Y') AND s IN ('A','B')",
                    "on: s",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    """
                            id
                            1
                            2
                            4
                            8
                            """
            );
            execute("CREATE TABLE lp_in_capacity(id INT,s SYMBOL CAPACITY 16 INDEX,t SYMBOL CAPACITY 128 INDEX)");
            execute("INSERT INTO lp_in_capacity VALUES(1,'A','X'),(2,'B','Y'),(3,'A','Y')");
            assertIndex(
                    "SELECT id FROM lp_in_capacity WHERE s IN ('A','B') AND t IN ('X','Y')",
                    "on: t",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: t deferred: true > Index forward scan on: t deferred: true > Frame forward scan on: lp_in_capacity",
                    """
                            id
                            1
                            2
                            3
                            """
            );
            execute("CREATE TABLE lp_in_tie(id INT,s SYMBOL CAPACITY 128 INDEX,t SYMBOL CAPACITY 128 INDEX)");
            execute("INSERT INTO lp_in_tie VALUES(1,'A','X'),(2,'B','Y'),(3,'A','Y')");
            assertIndex(
                    "SELECT id FROM lp_in_tie WHERE s IN ('A','B') AND t IN ('X','Y')",
                    "on: t",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: t deferred: true > Index forward scan on: t deferred: true > Frame forward scan on: lp_in_tie",
                    """
                            id
                            1
                            2
                            3
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_in_tie WHERE t IN ('X','Y') AND s IN ('A','B')",
                    "on: s",
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in_tie",
                    """
                            id
                            1
                            2
                            3
                            """
            );
        });
    }

    @Test
    public void testNonAsciiVarcharKeysMatchStringSpelling() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            execute("INSERT INTO lp_in VALUES (101,11,'中文','X','eleven','2020-01-02T00:00:08')");
            final ObjList<String> predicates = new ObjList<>("s IN ('中文'::VARCHAR,'中文','中'::VARCHAR,'中')",
                    "s IN ('中文'::VARCHAR,'A') AND s!='中文'", "s='中文'::VARCHAR AND s IN ('中文','B')",
                    "s IN ('中文','B') AND s IN ('中文'::VARCHAR)");
            final ObjList<String> predicatesRows = new ObjList<>("id\n9\n11\n", "id\n1\n4\n5\n", "id\n11\n", "id\n11\n");
            final String singleKey = "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in";
            final ObjList<String> shapes = new ObjList<>(
                    "SelectedRecord > FilterOnValues > Table-order scan > Index forward scan on: s deferred: true > Index forward scan on: s deferred: true > Frame forward scan on: lp_in",
                    singleKey, singleKey, singleKey);
            for (int i = 0; i < predicates.size(); i++) {
                assertIndex("SELECT id FROM lp_in WHERE " + predicates.getQuick(i), "", shapes.getQuick(i), predicatesRows.getQuick(i));
            }
        });
    }

    @Test
    public void testIntersectionsAndExclusions() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> predicates = new ObjList<>("s IN ('A','B') AND s='A'", "s='A' AND s IN ('A','B')",
                    "s IN ('A','B') AND s IN ('B','中')", "s IN ('A','B') AND s IN ('中')", "s NOT IN ('A','B')",
                    "s!='A'", "s!='A' AND s NOT IN ('B')", "s IN ('A','B') AND s!='A'", "s IN ('A','B') AND s NOT IN ('A','B')",
                    "s::SYMBOL IN ('A','B')");
            final ObjList<String> predicatesRows = new ObjList<>("id\n1\n4\n5\n", "id\n1\n4\n5\n", "id\n2\n8\n", "id\n", "id\n3\n6\n7\n9\n10\n", "id\n2\n3\n6\n7\n8\n9\n10\n", "id\n3\n6\n7\n9\n10\n", "id\n2\n8\n", "id\n", "id\n1\n2\n4\n5\n8\n");
            final String[] shapes5 = {"SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Empty table", "SelectedRecord > FilterOnExcludedValues > Table-order scan > Frame forward scan on: lp_in", "SelectedRecord > FilterOnExcludedValues > Table-order scan > Frame forward scan on: lp_in", "SelectedRecord > FilterOnExcludedValues > Table-order scan > Frame forward scan on: lp_in", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_in", "SelectedRecord > Empty table", "SelectedRecord > Async Filter workers: 1 > PageFrame > Row forward scan > Frame forward scan on: lp_in"};
            for (int i = 0; i < predicates.size(); i++) {
                assertIndex("SELECT id FROM lp_in WHERE " + predicates.getQuick(i), "", shapes5[i], predicatesRows.getQuick(i));
            }
        });
    }

    private static void setStrBinds(BindVariableService bindVariableService, String... values) throws SqlException {
        for (int i = 0; i < values.length; i++) {
            bindVariableService.setStr(i, values[i]);
        }
    }

    private void assertIndex(String sql, String specialization, String shape, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH uses Index Scan (with keys/covering index) or adaptive Frame Scan (with selectivity:) instead of LEGACY FilterOnValues/DeferredSingleSymbolFilterPageFrame.
                assertBatchIndexPlan(sql, sink.getSink().toString(), specialization, shape);
            } else {
                TestUtils.assertContains(sink.getSink(), specialization);
                TestUtils.assertEquals(shape, PlanShape.of(factory, sqlExecutionContext));
            }
            assertRowsOnly(factory, expected);
        }
    }

    private void assertIndexExactPlan(String sql, String specialization, String plan, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH uses Index Scan / Frame Scan / Top K / Sort instead of LEGACY FilterOnValues / CoveringIndex / Async Top K factories.
                assertBatchIndexPlan(sql, sink.getSink().toString(), specialization, plan);
            } else {
                TestUtils.assertContains(sink.getSink(), specialization);
                TestUtils.assertEquals(plan, planText(factory));
            }
            assertRowsOnly(factory, expected);
        }
    }

    private static void assertBatchIndexPlan(String sql, String plan, String specialization, String legacyReference) {
        if ("Empty table".equals(specialization) || legacyReference.contains("Empty table")) {
            TestUtils.assertContains(plan, "Empty Scan");
            return;
        }
        final String indexCol;
        if (specialization.startsWith("on: ")) {
            indexCol = specialization.substring("on: ".length());
        } else if (legacyReference.contains("on: t")) {
            indexCol = "t";
        } else {
            indexCol = "s";
        }
        final boolean isNonIndexScan = !legacyReference.contains("CoveringIndex")
                && (legacyReference.contains("FilterOnExcludedValues")
                || legacyReference.contains("Async Filter")
                || ("Limit".equals(specialization) && !legacyReference.contains("Index ")));
        if (legacyReference.contains("CoveringIndex")) {
            TestUtils.assertContains(plan, "Index Scan");
            TestUtils.assertContains(plan, "covering index: " + indexCol);
        } else if (isNonIndexScan) {
            // BATCH uses Index Scan for some excluded-value predicates (e.g. s NOT IN (...)) and Table Scan for others.
            if (plan.contains("Index Scan")) {
                TestUtils.assertContains(plan, "keys: " + indexCol);
            } else {
                TestUtils.assertContains(plan, "Table Scan");
                TestUtils.assertContains(plan, "filter: " + indexCol + " ");
            }
        } else if (plan.contains("Index Scan")) {
            TestUtils.assertContains(plan, "keys: " + indexCol);
        } else {
            TestUtils.assertContains(plan, "Frame Scan");
            TestUtils.assertContains(plan, "selectivity:");
            Assert.assertTrue(
                    "expected index column '" + indexCol + "' in Frame Scan filter/key filter:\n" + plan,
                    plan.contains("filter: " + indexCol + " ")
                            || plan.contains("key filter: " + indexCol + " ")
                            || plan.contains("AND " + indexCol + " ")
                            || plan.contains("keys: " + indexCol)
            );
        }
        if ("Limit".equals(specialization)) {
            TestUtils.assertContains(plan, "Limit");
        }
        if (legacyReference.contains("Async Top K")) {
            // BATCH streams backward ts-ordered Index Scan directly into Limit without a Top K heap when ORDER BY ts DESC.
            Assert.assertTrue(
                    "expected Top K or ts-ordered Limit in BATCH plan:\n" + plan,
                    plan.contains("Top K") || (plan.contains("Limit") && plan.contains("order: ts desc"))
            );
        } else if (legacyReference.contains("Encode sort") && sql.contains("ORDER BY id")) {
            // BATCH elides Sort for ts/pinned-key orders and fuses ORDER BY id ... LIMIT into Top K.
            Assert.assertTrue(
                    "expected Sort or Top K in BATCH plan:\n" + plan,
                    plan.contains("Sort") || plan.contains("Top K")
            );
        }
        if (legacyReference.contains("backward scan")) {
            Assert.assertTrue(
                    "expected backward order in BATCH plan:\n" + plan,
                    plan.contains("order: ts desc")
                            || plan.contains("order: " + indexCol + ", ts desc")
                            || plan.contains("order: " + indexCol + " desc, ts desc")
            );
        }
    }

    private void assertRows(String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            assertRowsOnly(factory, expected);
        }
    }

    private void assertCoveringBackup(String sql, String shape, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH exposes covering index usage via `covering index: s` rather than LEGACY's `CoveringIndex backup: true` factory name.
                final TextPlanSink sink = new TextPlanSink();
                sink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(sink.getSink(), "covering index: s");
            } else {
                TestUtils.assertEquals(shape, PlanShape.of(factory, sqlExecutionContext));
            }
        }
        assertQuery(sql)
                .noLeakCheck()
                .withPlanContaining("backup: true")
                .withBatchPlanContaining("Index Scan", "covering index: s", "filter: id > 1")
                .inferTimestamp()
                .noRandomAccess()
                .skipRandomAccessProbe()
                .sizeMayVary()
                .returns(expected);
    }

    private RecordCursorFactory compileRetained(String sql) throws SqlException {
        final RecordCursorFactory retained;
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
            try {
                try (RecordCursorFactory ignored = compiler.compile("SELECT 1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNotNull(ignored);
                }
                compiler.clear();
            } catch (Throwable th) {
                retained.close();
                throw th;
            }
        }
        return retained;
    }

    private void createRows(boolean isCovering) throws SqlException {
        execute("CREATE TABLE lp_in(unused INT,id INT,s SYMBOL" + (isCovering ? "" : " INDEX")
                + ",t SYMBOL INDEX,v VARCHAR,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO lp_in VALUES
                (91,1,'A','X','one','2020-01-01T23:59:58'),
                (92,2,'B','Y','two','2020-01-01T23:59:59'),
                (93,3,NULL,'X','three','2020-01-02T00:00:00'),
                (94,4,'A','Y','four','2020-01-02T00:00:01'),
                (95,5,'A','Z','five','2020-01-02T00:00:02'),
                (96,6,'''','Z','six','2020-01-02T00:00:03'),
                (97,7,'','X','seven','2020-01-02T00:00:04'),
                (98,8,'B','Y','eight','2020-01-02T00:00:05'),
                (99,9,'中','X','nine','2020-01-02T00:00:06'),
                (100,10,'$1','Z','ten','2020-01-02T00:00:07')
                """);
        if (isCovering) {
            execute("ALTER TABLE lp_in ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE(id,v,ts)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
        }
    }
}
