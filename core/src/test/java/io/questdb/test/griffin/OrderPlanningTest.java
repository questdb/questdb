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
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class OrderPlanningTest extends AbstractCairoTest {

    @Test
    public void testAggregateDropsSubQueryOrderUnderRandomFilter() throws Exception {
        assertMemoryLeak(() -> {
            createSequenceTable();
            sqlExecutionContext.setRandom(new Rnd());
            try {
                // rnd_int() draws a different value on each read
                assertQuery("SELECT sum(x) FROM (SELECT x FROM t ORDER BY x DESC) WHERE rnd_int(0, 1, 0) = 1")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------
                                | Id | Operation      | Table | Workers |
                                -----------------------------------------
                                |  0 | Group By       |       |       1 |
                                |* 1 | └─Filter       |       |       1 |
                                |  2 |   └─Table Scan | t     |       1 |
                                -----------------------------------------
                                
                                  0 - values: [sum(x)]
                                  1 - filter: rnd_int(0, 1, 0) = 1
                                """)
                        .assertsPlan("""
                                Async Group By workers: 1
                                  vectorized: false
                                  values: [sum(x)]
                                  filter: rnd_int(0,1,0)=1
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                """);
                assertQuery("SELECT sum(x) FROM (SELECT x FROM t ORDER BY x DESC) WHERE rnd_int(0, 1, 0) = 1")
                        .noLeakCheck()
                        .returnsOnce("""
                                sum
                                16
                                """);
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testAggregateDropsSubQueryOrderUnderRandomProjection() throws Exception {
        assertMemoryLeak(() -> {
            createSequenceTable();
            sqlExecutionContext.setRandom(new Rnd());
            try {
                // rnd_int() draws a different value on each read
                assertQuery("SELECT sum(r) FROM (SELECT x, rnd_int(0, 1000, 0) * x r FROM (SELECT x FROM t ORDER BY x DESC))")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------
                                | Id | Operation      | Table | Workers |
                                -----------------------------------------
                                |  0 | Group By       |       |       1 |
                                |  1 | └─Projection   |       |       1 |
                                |  2 |   └─Table Scan | t     |       1 |
                                -----------------------------------------
                                
                                  0 - values: [sum(r)]
                                  1 - columns: [rnd_int(0, 1000, 0) * x AS r]
                                """)
                        .assertsPlan("""
                                GroupBy vectorized: false
                                  values: [sum(r)]
                                    VirtualRecord
                                      functions: [rnd_int(0,1000,0)*x]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                """);
                assertQuery("SELECT sum(r) FROM (SELECT x, rnd_int(0, 1000, 0) * x r FROM (SELECT x FROM t ORDER BY x DESC))")
                        .noLeakCheck()
                        .returnsOnce("""
                                sum
                                19691
                                """);
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testAggregateDropsSubQueryOrderUnderRuntimeConstantProjection() throws Exception {
        assertMemoryLeak(() -> {
            createSequenceTable();
            assertQuery("SELECT k, max(y) FROM (SELECT k, x + 0 * second(now()) y FROM (SELECT x, k FROM t ORDER BY x DESC))")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            GroupBy vectorized: false
                              keys: [k]
                              values: [max(y)]
                                VirtualRecord
                                  functions: [k,x+0*second(now())]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                                  values: [max(y)]
                              1 - columns: [k, x + 0 * second(now()) AS y]
                            """)
                    .returns("""
                            k	max
                            2	8
                            1	7
                            0	6
                            """);
        });
    }

    @Test
    public void testAggregateOrderedByKeyReadsPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT s, count(), sum(x) FROM t WHERE ts IN '2024-01-01' GROUP BY s ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [count(*),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [count(), sum(x)]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s	count	sum
                            a	1	2
                            b	2	4
                            """);
            assertQuery("SELECT s, avg(x), min(x), max(x) FROM t WHERE ts IN '2024-01-01' GROUP BY s ORDER BY s DESC LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 1
                              keys: [s desc]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [avg(x),min(x),max(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Top K           |       |       1 |
                            |* 1 | └─Interval Scan | t     |       1 |
                            ------------------------------------------
                            
                              0 - keys: [s desc]
                                  limit: 1
                                  keys: [s]
                              1 - intervals: ts in [2024-01-01, 2024-01-02)
                            
                            Note
                              - operation 0 fuses partition merge into top-N
                            """)
                    .returns("""
                            s	avg	min	max
                            b	2.0	1	3
                            """);
            assertQuery("SELECT s, sum(x) FROM t WHERE ts IN '2024-01-01' ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [sum(x)]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s	sum
                            a	2
                            b	4
                            """);
            assertQuery("SELECT DISTINCT s FROM t WHERE ts IN '2024-01-01' ORDER BY s DESC")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s desc]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s desc]
                              1 - keys: [s]
                                  values: []
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s
                            b
                            a
                            """);
            assertQuery("SELECT s, first(x), last(x) FROM t WHERE ts IN '2024-01-01' GROUP BY s ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                Async Group By workers: 1
                                  keys: [s]
                                  values: [first(x),last(x)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [first(x), last(x)]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s	first	last
                            a	2	2
                            b	1	3
                            """);
            assertQuery("SELECT ts, s, count() FROM t WHERE ts IN '2024-01-01' SAMPLE BY 1d ORDER BY s")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [s]
                                Async Stream Group By workers: 1
                                  segmentKey: timestamp_floor_utc('1d',ts)
                                  keys: [ts,s]
                                  keyFunctions: [timestamp_floor_utc('1d',ts)]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [timestamp_floor_utc('1d', ts, null, '00:00', null) AS ts, s]
                                  values: [count()]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            ts	s	count
                            2024-01-01T00:00:00.000000Z	a	1
                            2024-01-01T00:00:00.000000Z	b	2
                            """);
            assertQuery("WITH q AS (SELECT s, count() c FROM t WHERE ts IN '2024-01-01' GROUP BY s) SELECT * FROM q ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [count() AS c]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s	c
                            a	1
                            b	2
                            """);
            assertQuery("SELECT s, count() FROM t WHERE ts IN '2024-01-01' AND s IN ('a', 'b') GROUP BY s ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: false
                                  keys: [s]
                                  values: [count(*)]
                                    FilterOnValues
                                        Table-order scan
                                            Index forward scan on: s deferred: true
                                              filter: s='b'
                                            Index forward scan on: s deferred: true
                                              filter: s='a'
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |* 2 |   └─Frame Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [count()]
                              2 - filter: s IN ('a', 'b')
                                  intervals: ts in [2024-01-01, 2024-01-02)
                                  selectivity: at least 2 of 3 sampled rows, threshold 1/20
                            """)
                    .returns("""
                            s	count
                            a	1
                            b	2
                            """);
            execute("CREATE TABLE u AS (SELECT * FROM t), INDEX(s) TIMESTAMP(ts)");
            assertQuery("SELECT s, count() FROM u WHERE ts IN '2024-01-01' GROUP BY s ORDER BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                GroupBy vectorized: true workers: 1
                                  keys: [s]
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: u
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Group By        |       |       1 |
                            |* 2 |   └─Interval Scan | u     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [s]
                              1 - keys: [s]
                                  values: [count()]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            s	count
                            a	1
                            b	2
                            """);
        });
    }

    @Test
    public void testAliasedKeyOrderThroughComputedProjectionReachesSymbolIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT s k, x + 1 v FROM t WHERE ts IN '2024-01-01' ORDER BY k, ts LIMIT 2")
                    .noLeakCheck()
                    .withPlan("""
                            SelectedRecord
                                Limit value: 2 skip-rows-max: 0 take-rows-max: 2
                                    VirtualRecord
                                      functions: [s,x+1,ts]
                                        SortedSymbolIndex
                                            Index forward scan on: s
                                              symbolOrder: asc
                                            Interval forward scan on: t
                                              intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Limit            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Projection   |       |       1 |
                            |* 3 |     └─Index Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - limit: 2
                              1 - columns: [k, v]
                              2 - columns: [s AS k, x + 1 AS v, ts]
                              3 - intervals: ts in [2024-01-01, 2024-01-02)
                                  order: s, ts
                            """)
                    .returns("""
                            k	v
                            a	3
                            b	2
                            """);
            assertQuery("SELECT s k, x + 1 v FROM t WHERE ts IN '2024-01-01' ORDER BY k DESC")
                    .noLeakCheck()
                    .withPlan("""
                            VirtualRecord
                              functions: [s,x+1]
                                SortedSymbolIndex
                                    Index forward scan on: s
                                      symbolOrder: desc
                                    Interval forward scan on: t
                                      intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [s AS k, x + 1 AS v]
                              1 - intervals: ts in [2024-01-01, 2024-01-02)
                                  order: s desc, ts
                            """)
                    .returns("""
                            k	v
                            b	2
                            b	4
                            a	3
                            """);
            assertQuery("SELECT x s, s x, x + 1 v FROM t WHERE ts IN '2024-01-01' ORDER BY x")
                    .noLeakCheck()
                    .withPlan("""
                            VirtualRecord
                              functions: [x,s,x+1]
                                SortedSymbolIndex
                                    Index forward scan on: s
                                      symbolOrder: asc
                                    Interval forward scan on: t
                                      intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |* 1 | └─Index Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x AS s, s AS x, x + 1 AS v]
                              1 - intervals: ts in [2024-01-01, 2024-01-02)
                                  order: s, ts
                            """)
                    .returns("""
                            s	x	v
                            2	a	3
                            1	b	2
                            3	b	4
                            """);
            assertQuery("SELECT x s, s x, x + 1 v FROM t WHERE ts IN '2024-01-01' ORDER BY s")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort light
                              keys: [s]
                                VirtualRecord
                                  functions: [x,s,x+1]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |  1 | └─Sort            |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [x AS s, s AS x, x + 1 AS v]
                              1 - keys: [s]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .returns("""
                            s	x	v
                            1	b	2
                            2	a	3
                            3	b	4
                            """);
            assertQuery("SELECT s::STRING k, x + 1 v FROM t WHERE ts IN '2024-01-01' ORDER BY k")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort light
                              keys: [k]
                                VirtualRecord
                                  functions: [s::string,x+1]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [k]
                              1 - columns: [s::STRING AS k, x + 1 AS v]
                              2 - intervals: ts in [2024-01-01, 2024-01-02)
                            """)
                    .returns("""
                            k	v
                            a	3
                            b	2
                            b	4
                            """);
        });
    }

    @Test
    public void testAliasedTimestampOrderThroughComputedProjectionReachesFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT ts k, x + 1 v FROM t WHERE x > 1 ORDER BY k DESC LIMIT 2")
                    .noLeakCheck()
                    .timestampDesc("k")
                    .withPlan("""
                            VirtualRecord
                              functions: [ts,x+1]
                                Async JIT Filter workers: 1
                                  limit: 2
                                  filter: 1<x
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Limit          |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |* 2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - limit: 2
                              1 - columns: [ts AS k, x + 1 AS v]
                              2 - filter: x > 1
                                  order: ts desc
                            
                            Note
                              - output ordered by k desc
                            """)
                    .returns("""
                            k	v
                            2024-01-02T00:00:00.000000Z	5
                            2024-01-01T02:00:00.000000Z	4
                            """);
        });
    }

    @Test
    public void testDescendingOrderedInputWindowScansBackward() throws Exception {
        assertMemoryLeak(() -> {
            createWindowTable();
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) a FROM w")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Window
                              functions: [avg(v) over (range between 2000000 preceding and current row)]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: w
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | w     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, v, a]
                              1 - functions: [avg(v) AS a]
                                  order by: [ts desc]
                                  frame: range between 2s preceding and current row
                              2 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	10.0
                            2024-01-01T00:00:08.000000Z	9.0	9.5
                            2024-01-01T00:00:07.000000Z	8.0	9.0
                            2024-01-01T00:00:06.000000Z	7.0	8.0
                            2024-01-01T00:00:05.000000Z	6.0	7.0
                            2024-01-01T00:00:04.000000Z	5.0	6.0
                            2024-01-01T00:00:03.000000Z	4.0	5.0
                            2024-01-01T00:00:02.000000Z	3.0	4.0
                            2024-01-01T00:00:01.000000Z	2.0	3.0
                            2024-01-01T00:00:00.000000Z	1.0	2.0
                            """);
            final String firstRows = """
                    ts	v	a
                    2024-01-01T00:00:00.000000Z	1.0	2.0
                    2024-01-01T00:00:01.000000Z	2.0	3.0
                    2024-01-01T00:00:02.000000Z	3.0	4.0
                    """;
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) a FROM w WHERE ts IN '2024-01-01' ORDER BY v LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 3
                              keys: [v]
                                Window
                                  functions: [avg(v) over (range between 2000000 preceding and current row)]
                                    PageFrame
                                        Row backward scan
                                        Interval backward scan on: w
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Top K               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Window          |       |       1 |
                            |* 3 |     └─Interval Scan | w     |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [v]
                                  limit: 3
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts desc]
                                  frame: range between 2s preceding and current row
                              3 - intervals: ts in [2024-01-01, 2024-01-02)
                                  order: ts desc
                            """)
                    .returns(firstRows);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) a FROM w WHERE ts IN '2024-01-01' ORDER BY ts LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(firstRows);
        });
    }

    @Test
    public void testChainedTimestampShiftsKeepSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('1970-01-01T00:00:00.000000Z'), ('1970-01-01T00:00:00.000010Z')");
            final String expected = """
                    v
                    -9223372036854775806
                    9223372036854775800
                    """;
            assertQuery("SELECT x::LONG v FROM (SELECT (ts + 4_611_686_018_427_387_900L) + 4_611_686_018_427_387_900L AS x FROM t ORDER BY x)")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [x::long]
                                Encode sort light
                                  keys: [x]
                                    VirtualRecord
                                      functions: [ts+4611686018427387900L+4611686018427387900L]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Sort           |       |       1 |
                            |  2 |   └─Projection   |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [x::LONG AS v]
                              1 - keys: [x]
                              2 - columns: [ts + 4611686018427387900 + 4611686018427387900 AS x]
                            """)
                    .returns(expected);
            assertQuery("SELECT y::LONG v FROM (SELECT x + 4_611_686_018_427_387_900L AS y FROM (SELECT ts + 4_611_686_018_427_387_900L AS x FROM t) ORDER BY y)")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [y::long]
                                Encode sort light
                                  keys: [y]
                                    VirtualRecord
                                      functions: [x+4611686018427387900L]
                                        VirtualRecord
                                          functions: [ts+4611686018427387900L]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Sort             |       |       1 |
                            |  2 |   └─Projection     |       |       1 |
                            |  3 |     └─Projection   |       |       1 |
                            |  4 |       └─Table Scan | t     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [y::LONG AS v]
                              1 - keys: [y]
                              2 - columns: [x + 4611686018427387900 AS y]
                              3 - columns: [ts + 4611686018427387900 AS x]
                            """)
                    .returns(expected);
            assertQuery("SELECT y FROM (SELECT x + 1000L AS y FROM (SELECT ts + 1000L AS x FROM t) ORDER BY y)")
                    .noLeakCheck()
                    .timestamp("y")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [x+1000L]
                                VirtualRecord
                                  functions: [ts+1000L]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [x + 1000 AS y]
                              1 - columns: [ts + 1000 AS x]
                            
                            Note
                              - output ordered by y
                            """)
                    .returns("""
                            y
                            1970-01-01T00:00:00.002000Z
                            1970-01-01T00:00:00.002010Z
                            """);
        });
    }

    @Test
    public void testDescendingScanThroughProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT ts, v FROM (SELECT ts, x + 1 v FROM t) ORDER BY ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [ts,x+1]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [ts, x + 1 AS v]
                              1 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	v
                            2024-01-02T00:00:00.000000Z	5
                            2024-01-01T02:00:00.000000Z	4
                            2024-01-01T01:00:00.000000Z	3
                            2024-01-01T00:00:00.000000Z	2
                            """);
        });
    }

    @Test
    public void testJoinSlaveDoesNotScanBackward() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT a.x, b.x bx FROM t a JOIN (SELECT * FROM t ORDER BY ts DESC) b ON a.s = b.s ORDER BY a.x, bx")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [x, bx]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.s=a.s
                                      symbolKeyJoin: true
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                        Hash
                                            SelectedRecord
                                                Encode sort light
                                                  keys: [ts desc]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |  3 |     ├─Table Scan     | t     |       1 |
                            |  4 |     └─Hash Build     |       |       1 |
                            |  5 |       └─Projection   |       |       1 |
                            |  6 |         └─Table Scan | t     |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [x, bx]
                              1 - columns: [a.x, b.x AS bx]
                              2 - condition: a.s = b.s
                              5 - columns: [s, x]
                            """)
                    .returns("""
                            x	bx
                            1	1
                            1	3
                            2	2
                            2	4
                            3	1
                            3	3
                            4	2
                            4	4
                            """);
        });
    }

    @Test
    public void testKeyOrderOverAggregateOfRenamedInput() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT k, sum(v) FROM (SELECT s k, x v FROM t WHERE x < 4) ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k	sum
                            a	2
                            b	4
                            """);
        });
    }

    @Test
    public void testKeyOrderThroughProjectionReachesSymbolIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT s, x FROM (SELECT s, x, ts FROM t WHERE ts IN '2024-01-01') ORDER BY s")
                    .noLeakCheck()
                    .withPlan("""
                            SortedSymbolIndex
                                Index forward scan on: s
                                  symbolOrder: asc
                                Interval forward scan on: t
                                  intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Index Scan | t     |       1 |
                            -------------------------------------
                            
                              0 - intervals: ts in [2024-01-01, 2024-01-02)
                                  order: s, ts
                            """)
                    .returns("""
                            s	x
                            a	2
                            b	1
                            b	3
                            """);
        });
    }

    @Test
    public void testLimitThroughProjectionReachesFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT ts, x FROM (SELECT ts, x FROM t WHERE x > 1) ORDER BY ts DESC LIMIT 2")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .withPlan("""
                            Async JIT Filter workers: 1
                              limit: 2
                              filter: 1<x
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - limit: 2
                              1 - filter: x > 1
                                  order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	x
                            2024-01-02T00:00:00.000000Z	4
                            2024-01-01T02:00:00.000000Z	3
                            """);
        });
    }

    @Test
    public void testNonFusedFilterOrderedByKeyReadsPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT * FROM (SELECT s, x, x * 2 xx FROM t WHERE ts IN '2024-01-01') WHERE xx > 2 ORDER BY s")
                    .noLeakCheck()
                    .withPlanContaining("Encode sort light", "Filter filter: 2<xx", "PageFrame", "Interval forward scan on: t")
                    .withBatchPlanContaining("Sort", "Interval Scan", "filter: x * 2 > 2")
                    .returns("""
                            s	x	xx
                            a	2	4
                            b	3	6
                            """);
            assertQuery("SELECT * FROM (SELECT s, x, x * 2 xx FROM t WHERE ts IN '2024-01-01') WHERE xx > 2 ORDER BY s DESC LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Filter filter: 2<xx", "PageFrame", "Interval forward scan on: t")
                    .withBatchPlanContaining("Top K", "Interval Scan", "filter: x * 2 > 2")
                    .returns("""
                            s	x	xx
                            b	3	6
                            """);
        });
    }

    @Test
    public void testOrderedInputWindowReadsIndexInTimestampOrder() throws Exception {
        assertMemoryLeak(() -> {
            createWindowTable();
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w WHERE s IN ('S1', 'S2')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Window
                              functions: [avg(v) over (range between 2000000 preceding and current row)]
                                FilterOnValues
                                    Table-order scan
                                        Index forward scan on: s deferred: true
                                          filter: s='S2'
                                        Index forward scan on: s deferred: true
                                          filter: s='S1'
                                    Frame forward scan on: w
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |* 2 |   └─Frame Scan | w     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, v, a]
                              1 - functions: [avg(v) AS a]
                                  order by: [ts]
                                  frame: range between 2s preceding and current row
                              2 - filter: s IN ('S1', 'S2')
                                  selectivity: at least 4 of 10 sampled rows, threshold 1/20
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:00.000000Z	1.0	1.0
                            2024-01-01T00:00:01.000000Z	2.0	1.5
                            2024-01-01T00:00:03.000000Z	4.0	3.0
                            2024-01-01T00:00:04.000000Z	5.0	4.5
                            2024-01-01T00:00:06.000000Z	7.0	6.0
                            2024-01-01T00:00:07.000000Z	8.0	7.5
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            """);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w WHERE s IN ('S1', 'S2') ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            2024-01-01T00:00:07.000000Z	8.0	7.5
                            2024-01-01T00:00:06.000000Z	7.0	6.0
                            """);
        });
    }

    @Test
    public void testOrderedInputWindowUnderDescendingOrderScansForward() throws Exception {
        assertMemoryLeak(() -> {
            createWindowTable();
            final String expected = """
                    ts	v	a
                    2024-01-01T00:00:09.000000Z	10.0	9.0
                    2024-01-01T00:00:08.000000Z	9.0	8.0
                    2024-01-01T00:00:07.000000Z	8.0	7.0
                    """;
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 3 partiallySorted: true
                              keys: [ts desc]
                                Window
                                  functions: [avg(v) over (range between 2000000 preceding and current row)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: w
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Top K            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |  3 |     └─Table Scan | w     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [ts desc]
                                  limit: 3
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts]
                                  frame: range between 2s preceding and current row
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns(expected);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY 1 DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT ts, v, avg(v) OVER w1 a FROM w WINDOW w1 AS (ORDER BY ts RANGE 2 SECONDS PRECEDING) ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery("WITH q AS (SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w) SELECT * FROM q ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT * FROM (SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w) ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT ts t2, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY t2 DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("t2")
                    .expectSize()
                    .returns("""
                            t2	v	a
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            2024-01-01T00:00:08.000000Z	9.0	8.0
                            2024-01-01T00:00:07.000000Z	8.0	7.0
                            """);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w WHERE v > 3 ORDER BY ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            2024-01-01T00:00:08.000000Z	9.0	8.0
                            2024-01-01T00:00:07.000000Z	8.0	7.0
                            2024-01-01T00:00:06.000000Z	7.0	6.0
                            2024-01-01T00:00:05.000000Z	6.0	5.0
                            2024-01-01T00:00:04.000000Z	5.0	4.5
                            2024-01-01T00:00:03.000000Z	4.0	4.0
                            """);
            assertQuery("""
                    SELECT ts, sum(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) sm,
                        count(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) c,
                        first_value(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) f,
                        max(v) OVER (PARTITION BY s ORDER BY ts RANGE 5 SECONDS PRECEDING) mx,
                        stddev_samp(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) sd,
                        last_value(v) OVER (ORDER BY ts) l
                    FROM w ORDER BY ts DESC LIMIT 3""")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts	sm	c	f	mx	sd	l
                            2024-01-01T00:00:09.000000Z	27.0	3	8.0	10.0	1.0	10.0
                            2024-01-01T00:00:08.000000Z	24.0	3	7.0	9.0	1.0	9.0
                            2024-01-01T00:00:07.000000Z	21.0	3	6.0	8.0	1.0	8.0
                            """);
        });
    }

    @Test
    public void testOrderedInputWindowUnderMultiKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            createWindowTable();
            final String lastRows = """
                    ts	v	a
                    2024-01-01T00:00:09.000000Z	10.0	9.0
                    2024-01-01T00:00:08.000000Z	9.0	8.0
                    2024-01-01T00:00:07.000000Z	8.0	7.0
                    """;
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY ts DESC, v LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 3 partiallySorted: true
                              keys: [ts desc, v]
                                Window
                                  functions: [avg(v) over (range between 2000000 preceding and current row)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: w
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Top K            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |  3 |     └─Table Scan | w     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [ts desc, v]
                                  limit: 3
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts]
                                  frame: range between 2s preceding and current row
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns(lastRows);
            assertQuery("SELECT ts, v, avg(v) OVER w1 a FROM w WINDOW w1 AS (ORDER BY ts RANGE 2 SECONDS PRECEDING) ORDER BY ts DESC, v LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(lastRows);
            assertQuery("WITH q AS (SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w) SELECT * FROM q ORDER BY ts DESC, v LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(lastRows);
            assertQuery("SELECT * FROM (SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w) ORDER BY v DESC, ts LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns(lastRows);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY ts, v LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:00.000000Z	1.0	1.0
                            2024-01-01T00:00:01.000000Z	2.0	1.5
                            2024-01-01T00:00:02.000000Z	3.0	2.0
                            """);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts RANGE 2 SECONDS PRECEDING) a FROM w WHERE v > 3 ORDER BY v DESC, ts DESC")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [v desc, ts desc]
                                Window
                                  functions: [avg(v) over (range between 2000000 preceding and current row)]
                                    Async JIT Filter workers: 1
                                      filter: 3<v
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: w
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |* 3 |     └─Table Scan | w     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [v desc, ts desc]
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts]
                                  frame: range between 2s preceding and current row
                              3 - filter: v > 3
                            """)
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            2024-01-01T00:00:08.000000Z	9.0	8.0
                            2024-01-01T00:00:07.000000Z	8.0	7.0
                            2024-01-01T00:00:06.000000Z	7.0	6.0
                            2024-01-01T00:00:05.000000Z	6.0	5.0
                            2024-01-01T00:00:04.000000Z	5.0	4.5
                            2024-01-01T00:00:03.000000Z	4.0	4.0
                            """);
            assertQuery("""
                    SELECT s, ts, avg(v) OVER (PARTITION BY s ORDER BY ts RANGE 3 SECONDS PRECEDING) a,
                        avg(v) OVER (PARTITION BY s ORDER BY ts ROWS 1 PRECEDING) r
                    FROM w ORDER BY s, ts DESC""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [s, ts desc]
                                Window
                                  functions: [avg(v) over (partition by [s] range between 3000000 preceding and current row),avg(v) over (partition by [s] rows between 1 preceding and current row)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: w
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |  3 |     └─Table Scan | w     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [s, ts desc]
                              1 - columns: [s, ts, a, r]
                              2 - functions: [avg(v) AS a]
                                  partition by: [s]
                                  order by: [ts]
                                  frame: range between 3s preceding and current row
                                  functions: [avg(v) AS r]
                                  partition by: [s]
                                  order by: [ts]
                                  frame: rows between 1 preceding and current row
                            """)
                    .returns("""
                            s	ts	a	r
                            S0	2024-01-01T00:00:08.000000Z	7.5	7.5
                            S0	2024-01-01T00:00:05.000000Z	4.5	4.5
                            S0	2024-01-01T00:00:02.000000Z	3.0	3.0
                            S1	2024-01-01T00:00:09.000000Z	8.5	8.5
                            S1	2024-01-01T00:00:06.000000Z	5.5	5.5
                            S1	2024-01-01T00:00:03.000000Z	2.5	2.5
                            S1	2024-01-01T00:00:00.000000Z	1.0	1.0
                            S2	2024-01-01T00:00:07.000000Z	6.5	6.5
                            S2	2024-01-01T00:00:04.000000Z	3.5	3.5
                            S2	2024-01-01T00:00:01.000000Z	2.0	2.0
                            """);
            assertQuery("""
                    SELECT ts, v, sum(v) OVER w1 sm, count(v) OVER w1 c, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) r,
                        row_number() OVER (ORDER BY ts) rn
                    FROM w WINDOW w1 AS (ORDER BY ts RANGE 2 SECONDS PRECEDING) ORDER BY ts DESC, v LIMIT 3""")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            ts	v	sm	c	r	rn
                            2024-01-01T00:00:09.000000Z	10.0	27.0	3	9.0	10
                            2024-01-01T00:00:08.000000Z	9.0	24.0	3	8.0	9
                            2024-01-01T00:00:07.000000Z	8.0	21.0	3	7.0	8
                            """);
            assertQuery("""
                    SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) ad, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) r
                    FROM w ORDER BY ts, v LIMIT 4""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 4
                              keys: [ts, v]
                                CachedWindowLight
                                  orderedFunctions: [[ts] => [avg(v) over ( rows between 2 preceding and current row)]]
                                  unorderedFunctions: [avg(v) over (range between 2000000 preceding and current row)]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: w
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Top K             |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | w     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [ts, v]
                                  limit: 4
                              1 - columns: [ts, v, ad, r]
                              2 - functions: [avg(v) AS ad]
                                  order by: [ts desc]
                                  frame: range between 2s preceding and current row
                                  functions: [avg(v) AS r]
                                  order by: [ts]
                                  frame: rows between 2 preceding and current row
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts	v	ad	r
                            2024-01-01T00:00:00.000000Z	1.0	2.0	1.0
                            2024-01-01T00:00:01.000000Z	2.0	3.0	1.5
                            2024-01-01T00:00:02.000000Z	3.0	4.0	2.0
                            2024-01-01T00:00:03.000000Z	4.0	5.0	3.0
                            """);
            assertQuery("""
                    SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) ad, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) r
                    FROM w ORDER BY v DESC, ts""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts	v	ad	r
                            2024-01-01T00:00:09.000000Z	10.0	10.0	9.0
                            2024-01-01T00:00:08.000000Z	9.0	9.5	8.0
                            2024-01-01T00:00:07.000000Z	8.0	9.0	7.0
                            2024-01-01T00:00:06.000000Z	7.0	8.0	6.0
                            2024-01-01T00:00:05.000000Z	6.0	7.0	5.0
                            2024-01-01T00:00:04.000000Z	5.0	6.0	4.0
                            2024-01-01T00:00:03.000000Z	4.0	5.0	3.0
                            2024-01-01T00:00:02.000000Z	3.0	4.0	2.0
                            2024-01-01T00:00:01.000000Z	2.0	3.0	1.5
                            2024-01-01T00:00:00.000000Z	1.0	2.0	1.0
                            """);
        });
    }

    @Test
    public void testPostingIndexDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO p VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-01T01:00:00.000000Z', 'B'),
                        ('2024-01-02T00:00:00.000000Z', 'A')
                    """);
            assertQuery("SELECT DISTINCT sym FROM p")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            PostingIndex op: distinct on: sym
                                Frame forward scan on: p
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Distinct Index Scan | p     |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [sym]
                            """)
                    .returns("""
                            sym
                            A
                            B
                            """);
        });
    }

    @Test
    public void testTimeSeriesJoinDropsDescendingOrderUnderRandomFilter() throws Exception {
        assertMemoryLeak(() -> {
            createSequenceTable();
            execute("CREATE TABLE u AS (SELECT x y, timestamp_sequence(500_000, 2_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setRandom(new Rnd());
            try {
                // rnd_int() draws a different value on each read
                assertQuery("SELECT sum(x), sum(y) FROM (SELECT x, ts FROM (SELECT x, ts FROM t ORDER BY ts DESC) WHERE rnd_int(0, 1, 0) = 1) a ASOF JOIN u b")
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------------------
                                | Id | Operation                | Table | Workers |
                                ---------------------------------------------------
                                |  0 | Group By                 |       |       1 |
                                |  1 | └─Asof Join Frame Lookup |       |       1 |
                                |* 2 |   ├─Filter               |       |       1 |
                                |  3 |   │ └─Table Scan         | t     |       1 |
                                |  4 |   └─Table Scan           | u     |       1 |
                                ---------------------------------------------------
                                
                                  0 - values: [sum(a.x), sum(b.y) AS sum1]
                                  2 - filter: rnd_int(0, 1, 0) = 1
                                """)
                        .assertsPlan("""
                                GroupBy vectorized: false
                                  values: [sum(a.x),sum(b.y)]
                                    AsOf Join Fast
                                        Async Filter workers: 1
                                          filter: rnd_int(0,1,0)=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: u
                                """);
                assertQuery("SELECT sum(x), sum(y) FROM (SELECT x, ts FROM (SELECT x, ts FROM t ORDER BY ts DESC) WHERE rnd_int(0, 1, 0) = 1) a ASOF JOIN u b")
                        .noLeakCheck()
                        .returnsOnce("""
                                sum	sum1
                                16	7
                                """);
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowDropsSubQueryOrderUnlessAFunctionReadsIt() throws Exception {
        // row_number() without ORDER BY numbers the rows in the order the sub-query sorts them, so its sort stays;
        // sum() over the whole partition reads the rows as a set, so the outer ORDER BY makes its sort useless.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A', 3.0),
                        ('2024-01-01T00:00:01.000000Z', 'A', 1.0),
                        ('2024-01-01T00:00:02.000000Z', 'B', 2.0),
                        ('2024-01-01T00:00:03.000000Z', 'A', 2.5)
                    """);
            assertQuery("SELECT ts, k, v, row_number() OVER (PARTITION BY k) rn FROM (SELECT * FROM p ORDER BY v) ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts]
                                Window
                                  functions: [row_number() over (partition by [k])]
                                    Encode sort light
                                      keys: [v]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: p
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Window         |       |       1 |
                            |  3 |     └─Sort         |       |       1 |
                            |  4 |       └─Table Scan | p     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [ts]
                              1 - columns: [ts, k, v, rn]
                              2 - functions: [row_number() AS rn]
                                  partition by: [k]
                                  frame: range between unbounded preceding and current row
                              3 - keys: [v]
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tk\tv\trn
                            2024-01-01T00:00:00.000000Z\tA\t3.0\t3
                            2024-01-01T00:00:01.000000Z\tA\t1.0\t1
                            2024-01-01T00:00:02.000000Z\tB\t2.0\t1
                            2024-01-01T00:00:03.000000Z\tA\t2.5\t2
                            """);
            assertQuery("SELECT ts, k, v, sum(v) OVER (PARTITION BY k) s FROM (SELECT * FROM p ORDER BY v) ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            CachedWindowLight
                              unorderedFunctions: [sum(v) over (partition by [k])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: p
                            """)
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Projection      |       |       1 |
                            |  1 | └─Cached Window |       |       1 |
                            |  2 |   └─Table Scan  | p     |       1 |
                            ------------------------------------------
                            
                              0 - columns: [ts, k, v, s]
                              1 - functions: [sum(v) AS s]
                                  partition by: [k]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tk\tv\ts
                            2024-01-01T00:00:00.000000Z\tA\t3.0\t6.5
                            2024-01-01T00:00:01.000000Z\tA\t1.0\t6.5
                            2024-01-01T00:00:02.000000Z\tB\t2.0\t2.0
                            2024-01-01T00:00:03.000000Z\tA\t2.5\t6.5
                            """);
        });
    }

    @Test
    public void testWindowOfReducedCallPassesItsOrderToAnotherCall() throws Exception {
        // last_value() keeps its ORDER BY ts DESC requirement (WindowCallReduction was removed), so calls sharing
        // that order stream backward together and ties of a sort come in the order of that scan on both engines.
        assertMemoryLeak(() -> {
            createWindowTable();
            assertQuery("SELECT ts, v, rank() OVER (ORDER BY ts DESC) r, last_value(v) OVER (ORDER BY ts DESC) l FROM w WHERE v > 7")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |* 2 |   └─Table Scan | w     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, v, r, l]
                              1 - functions: [rank() AS r, last_value(v) AS l]
                                  order by: [ts desc]
                                  frame: range between unbounded preceding and current row
                              2 - filter: v > 7
                                  order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	v	r	l
                            2024-01-01T00:00:09.000000Z	10.0	1	10.0
                            2024-01-01T00:00:08.000000Z	9.0	2	9.0
                            2024-01-01T00:00:07.000000Z	8.0	3	8.0
                            """);
            // the newest row of each symbol has rank 1, and a scan from the newest row on meets S1, S0 and S2 in this order
            assertQuery("""
                    SELECT v, s, rank() OVER (PARTITION BY s ORDER BY ts DESC) r, last_value(v) OVER (PARTITION BY s ORDER BY ts DESC) l
                    FROM w ORDER BY r LIMIT 3""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v	s	r	l
                            10.0	S1	1	10.0
                            9.0	S0	1	9.0
                            8.0	S2	1	8.0
                            """);
            // conflicting ORDERED_INPUT directions drop the backward scan, while non-conflicting calls keep the
            // backward scan that last_value(v) OVER (ORDER BY ts DESC) requires
            withQueryEngine(QueryEngine.BATCH, () -> {
                assertQuery("SELECT v, last_value(v) OVER (ORDER BY ts DESC) l, last_value(v) OVER (ORDER BY ts) m, rank() OVER (ORDER BY ts DESC) r FROM w")
                        .noLeakCheck()
                        .assertsPlanNotContaining("order: ts desc");
                for (String others : new String[]{
                        "rank() OVER (ORDER BY ts DESC, v) r",
                        "rank() OVER (ORDER BY ts) r",
                        "rank() OVER (ORDER BY v DESC) r"
                }) {
                    assertQuery("SELECT v, last_value(v) OVER (ORDER BY ts DESC) l, " + others + " FROM w")
                            .noLeakCheck()
                            .assertsPlanContaining("order: ts desc");
                }
                // a call that requires the order itself does so alongside last_value()
                assertQuery("""
                        SELECT v, last_value(v) OVER (ORDER BY ts DESC) l, rank() OVER (ORDER BY ts DESC) r,
                        avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) a FROM w""")
                        .noLeakCheck()
                        .assertsPlanContaining("order: ts desc");
            });
        });
    }

    @Test
    public void testWindowWithoutOrderedInputUnderDescendingOrderScansBackward() throws Exception {
        assertMemoryLeak(() -> {
            createWindowTable();
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM w ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                CachedWindowLight
                                  orderedFunctions: [[ts] => [avg(v) over ( rows between 2 preceding and current row)]]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: w
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Limit             |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | w     |       1 |
                            --------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts]
                                  frame: rows between 2 preceding and current row
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	9.0
                            2024-01-01T00:00:08.000000Z	9.0	8.0
                            2024-01-01T00:00:07.000000Z	8.0	7.0
                            """);
            assertQuery("SELECT ts, v, avg(v) OVER (ORDER BY ts DESC RANGE 2 SECONDS PRECEDING) a FROM w ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: 3 skip-rows: 0 take-rows: 3
                                Window
                                  functions: [avg(v) over (range between 2000000 preceding and current row)]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: w
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Limit            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |  3 |     └─Table Scan | w     |       1 |
                            -------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [ts, v, a]
                              2 - functions: [avg(v) AS a]
                                  order by: [ts desc]
                                  frame: range between 2s preceding and current row
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            ts	v	a
                            2024-01-01T00:00:09.000000Z	10.0	10.0
                            2024-01-01T00:00:08.000000Z	9.0	9.5
                            2024-01-01T00:00:07.000000Z	8.0	9.0
                            """);
            assertQuery("SELECT ts, v, avg(v, 'second', 2) OVER (ORDER BY ts) e FROM w ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Limit             |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | w     |       1 |
                            --------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [ts, v, e]
                              2 - functions: [avg(v, 'second', 2) AS e]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .assertsPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                CachedWindowLight
                                  orderedFunctions: [[ts] => [avg(v, 'second', 2.0) over (rows between unbounded preceding and current row)]]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: w
                            """);
        });
    }

    @Test
    public void testWindowAndProjectionDropTimestampTheirInputLoses() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_a (ts TIMESTAMP, x INT) TIMESTAMP(ts)");
            execute("CREATE TABLE tab_b (y INT, z INT)");
            execute("CREATE TABLE tab_c (x INT, y INT, z INT)");
            execute("CREATE TABLE t1 (ts TIMESTAMP, v DOUBLE)");
            execute("""
                    INSERT INTO tab_a VALUES
                    ('2024-01-01T00:00:01.000000Z', 1),
                    ('2024-01-01T00:00:02.000000Z', 2),
                    ('2024-01-01T00:00:03.000000Z', 3)
                    """);
            execute("INSERT INTO tab_b VALUES (10, 100), (20, 200), (10, 200)");
            execute("INSERT INTO tab_c VALUES (1, 10, 100), (2, 20, 200), (3, 10, 200), (1, 20, 200)");
            execute("""
                    INSERT INTO t1 VALUES
                    ('2024-01-01T00:00:02.000000Z', 3.0),
                    ('2024-01-01T00:00:00.000000Z', 1.0),
                    ('2024-01-01T00:00:01.000000Z', 2.0)
                    """);
            final String overReorderedJoin = """
                    SELECT ts, s FROM (
                        SELECT tab_a.ts, sum(tab_b.y) OVER (PARTITION BY tab_a.x) s
                        FROM tab_a CROSS JOIN tab_b CROSS JOIN tab_c
                        WHERE tab_a.x = tab_c.x AND tab_b.y = tab_c.y AND tab_b.z = tab_c.z
                    )
                    ORDER BY s, ts
                    """;
            assertNoForwardedTimestampWithoutInput(overReorderedJoin);
            assertQuery(overReorderedJoin)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Frame forward scan on: tab_c")
                    .withBatchPlanContaining("Table Scan", "tab_c")
                    .returns("""
                            ts	s
                            2024-01-01T00:00:03.000000Z	10.0
                            2024-01-01T00:00:02.000000Z	20.0
                            2024-01-01T00:00:01.000000Z	30.0
                            2024-01-01T00:00:01.000000Z	30.0
                            """);
            final String overDroppedSort = """
                    SELECT ts, r FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY v DESC) r FROM (SELECT ts, v FROM t1 ORDER BY ts)
                    )
                    ORDER BY ts
                    """;
            assertNoForwardedTimestampWithoutInput(overDroppedSort);
            assertQuery(overDroppedSort)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("keys: [ts]")
                    .withBatchPlanContaining("Sort", "keys: [ts]")
                    .returns("""
                            ts	r
                            2024-01-01T00:00:00.000000Z	3
                            2024-01-01T00:00:01.000000Z	2
                            2024-01-01T00:00:02.000000Z	1
                            """);
        });
    }

    @Test
    public void testNonDesignatedTimestampShiftKeepsSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS)");
            execute("INSERT INTO t_ns VALUES ('2024-01-01T00:00:00.000000000Z'), ('1677-09-22T00:00:00.000000000Z')");
            assertQuery("SELECT d::LONG v FROM (SELECT dateadd('d', -10, ts) AS d FROM (SELECT ts FROM t_ns ORDER BY ts LIMIT 100) ORDER BY d)")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [d::long]
                                Encode sort light
                                  keys: [d]
                                    VirtualRecord
                                      functions: [dateadd('d',-10,ts)]
                                        Async Top K lo: 100 workers: 1
                                          filter: null
                                          keys: [ts]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t_ns
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Sort             |       |       1 |
                            |  2 |   └─Projection     |       |       1 |
                            |  3 |     └─Top K        |       |       1 |
                            |  4 |       └─Table Scan | t_ns  |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [d::LONG AS v]
                              1 - keys: [d]
                              2 - columns: [dateadd('d', -10, ts) AS d]
                              3 - keys: [ts]
                                  limit: 100
                            """)
                    .returns("""
                            v
                            1703203200000000000
                            9222593673709551616
                            """);
        });
    }

    @Test
    public void testSingleShiftOfDesignatedTimestampElidesSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_ns VALUES ('1970-01-01T00:00:00.000000000Z'), ('2024-01-01T00:00:00.000000000Z')");
            assertQuery("SELECT d FROM (SELECT dateadd('d', -10, ts) AS d FROM (SELECT ts FROM t_ns ORDER BY ts LIMIT 100) ORDER BY d)")
                    .noLeakCheck()
                    .timestamp("d")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [dateadd('d',-10,ts)]
                                Limit value: 100 skip-rows: 0 take-rows: 2
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t_ns
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |  2 |   └─Table Scan | t_ns  |       1 |
                            -----------------------------------------
                            
                              0 - columns: [dateadd('d', -10, ts) AS d]
                              1 - limit: 100
                            
                            Note
                              - output ordered by d
                            """)
                    .returns("""
                            d
                            1969-12-22T00:00:00.000000000Z
                            2023-12-22T00:00:00.000000000Z
                            """);
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('1970-01-01T00:00:00.000000Z'), ('9999-12-31T23:59:59.999999Z')");
            assertQuery("SELECT ts - 1000L x FROM t ORDER BY x DESC")
                    .noLeakCheck()
                    .timestampDesc("x")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [ts-1000L]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [ts - 1000 AS x]
                              1 - order: ts desc
                            
                            Note
                              - output ordered by x desc
                            """)
                    .returns("""
                            x
                            9999-12-31T23:59:59.998999Z
                            1969-12-31T23:59:59.999000Z
                            """);
        });
    }

    @Test
    public void testTimestampCeilOfDesignatedTimestampElidesSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T10:00:00.000000Z'), ('2024-03-05T00:00:01.000000Z')");
            assertQuery("SELECT timestamp_ceil('d', ts) + 1000L c FROM t ORDER BY c")
                    .noLeakCheck()
                    .timestamp("c")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [timestamp_ceil('d',ts)+1000L]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [timestamp_ceil('d', ts) + 1000 AS c]
                            
                            Note
                              - output ordered by c
                            """)
                    .returns("""
                            c
                            2024-01-02T00:00:00.001000Z
                            2024-03-06T00:00:00.001000Z
                            """);
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_ns VALUES ('2024-01-01T10:20:00.000000000Z'), ('2024-01-01T11:00:00.000000001Z')");
            assertQuery("SELECT timestamp_ceil('h', ts) c FROM t_ns ORDER BY c DESC")
                    .noLeakCheck()
                    .timestampDesc("c")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [timestamp_ceil('h',ts)]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t_ns
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t_ns  |       1 |
                            ---------------------------------------
                            
                              0 - columns: [timestamp_ceil('h', ts) AS c]
                              1 - order: ts desc
                            
                            Note
                              - output ordered by c desc
                            """)
                    .returns("""
                            c
                            2024-01-01T12:00:00.000000000Z
                            2024-01-01T11:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testTimestampCeilOverUnprovenShiftKeepsSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T10:00:00.000000Z'), ('2024-01-02T10:00:00.000000Z')");
            assertQuery("SELECT c::LONG v FROM (SELECT timestamp_ceil('d', ts + 9_000_000_000_000_000_000L) c FROM t ORDER BY c)")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [c::long]
                                Encode sort light
                                  keys: [c]
                                    VirtualRecord
                                      functions: [timestamp_ceil('d',ts+9000000000000000000L)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Sort           |       |       1 |
                            |  2 |   └─Projection   |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [c::LONG AS v]
                              1 - keys: [c]
                              2 - columns: [timestamp_ceil('d', ts + 9000000000000000000) AS c]
                            """)
                    .returns("""
                            v
                            9001704182400000000
                            9001704268800000000
                            """);
        });
    }

    @Test
    public void testOuterSortPreservesIntraProjectionAliasOverHiddenSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_alias (a INT)");
            execute("INSERT INTO t_alias VALUES (2), (1)");
            assertQuery("""
                    SELECT * FROM (
                        SELECT a + 1 AS x, x + 2 AS y
                        FROM t_alias
                        ORDER BY a + 3
                    )
                    ORDER BY y
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty
                            2\t4
                            3\t5
                            """);
        });
    }

    private static void assertInputDesignatesForwardedTimestamp(LogicalPlan plan) {
        final int timestampId = plan.getOutput().getTimestampColumnId();
        if (timestampId >= 0
                && (plan instanceof WindowPlan || plan instanceof ProjectPlan project && !project.hasTimestampDeclaration())) {
            Assert.assertTrue(plan.getClass().getSimpleName() + " designates a timestamp its input does not",
                    plan.inputAt(0).getOutput().getTimestampIndex() >= 0);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            assertInputDesignatesForwardedTimestamp(plan.inputAt(i));
        }
    }

    private static void assertNoForwardedTimestampWithoutInput(String sql) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertInputDesignatesForwardedTimestamp(compiler.getPlanForTesting());
            }
        }
    }

    private static void createSequenceTable() throws Exception {
        execute("CREATE TABLE t AS (SELECT x, x % 3 k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'b', 1),
                    ('2024-01-01T01:00:00.000000Z', 'a', 2),
                    ('2024-01-01T02:00:00.000000Z', 'b', 3),
                    ('2024-01-02T00:00:00.000000Z', 'a', 4)
                """);
    }

    private static void createWindowTable() throws Exception {
        execute("CREATE TABLE w AS (SELECT x::DOUBLE v, ('S' || (x % 3))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10)), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR");
    }
}
