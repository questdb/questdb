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
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class TransitiveFilterTest extends AbstractCairoTest {
    @Test
    public void testConstantOrientationAndRuntimeRebinding() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndPlan(
                    query("l.k=1"),
                    "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """
                    ,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan(
                    query("1=l.k"),
                    "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: 1=k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """
                    ,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: 1 = l.k
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan(
                    query("l.k=CAST(1 AS INT)"),
                    "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """
                    ,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan(
                    query("l.k=2-1"),
                    "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """
                    ,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            bindVariableService.setInt(0, 1);
            for (String condition : new String[]{"l.k=$1", "$1=l.k", "l.k=CAST($1 AS INT)"}) {
                final String sql = query(condition);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int value : new int[]{1, 2, Numbers.INT_NULL, 1}) {
                        bindVariableService.setInt(0, value);
                        final String rows = value == 1 ? "lid\trid\n1\t11\n"
                                : value == 2 ? "lid\trid\n2\t12\n" : "lid\trid\n4\t14\n";
                        assertRowsOnly(factory, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testMixedTypeJoinKeysTakeMasterKeyFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_trans_m(k STRING,ks SYMBOL,ts TIMESTAMP)");
            execute("CREATE TABLE lp_trans_s(k SYMBOL INDEX,ks STRING,tn TIMESTAMP_NS,v LONG)");
            execute("INSERT INTO lp_trans_m VALUES ('hit','hit','2024-01-01T00:00:00.000001Z'),('absent','absent','2024-01-02T00:00:00Z')");
            execute("INSERT INTO lp_trans_s VALUES ('hit','hit','2024-01-01T00:00:00.000001Z',1),('miss','miss','2024-01-03T00:00:00Z',2)");
            assertRowsAndPlan("SELECT b.v FROM lp_trans_m a JOIN lp_trans_s b ON a.k=b.k WHERE a.k='hit'",
                    "v\n1\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Async Filter workers: 1
                                      filter: k='hit'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_m
                                    Hash
                                        DeferredSingleSymbolFilterPageFrame
                                            Index forward scan on: k deferred: true
                                              filter: k='hit'
                                            Frame forward scan on: lp_trans_s
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |* 2 |   ├─Table Scan   | lp_trans_m |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |* 4 |     └─Frame Scan | lp_trans_s |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.k = b.k
                              2 - filter: a.k = 'hit'
                              4 - filter: k = 'hit'
                                  selectivity: at least 1 of 2 sampled rows, threshold 1/4
                            """);
            assertRowsAndPlan("SELECT b.v FROM lp_trans_m a JOIN lp_trans_s b ON a.ks=b.ks WHERE a.ks='hit'",
                    "v\n1\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ks=a.ks
                                    Async JIT Filter workers: 1
                                      filter: ks='hit'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_m
                                    Hash
                                        Async Filter workers: 1
                                          filter: ks='hit'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_s
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |* 2 |   ├─Table Scan   | lp_trans_m |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |* 4 |     └─Table Scan | lp_trans_s |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.ks = b.ks
                              2 - filter: a.ks = 'hit'
                              4 - filter: b.ks = 'hit'
                            """);
            assertRowsAndPlan("SELECT b.v FROM lp_trans_m a JOIN lp_trans_s b ON a.ts=b.tn WHERE a.ts='2024-01-01T00:00:00.000001Z'",
                    "v\n1\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.tn=a.ts
                                    Async JIT Filter workers: 1
                                      filter: 2024-01-01T00:00:00.000001Z=ts
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_m
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: 2024-01-01T00:00:00.000001000Z=tn
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_s
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |* 2 |   ├─Table Scan   | lp_trans_m |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |* 4 |     └─Table Scan | lp_trans_s |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.ts = b.tn
                              2 - filter: a.ts = '2024-01-01T00:00:00.000001Z'::TIMESTAMP
                              4 - filter: b.tn = 1704067200000001000::TIMESTAMP_NS
                            """);
            execute("CREATE TABLE lp_trans_n(ts TIMESTAMP_NS,v INT)");
            execute("INSERT INTO lp_trans_n VALUES ('2024-01-01T00:00:00.000000001Z',1)");
            execute("CREATE TABLE lp_trans_u(ts TIMESTAMP,v INT)");
            execute("INSERT INTO lp_trans_u VALUES ('2024-01-01T00:00:00Z',2)");
            assertRowsAndPlan("SELECT b.v FROM lp_trans_n a JOIN lp_trans_u b ON a.ts=b.ts WHERE a.ts='2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS",
                    "v\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    Async Filter workers: 1
                                      filter: 2024-01-01T00:00:00.000000001Z=ts
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_n
                                    Hash
                                        Empty table
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |* 2 |   ├─Table Scan   | lp_trans_n |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |  4 |     └─Empty Scan | lp_trans_u |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.ts = b.ts
                              2 - filter: a.ts = 1704067200000000001::TIMESTAMP_NS
                            """);
            // Microsecond constants outside TIMESTAMP_NS range must not copy onto a TIMESTAMP_NS join key
            // and raise ImplicitCastException when no master row matches.
            assertRowsAndPlan("SELECT b.v FROM lp_trans_m a JOIN lp_trans_s b ON a.ts=b.tn WHERE a.ts='3000-01-01T00:00:00.000000Z'",
                    "v\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.tn=a.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_trans_s
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: 3000-01-01T00:00:00.000000Z=ts
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_m
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |  2 |   ├─Table Scan   | lp_trans_s |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |* 4 |     └─Table Scan | lp_trans_m |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.ts = b.tn
                              4 - filter: a.ts = '3000-01-01T00:00:00.000000Z'::TIMESTAMP
                            """);
            assertRowsAndPlan("SELECT b.v FROM lp_trans_m a JOIN lp_trans_s b ON a.ts=b.tn WHERE a.ts='1600-01-01T00:00:00.000000Z'",
                    "v\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.tn=a.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_trans_s
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: 1600-01-01T00:00:00.000000Z=ts
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_m
                            """,
                    """
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Hash Join      |            |       1 |
                            |  2 |   ├─Table Scan   | lp_trans_s |       1 |
                            |  3 |   └─Hash Build   |            |       1 |
                            |* 4 |     └─Table Scan | lp_trans_m |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [b.v]
                              1 - condition: a.ts = b.tn
                              4 - filter: a.ts = '1600-01-01T00:00:00.000000Z'::TIMESTAMP
                            """);
        });
    }

    @Test
    public void testOriginalFactsPropagateAndSlaveFactsReachMasters() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndPlan(query("r.k=1"), "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan(query("l.k=abs(1)"), "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan(query("l.k=null"), "lid\trid\n4\t14\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |  3 |     ├─Table Scan   | lp_trans_r |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_l |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              5 - filter: l.k IS NULL
                            """);
            assertRowsAndPlan(query("l.k IS NULL"), "lid\trid\n4\t14\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |  3 |     ├─Table Scan   | lp_trans_r |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_l |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              5 - filter: l.k IS NULL
                            """);
            assertRowsAndPlan(query("l.k = NULL"), "lid\trid\n4\t14\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |  3 |     ├─Table Scan   | lp_trans_r |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_l |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              5 - filter: l.k IS NULL
                            """);
            assertRowsAndPlan(query("l.k=null::INT"), "lid\trid\n4\t14\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async Filter workers: 1
                                              filter: k=null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |  3 |     ├─Table Scan   | lp_trans_r |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_l |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              5 - filter: l.k = null
                            """);
            assertRowsAndPlan("SELECT l.id lid,r.id rid FROM (SELECT id,k FROM lp_trans_l WHERE k=1) l "
                            + "JOIN lp_trans_r r ON l.k=r.k ORDER BY lid,rid", "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: k = 1
                              5 - filter: r.k = 1
                            """);
            assertRowsAndPlan("SELECT l.id lid,r.id rid,x.id xid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k JOIN lp_trans_l x ON r.id=x.id+10 "
                            + "WHERE l.k=1 ORDER BY lid,rid,xid", "lid\trid\txid\n1\t11\t1\n",
                    """
                            Encode sort
                              keys: [lid, rid, xid]
                                SelectedRecord
                                    Filter filter: r.id=x.id+10
                                        Cross Join
                                            Hash Join Light
                                              condition: r.k=l.k
                                                Async JIT Filter workers: 1
                                                  filter: k=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_l
                                                Hash
                                                    Async JIT Filter workers: 1
                                                      filter: k=1
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_trans_r
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                            """,
                    """
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Sort                 |            |       1 |
                            |  1 | └─Projection         |            |       1 |
                            |* 2 |   └─Hash Join        |            |       1 |
                            |* 3 |     ├─Hash Join      |            |       1 |
                            |* 4 |     │ ├─Table Scan   | lp_trans_l |       1 |
                            |  5 |     │ └─Hash Build   |            |       1 |
                            |* 6 |     │   └─Table Scan | lp_trans_r |       1 |
                            |  7 |     └─Hash Build     |            |       1 |
                            |  8 |       └─Projection   |            |       1 |
                            |  9 |         └─Table Scan | lp_trans_l |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [lid, rid, xid]
                              1 - columns: [l.id AS lid, r.id AS rid, x.id AS xid]
                              2 - condition: r.id = x.id + 10
                              3 - condition: l.k = r.k
                              4 - filter: l.k = 1
                              6 - filter: r.k = 1
                              8 - columns: [x.id, x.id + 10 AS key]
                            """);
        });
    }

    @Test
    public void testOriginalFactsFollowAlignedJoinKeys() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndPlan("SELECT l.id lid,r.id rid,x.id xid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k JOIN lp_trans_l x ON r.k=x.k "
                            + "WHERE l.k=1 ORDER BY lid,rid,xid", "lid\trid\txid\n1\t11\t1\n",
                    """
                            Encode sort
                              keys: [lid, rid, xid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: x.k=r.k
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Sort                 |            |       1 |
                            |  1 | └─Projection         |            |       1 |
                            |* 2 |   └─Hash Join        |            |       1 |
                            |* 3 |     ├─Hash Join      |            |       1 |
                            |* 4 |     │ ├─Table Scan   | lp_trans_l |       1 |
                            |  5 |     │ └─Hash Build   |            |       1 |
                            |* 6 |     │   └─Table Scan | lp_trans_r |       1 |
                            |  7 |     └─Hash Build     |            |       1 |
                            |* 8 |       └─Table Scan   | lp_trans_l |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [lid, rid, xid]
                              1 - columns: [l.id AS lid, r.id AS rid, x.id AS xid]
                              2 - condition: r.k = x.k
                              3 - condition: l.k = r.k
                              4 - filter: l.k = 1
                              6 - filter: r.k = 1
                              8 - filter: x.k = 1
                            """);
            assertRowsOnly("SELECT l.id lid,r.id rid,x.id xid FROM lp_trans_l l "
                    + "JOIN lp_trans_r r ON r.k=x.k JOIN lp_trans_l x ON l.k=x.k "
                    + "WHERE l.k=1 ORDER BY lid,rid,xid", "lid\trid\txid\n1\t11\t1\n");
            assertRowsAndPlan("SELECT l.id lid,r.id rid,x.id xid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k JOIN lp_trans_l x ON r.k=x.k "
                            + "WHERE r.k=1 ORDER BY lid,rid,xid", "lid\trid\txid\n1\t11\t1\n",
                    """
                            Encode sort
                              keys: [lid, rid, xid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: x.k=r.k
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Sort                 |            |       1 |
                            |  1 | └─Projection         |            |       1 |
                            |* 2 |   └─Hash Join        |            |       1 |
                            |* 3 |     ├─Hash Join      |            |       1 |
                            |* 4 |     │ ├─Table Scan   | lp_trans_l |       1 |
                            |  5 |     │ └─Hash Build   |            |       1 |
                            |* 6 |     │   └─Table Scan | lp_trans_r |       1 |
                            |  7 |     └─Hash Build     |            |       1 |
                            |* 8 |       └─Table Scan   | lp_trans_l |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [lid, rid, xid]
                              1 - columns: [l.id AS lid, r.id AS rid, x.id AS xid]
                              2 - condition: r.k = x.k
                              3 - condition: l.k = r.k
                              4 - filter: l.k = 1
                              6 - filter: r.k = 1
                              8 - filter: x.k = 1
                            """);
        });
    }

    @Test
    public void testOuterJoinFactsNeverFilterThePreservedSide() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_outer_l(id INT,k INT,s STRING)");
            execute("CREATE TABLE lp_outer_r(id INT,k INT,s STRING)");
            execute("INSERT INTO lp_outer_l VALUES (1,1,'a1'),(2,2,'b2'),(4,4,'a4')");
            execute("INSERT INTO lp_outer_r VALUES (11,1,'a1'),(12,2,'b2'),(15,5,'a5')");
            final String leftPreserved = "lid\trid\n1\t11\n2\tnull\n4\tnull\n";
            final String rightPreserved = "lid\trid\nnull\t12\nnull\t15\n1\t11\n";
            final String bothPreserved = "lid\trid\nnull\t12\nnull\t15\n1\t11\n2\tnull\n4\tnull\n";
            final String[] onFacts = {
                    "l.k=r.k AND l.k=1",
                    "l.k=r.k AND l.k=abs(1)",
                    "l.k=r.k AND 1=l.k",
                    "l.k=r.k AND r.k=1",
                    "l.s=r.s AND l.s~'^a'",
                    "l.s=r.s AND r.s~'^a'"
            };
            for (String on : onFacts) {
                assertOuterJoinRows("LEFT", on, "", leftPreserved);
                assertOuterJoinRows("RIGHT", on, "", rightPreserved);
                assertOuterJoinRows("FULL", on, "", bothPreserved);
            }
            final String[][] whereFacts = {
                    {"l.k=r.k", "l.k=1", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n"},
                    {"l.k=r.k", "l.k=abs(1)", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n"},
                    {"l.k=r.k", "l.k=4", "lid\trid\n4\tnull\n", "lid\trid\n", "lid\trid\n4\tnull\n"},
                    {"l.k=r.k", "r.k=5", "lid\trid\n", "lid\trid\nnull\t15\n", "lid\trid\nnull\t15\n"},
                    {"l.k=r.k", "l.k=NULL", "lid\trid\n", "lid\trid\nnull\t15\n", "lid\trid\nnull\t15\n"},
                    {"l.k=r.k", "r.k=NULL", "lid\trid\n4\tnull\n", "lid\trid\n", "lid\trid\n4\tnull\n"},
                    {"l.s=r.s", "l.s~'^a'", "lid\trid\n1\t11\n4\tnull\n", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n4\tnull\n"},
                    {"l.s=r.s", "r.s~'^a'", "lid\trid\n1\t11\n", "lid\trid\nnull\t15\n1\t11\n", "lid\trid\nnull\t15\n1\t11\n"}
            };
            for (String[] fact : whereFacts) {
                assertOuterJoinRows("LEFT", fact[0], " WHERE " + fact[1], fact[2]);
                assertOuterJoinRows("RIGHT", fact[0], " WHERE " + fact[1], fact[3]);
                assertOuterJoinRows("FULL", fact[0], " WHERE " + fact[1], fact[4]);
            }
            // a bind variable holds one value per execution, which may be NULL
            final String[] kinds = {"LEFT", "RIGHT", "FULL"};
            final String[] nullBindRows = {"lid\trid\n", "lid\trid\nnull\t15\n", "lid\trid\nnull\t15\n"};
            final String[] oneBindRows = {"lid\trid\n1\t11\n", "lid\trid\n1\t11\n", "lid\trid\n1\t11\n"};
            for (int i = 0; i < kinds.length; i++) {
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                try (RecordCursorFactory factory = select(outerJoinQuery(kinds[i], "l.k=r.k", " WHERE l.k=$1"))) {
                    Assert.assertEquals(kinds[i], oneBindRows[i], printFactory(factory));
                    bindVariableService.setInt(0, Numbers.INT_NULL);
                    Assert.assertEquals(kinds[i], nullBindRows[i], printFactory(factory));
                }
            }
        });
    }

    @Test
    public void testWhereFactWinsOverOnAndLastFactWinsWithinOrigin() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRowsAndPlan("SELECT l.id lid,r.id rid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k AND l.k=2 WHERE l.k=1 ORDER BY lid,rid", "lid\trid\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: (k=2 and k=1)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 2 AND l.k = 1
                              5 - filter: r.k = 1 AND r.k = 2
                            """);
            assertRowsAndPlan("SELECT l.id lid,r.id rid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k AND l.k=1 AND l.k=2 ORDER BY lid,rid", "lid\trid\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: (k=1 and k=2)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=2
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1 AND l.k = 2
                              5 - filter: r.k = 2 AND r.k = 1
                            """);
            assertRowsAndPlan(query("l.k=1 AND l.k=2"), "lid\trid\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: (k=1 and k=2)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=2
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1 AND l.k = 2
                              5 - filter: r.k = 2 AND r.k = 1
                            """);
            assertRowsAndPlan("SELECT l.id lid,r.id rid,x.id xid FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k AND l.k=2 JOIN lp_trans_l x ON r.k=x.k "
                            + "WHERE l.k=1 ORDER BY lid,rid,xid", "lid\trid\txid\n",
                    """
                            Encode sort
                              keys: [lid, rid, xid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: x.k=r.k
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async JIT Filter workers: 1
                                              filter: (k=2 and k=1)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Sort                 |            |       1 |
                            |  1 | └─Projection         |            |       1 |
                            |* 2 |   └─Hash Join        |            |       1 |
                            |* 3 |     ├─Hash Join      |            |       1 |
                            |* 4 |     │ ├─Table Scan   | lp_trans_l |       1 |
                            |  5 |     │ └─Hash Build   |            |       1 |
                            |* 6 |     │   └─Table Scan | lp_trans_r |       1 |
                            |  7 |     └─Hash Build     |            |       1 |
                            |* 8 |       └─Table Scan   | lp_trans_l |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [lid, rid, xid]
                              1 - columns: [l.id AS lid, r.id AS rid, x.id AS xid]
                              2 - condition: r.k = x.k
                              3 - condition: l.k = r.k
                              4 - filter: l.k = 2 AND l.k = 1
                              6 - filter: r.k = 1 AND r.k = 2
                              8 - filter: x.k = 1 AND x.k = 2
                            """);
        });
    }

    @Test
    public void testRegexFactsAndMixedSignatureEqualityOrientation() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (String type : new String[]{"STRING", "SYMBOL"}) {
                execute("CREATE TABLE lp_trans_text_l_" + type + "(id INT,k " + type + ")");
                execute("CREATE TABLE lp_trans_text_r_" + type + "(id INT,k " + type + ")");
                execute("INSERT INTO lp_trans_text_l_" + type + " VALUES (1,'aa'),(2,'bb'),(3,null)");
                execute("INSERT INTO lp_trans_text_r_" + type + " VALUES (11,'aa'),(12,'bb'),(13,null)");
            }
            {
                final String prefix = "SELECT l.id lid,r.id rid FROM lp_trans_text_l_STRING l JOIN lp_trans_text_r_STRING r ON l.k=r.k WHERE ";
                assertRowsAndPlan(
                        prefix + "l.k='aa' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: k='aa'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k = 'aa'
                                  5 - filter: r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "'aa'=l.k ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: k='aa'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: 'aa' = l.k
                                  5 - filter: r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k~'^a' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: k ~ ^a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k ~ ^a
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k ~ '^a'
                                  5 - filter: r.k ~ '^a'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k='aa' AND l.k~'^a' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: (k='aa' and k ~ ^a)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k ~ ^a
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k = 'aa' AND l.k ~ '^a'
                                  5 - filter: r.k ~ '^a' AND r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k~'^a' AND l.k='aa' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: (k ~ ^a and k='aa')
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k ~ '^a' AND l.k = 'aa'
                                  5 - filter: r.k = 'aa' AND r.k ~ '^a'
                                """);
                bindVariableService.setStr(0, "aa");
                assertRowsAndPlan(
                        prefix + "$1=l.k ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                            Async Filter workers: 1
                                              filter: $0::string=k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_STRING
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k=$0::string
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_STRING
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_STRING |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_STRING |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: $1 = l.k
                                  5 - filter: r.k = $1
                                """);
            }
            {
                final String prefix = "SELECT l.id lid,r.id rid FROM lp_trans_text_l_SYMBOL l JOIN lp_trans_text_r_SYMBOL r ON l.k=r.k WHERE ";
                assertRowsAndPlan(
                        prefix + "l.k='aa' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: k='aa'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k = 'aa'
                                  5 - filter: r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "'aa'=l.k ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: k='aa'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: 'aa' = l.k
                                  5 - filter: r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k~'^a' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async Filter workers: 1
                                              filter: k ~ ^a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k ~ ^a
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k ~ '^a'
                                  5 - filter: r.k ~ '^a'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k='aa' AND l.k~'^a' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: (k='aa' and k ~ ^a)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async Filter workers: 1
                                                  filter: k ~ ^a
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k = 'aa' AND l.k ~ '^a'
                                  5 - filter: r.k ~ '^a' AND r.k = 'aa'
                                """);
                assertRowsAndPlan(
                        prefix + "l.k~'^a' AND l.k='aa' ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: (k ~ ^a and k='aa')
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k='aa'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: l.k ~ '^a' AND l.k = 'aa'
                                  5 - filter: r.k = 'aa' AND r.k ~ '^a'
                                """);
                bindVariableService.setStr(0, "aa");
                assertRowsAndPlan(
                        prefix + "$1=l.k ORDER BY lid,rid",
                        "lid\trid\n1\t11\n",
                        """
                                Encode sort
                                  keys: [lid, rid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: r.k=l.k
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: k=$0::string
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_l_SYMBOL
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=$0::string
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_text_r_SYMBOL
                                """
                        ,
                        """
                                --------------------------------------------------------------
                                | Id | Operation          | Table                  | Workers |
                                --------------------------------------------------------------
                                |  0 | Sort               |                        |       1 |
                                |  1 | └─Projection       |                        |       1 |
                                |* 2 |   └─Hash Join      |                        |       1 |
                                |* 3 |     ├─Table Scan   | lp_trans_text_l_SYMBOL |       1 |
                                |  4 |     └─Hash Build   |                        |       1 |
                                |* 5 |       └─Table Scan | lp_trans_text_r_SYMBOL |       1 |
                                --------------------------------------------------------------
                                
                                  0 - keys: [lid, rid]
                                  1 - columns: [l.id AS lid, r.id AS rid]
                                  2 - condition: l.k = r.k
                                  3 - filter: $1 = l.k
                                  5 - filter: r.k = $1
                                """);
            }
        });
    }

    @Test
    public void testPushedOuterEqualityRemapsAliasesWithoutSourceFactRescan() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String prefix = "SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_trans_l l "
                    + "JOIN lp_trans_r r ON l.k=r.k) q WHERE ";
            assertRowsAndPlan(prefix + "lk=1 ORDER BY lid,rid", "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k = 1
                              5 - filter: r.k = 1
                            """);
            bindVariableService.setInt(0, 1);
            assertRowsAndPlan(prefix + "$1=lk ORDER BY lid,rid", "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async JIT Filter workers: 1
                                          filter: $0::int=k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_l
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=$0::int
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_l |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: $1 = l.k
                              5 - filter: r.k = $1
                            """);
            assertRowsAndPlan("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k LIMIT 2) q WHERE lk=1 ORDER BY lid,rid", "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Filter filter: lk=1
                                        Limit value: 2 skip-rows-max: 0 take-rows-max: 2
                                            SelectedRecord
                                                Hash Join Light
                                                  condition: r.k=l.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_trans_l
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_trans_r
                            """,
                    """
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Sort                     |            |       1 |
                            |  1 | └─Projection             |            |       1 |
                            |* 2 |   └─Filter               |            |       1 |
                            |  3 |     └─Limit              |            |       1 |
                            |  4 |       └─Projection       |            |       1 |
                            |* 5 |         └─Hash Join      |            |       1 |
                            |  6 |           ├─Table Scan   | lp_trans_l |       1 |
                            |  7 |           └─Hash Build   |            |       1 |
                            |  8 |             └─Table Scan | lp_trans_r |       1 |
                            --------------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [lid, rid]
                              2 - filter: lk = 1
                              3 - limit: 2
                              4 - columns: [l.id AS lid, r.id AS rid, l.k AS lk]
                              5 - condition: l.k = r.k
                            """);
        });
    }

    @Test
    public void testPushedFactsFollowTheJoinFactRule() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            execute("CREATE TABLE lp_trans_text_l(id INT,k STRING)");
            execute("CREATE TABLE lp_trans_text_r(id INT,k STRING)");
            execute("INSERT INTO lp_trans_text_l VALUES (1,'aa'),(2,'bb'),(3,null)");
            execute("INSERT INTO lp_trans_text_r VALUES (11,'aa'),(12,'bb'),(13,null)");
            assertRowsAndPlan("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_trans_text_l l "
                            + "JOIN lp_trans_text_r r ON l.k=r.k) q WHERE lk~'^a' ORDER BY lid,rid", "lid\trid\n1\t11\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        Async Filter workers: 1
                                          filter: k ~ ^a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_text_l
                                        Hash
                                            Async Filter workers: 1
                                              filter: k ~ ^a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_text_r
                            """,
                    """
                            -------------------------------------------------------
                            | Id | Operation          | Table           | Workers |
                            -------------------------------------------------------
                            |  0 | Sort               |                 |       1 |
                            |  1 | └─Projection       |                 |       1 |
                            |* 2 |   └─Hash Join      |                 |       1 |
                            |* 3 |     ├─Table Scan   | lp_trans_text_l |       1 |
                            |  4 |     └─Hash Build   |                 |       1 |
                            |* 5 |       └─Table Scan | lp_trans_text_r |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              3 - filter: l.k ~ '^a'
                              5 - filter: r.k ~ '^a'
                            """);
            assertRowsAndPlan("SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_trans_l l "
                            + "JOIN lp_trans_r r ON l.k=r.k) q WHERE lk=NULL ORDER BY lid,rid", "lid\trid\n4\t14\n",
                    """
                            Encode sort
                              keys: [lid, rid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_r
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_trans_l
                            """,
                    """
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Sort               |            |       1 |
                            |  1 | └─Projection       |            |       1 |
                            |* 2 |   └─Hash Join      |            |       1 |
                            |  3 |     ├─Table Scan   | lp_trans_r |       1 |
                            |  4 |     └─Hash Build   |            |       1 |
                            |* 5 |       └─Table Scan | lp_trans_l |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [lid, rid]
                              1 - columns: [l.id AS lid, r.id AS rid]
                              2 - condition: l.k = r.k
                              5 - filter: l.k IS NULL
                            """);
        });
    }

    @Test
    public void testOuterFoldedFunctionRetainsKnownExtraDerivedFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT lid,rid FROM (SELECT l.id lid,r.id rid,l.k lk FROM lp_trans_l l "
                    + "JOIN lp_trans_r r ON l.k=r.k) q WHERE lk=abs(1) ORDER BY lid,rid";
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals("lid\trid\n1\t11\n", printFactory(factory));
                Assert.assertEquals(2, filterCount(factory));
            }
        });
    }

    @Test
    public void testSpliceJoinKeepsMasterFilterAboveItAndPassesFactsOnToLaterKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_splice_m(s SYMBOL,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lp_splice_s(d DOUBLE,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lp_splice_k(s SYMBOL,v INT)");
            execute("INSERT INTO lp_splice_m VALUES ('a','2024-01-01T00:00:01Z'),('b','2024-01-01T00:00:02Z')");
            execute("INSERT INTO lp_splice_s VALUES (7,'2024-01-01T00:00:03Z')");
            execute("INSERT INTO lp_splice_k VALUES ('a',1),('b',2)");
            assertRowsAndPlan("SELECT m.ts,s.d FROM lp_splice_m m SPLICE JOIN lp_splice_s s WHERE m.s='a'",
                    """
                            ts\td
                            2024-01-01T00:00:01.000000Z\tnull
                            """,
                    """
                            SelectedRecord
                                Filter filter: m.s='a'
                                    Splice Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_splice_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_splice_s
                            """,
                    """
                            -------------------------------------------------
                            | Id | Operation        | Table       | Workers |
                            -------------------------------------------------
                            |  0 | Projection       |             |       1 |
                            |* 1 | └─Filter         |             |       1 |
                            |  2 |   └─Splice Join  |             |       1 |
                            |  3 |     ├─Table Scan | lp_splice_m |       1 |
                            |  4 |     └─Table Scan | lp_splice_s |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [m.ts, s.d]
                              1 - filter: m.s = 'a'
                            """);
            assertRowsAndPlan("SELECT m.ts,s.d,k.v FROM lp_splice_m m SPLICE JOIN lp_splice_s s JOIN lp_splice_k k ON m.s=k.s WHERE m.s='a'",
                    """
                            ts\td\tv
                            2024-01-01T00:00:01.000000Z\tnull\t1
                            """,
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: k.s=m.s
                                  symbolKeyJoin: true
                                    Filter filter: m.s='a'
                                        Splice Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_splice_m
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_splice_s
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: s='a'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_splice_k
                            """,
                    """
                            ---------------------------------------------------
                            | Id | Operation          | Table       | Workers |
                            ---------------------------------------------------
                            |  0 | Projection         |             |       1 |
                            |* 1 | └─Hash Join        |             |       1 |
                            |* 2 |   ├─Filter         |             |       1 |
                            |  3 |   │ └─Splice Join  |             |       1 |
                            |  4 |   │   ├─Table Scan | lp_splice_m |       1 |
                            |  5 |   │   └─Table Scan | lp_splice_s |       1 |
                            |  6 |   └─Hash Build     |             |       1 |
                            |* 7 |     └─Table Scan   | lp_splice_k |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [m.ts, s.d, k.v]
                              1 - condition: m.s = k.s
                              2 - filter: m.s = 'a'
                              7 - filter: k.s = 'a'
                            """);
        });
    }

    @Test
    public void testTemporalJoinSlavesTakeMasterKeyFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_trans_t(s SYMBOL,d DOUBLE,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO lp_trans_t VALUES
                    ('a',1,'2024-01-01T00:00:01Z'),('b',2,'2024-01-01T00:00:02Z'),('a',3,'2024-01-01T00:00:03Z'),
                    ('b',4,'2024-01-01T00:00:04Z'),('a',5,'2024-01-01T00:00:05Z')
                    """);
            assertRowsAndPlan("SELECT t.ts,u.d FROM lp_trans_t t LT JOIN lp_trans_t u ON t.s=u.s WHERE t.s='a'",
                    """
                            ts\td
                            2024-01-01T00:00:01.000000Z\tnull
                            2024-01-01T00:00:03.000000Z\t1.0
                            2024-01-01T00:00:05.000000Z\t3.0
                            """,
                    """
                            SelectedRecord
                                Lt Join Light
                                  condition: u.s=t.s
                                    Async JIT Filter workers: 1
                                      filter: s='a'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_t
                                    Async JIT Filter workers: 1
                                      filter: s='a'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_t
                            """,
                    """
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |* 1 | └─Lt Join Frame Lookup |            |       1 |
                            |* 2 |   ├─Table Scan         | lp_trans_t |       1 |
                            |* 3 |   └─Table Scan         | lp_trans_t |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [t.ts, u.d]
                              1 - condition: t.s = u.s
                              2 - filter: t.s = 'a'
                              3 - filter: u.s = 'a'
                            
                            Note
                              - output ordered by ts
                            """);
            assertRowsAndPlan("SELECT t.ts,u.d,v.d vd FROM lp_trans_t t ASOF JOIN lp_trans_t u ON t.s=u.s "
                            + "JOIN lp_trans_t v ON t.s=v.s WHERE t.s='a' AND v.d<2",
                    """
                            ts\td\tvd
                            2024-01-01T00:00:01.000000Z\t1.0\t1.0
                            2024-01-01T00:00:03.000000Z\t3.0\t1.0
                            2024-01-01T00:00:05.000000Z\t5.0\t1.0
                            """,
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: v.s=t.s
                                  symbolKeyJoin: true
                                    Filtered AsOf Join Fast
                                      filter: s='a'
                                        Async JIT Filter workers: 1
                                          filter: s='a'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_t
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: (d<2 and s='a')
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_trans_t
                            """,
                    """
                            ----------------------------------------------------------
                            | Id | Operation                  | Table      | Workers |
                            ----------------------------------------------------------
                            |  0 | Projection                 |            |       1 |
                            |* 1 | └─Hash Join                |            |       1 |
                            |* 2 |   ├─Asof Join Frame Lookup |            |       1 |
                            |* 3 |   │ ├─Table Scan           | lp_trans_t |       1 |
                            |* 4 |   │ └─Table Scan           | lp_trans_t |       1 |
                            |  5 |   └─Hash Build             |            |       1 |
                            |* 6 |     └─Table Scan           | lp_trans_t |       1 |
                            ----------------------------------------------------------
                            
                              0 - columns: [t.ts, u.d, v.d AS vd]
                              1 - condition: t.s = v.s
                              2 - condition: t.s = u.s
                              3 - filter: t.s = 'a'
                              4 - filter: u.s = 'a'
                              6 - filter: v.d < 2 AND v.s = 'a'
                            """);
            assertQuery("SELECT t.ts,u.d FROM lp_trans_t t SPLICE JOIN lp_trans_t u ON t.s=u.s WHERE t.s='a'")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation        | Table      | Workers |
                            ------------------------------------------------
                            |  0 | Projection       |            |       1 |
                            |* 1 | └─Filter         |            |       1 |
                            |* 2 |   └─Splice Join  |            |       1 |
                            |  3 |     ├─Table Scan | lp_trans_t |       1 |
                            |  4 |     └─Table Scan | lp_trans_t |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [t.ts, u.d]
                              1 - filter: t.s = 'a'
                              2 - condition: t.s = u.s
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: t.s='a'
                                    Splice Join
                                      condition: u.s=t.s
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_trans_t
                            """);
        });
    }

    @Test
    public void testKeyClassFactsReachEveryInnerInput() throws Exception {
        assertMemoryLeak(() -> {
            createKeyClassRows();
            final String chain = """
                    Encode sort
                      keys: [ax, bx, cx]
                        SelectedRecord
                            Hash Join Light
                              condition: c.k=b.k
                                Hash Join Light
                                  condition: b.k=a.k
                                    Async JIT Filter workers: 1
                                      filter: k=5
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: kc_a
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: k=5
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: kc_b
                                Hash
                                    Async JIT Filter workers: 1
                                      filter: k=5
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: kc_c
                    """;
            final String chainRows = "ax\tbx\tcx\n50\t4\t500\n50\t60\t500\n";
            assertRowsAndPlan("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a JOIN kc_b b ON a.k=b.k JOIN kc_c c ON b.k=c.k "
                            + "WHERE a.k=5 ORDER BY ax,bx,cx", chainRows, chain,
                    """
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |* 4 |     │ ├─Table Scan   | kc_a  |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |* 6 |     │   └─Table Scan | kc_b  |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |* 8 |       └─Table Scan   | kc_c  |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ax, bx, cx]
                              1 - columns: [a.x AS ax, b.x AS bx, c.x AS cx]
                              2 - condition: b.k = c.k
                              3 - condition: a.k = b.k
                              4 - filter: a.k = 5
                              6 - filter: b.k = 5
                              8 - filter: c.k = 5
                            """);
            assertRowsAndPlan("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a JOIN kc_b b ON b.k=a.k JOIN kc_c c ON c.k=b.k "
                            + "WHERE c.k=5 ORDER BY ax,bx,cx", chainRows, chain,
                    """
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |* 4 |     │ ├─Table Scan   | kc_a  |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |* 6 |     │   └─Table Scan | kc_b  |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |* 8 |       └─Table Scan   | kc_c  |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ax, bx, cx]
                              1 - columns: [a.x AS ax, b.x AS bx, c.x AS cx]
                              2 - condition: b.k = c.k
                              3 - condition: a.k = b.k
                              4 - filter: a.k = 5
                              6 - filter: b.k = 5
                              8 - filter: c.k = 5
                            """);
            assertRowsAndPlan("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a,kc_b b,kc_c c "
                            + "WHERE a.k=b.k AND b.k=c.k AND b.k=5 ORDER BY ax,bx,cx", chainRows, chain,
                    """
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |* 4 |     │ ├─Table Scan   | kc_a  |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |* 6 |     │   └─Table Scan | kc_b  |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |* 8 |       └─Table Scan   | kc_c  |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ax, bx, cx]
                              1 - columns: [a.x AS ax, b.x AS bx, c.x AS cx]
                              2 - condition: b.k = c.k
                              3 - condition: a.k = b.k
                              4 - filter: a.k = 5
                              6 - filter: b.k = 5
                              8 - filter: c.k = 5
                            """);
            assertRowsAndPlan("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE b.k=2 ORDER BY ax,bx",
                    "ax\tbx\n20\t25\n",
                    """
                            Encode sort
                              keys: [ax, bx]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.k
                                        Async JIT Filter workers: 1
                                          filter: k=2
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: kc_a
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: k=2
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: kc_b
                            """,
                    """
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | kc_a  |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | kc_b  |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [ax, bx]
                              1 - columns: [a.x AS ax, b.x AS bx]
                              2 - condition: a.k = b.k
                              3 - filter: a.k = 2
                              5 - filter: b.k = 2
                            """);
            assertRowsAndPlan("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a JOIN kc_b b ON a.s=b.s JOIN kc_c c ON b.s=c.s "
                            + "WHERE c.s='r' ORDER BY ax,bx,cx", chainRows,
                    """
                            Encode sort
                              keys: [ax, bx, cx]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.s=b.s
                                      symbolKeyJoin: true
                                        Hash Join Light
                                          condition: b.s=a.s
                                          symbolKeyJoin: true
                                            Async JIT Filter workers: 1
                                              filter: s='r'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: kc_a
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: s='r'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: kc_b
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: s='r'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: kc_c
                            """,
                    """
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |* 4 |     │ ├─Table Scan   | kc_a  |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |* 6 |     │   └─Table Scan | kc_b  |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |* 8 |       └─Table Scan   | kc_c  |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ax, bx, cx]
                              1 - columns: [a.x AS ax, b.x AS bx, c.x AS cx]
                              2 - condition: b.s = c.s
                              3 - condition: a.s = b.s
                              4 - filter: a.s = 'r'
                              6 - filter: b.s = 'r'
                              8 - filter: c.s = 'r'
                            """);
            // a LEFT join NULL-extends b, so the class of b.k and c.k holds no fact on a.k
            assertRowsAndPlan("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a LEFT JOIN kc_b b ON a.k=b.k JOIN kc_c c ON b.k=c.k "
                            + "WHERE a.k=5 ORDER BY ax,bx,cx", chainRows,
                    """
                            Encode sort
                              keys: [ax, bx, cx]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Left Outer Join Light
                                          condition: b.k=a.k
                                            Async JIT Filter workers: 1
                                              filter: k=5
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: kc_a
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=5
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: kc_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: kc_c
                            """,
                    """
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Hash Left Join |       |       1 |
                            |* 4 |     │ ├─Table Scan   | kc_a  |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |* 6 |     │   └─Table Scan | kc_b  |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |  8 |       └─Table Scan   | kc_c  |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ax, bx, cx]
                              1 - columns: [a.x AS ax, b.x AS bx, c.x AS cx]
                              2 - condition: b.k = c.k
                              3 - condition: a.k = b.k
                              4 - filter: a.k = 5
                              6 - filter: b.k = 5
                            """);
            try (RecordCursorFactory factory = select("SELECT a.x ax,b.x bx,c.x cx FROM kc_a a JOIN kc_b b ON a.k=b.k "
                    + "JOIN kc_c c ON b.k=c.k WHERE a.k=$1 ORDER BY ax,bx,cx")) {
                for (int value : new int[]{5, Numbers.INT_NULL, 3, 5}) {
                    bindVariableService.setInt(0, value);
                    final String rows = value == 5 ? chainRows : value == 3 ? "ax\tbx\tcx\n" : "ax\tbx\tcx\n30\t35\t300\n";
                    assertRowsOnly(factory, rows);
                }
            }
            // a fact on no key column derives nothing; sub-query inputs take the class's fact
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE a.x=50 ORDER BY ax,bx",
                    "ax\tbx\n50\t4\n50\t60\n");
            assertRowsOnly("SELECT a.x ax,b.x bx FROM (SELECT k,x FROM kc_a WHERE x>0) a "
                            + "JOIN (SELECT k,x FROM kc_b WHERE x>1) b ON a.k=b.k WHERE b.k=5 ORDER BY ax,bx",
                    "ax\tbx\n50\t4\n50\t60\n");
            execute("CREATE TABLE kc_t1(ts TIMESTAMP,x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE kc_t2(ts TIMESTAMP,x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO kc_t1 VALUES ('2024-01-01',1),('2024-01-02',2)");
            execute("INSERT INTO kc_t2 VALUES ('2024-01-01',11),('2024-01-02',12)");
            assertRowsAndPlan("SELECT a.x ax,b.x bx FROM kc_t1 a JOIN kc_t2 b ON a.ts=b.ts WHERE b.ts='2024-01-02'",
                    "ax\tbx\n2\t12\n",
                    """
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: kc_t1
                                          intervals: [("2024-01-02T00:00:00.000000Z","2024-01-02T00:00:00.000000Z")]
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: kc_t2
                                              intervals: [("2024-01-02T00:00:00.000000Z","2024-01-02T00:00:00.000000Z")]
                            """,
                    """
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Hash Join       |       |       1 |
                            |* 2 |   ├─Interval Scan | kc_t1 |       1 |
                            |* 3 |   └─Interval Scan | kc_t2 |       1 |
                            --------------------------------------------
                            
                              0 - columns: [a.x AS ax, b.x AS bx]
                              1 - condition: a.ts = b.ts
                              2 - intervals: ts in 2024-01-02T00:00:00Z
                              3 - intervals: ts in 2024-01-02T00:00:00Z
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """);
        });
    }

    @Test
    public void testKeySubstitutedFilterMovesIntoSlaveScan() throws Exception {
        assertMemoryLeak(() -> {
            createKeyClassRows();
            final String plan = """
                    Encode sort
                      keys: [ax, bx]
                        SelectedRecord
                            Hash Join Light
                              condition: b.k=a.k
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: kc_a
                                Hash
                                    Async JIT Filter workers: 1
                                      filter: k<x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: kc_b
                    """;
            assertRowsAndPlan("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE b.x>a.k ORDER BY ax,bx",
                    "ax\tbx\n20\t25\n50\t60\n", plan,
                    """
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |* 2 |   └─Hash Join    |       |       1 |
                            |  3 |     ├─Table Scan | kc_a  |       1 |
                            |* 4 |     └─Table Scan | kc_b  |       1 |
                            -------------------------------------------
                            
                              0 - keys: [ax, bx]
                              1 - columns: [a.x AS ax, b.x AS bx]
                              2 - condition: a.k = b.k
                              4 - filter: b.x > b.k
                            
                            Note
                              - operation 2 builds the input that reports fewer rows when it executes and probes the other
                            """);
            assertRowsAndPlan("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k AND b.x>a.k ORDER BY ax,bx",
                    "ax\tbx\n20\t25\n50\t60\n", plan,
                    """
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |* 2 |   └─Hash Join    |       |       1 |
                            |  3 |     ├─Table Scan | kc_a  |       1 |
                            |* 4 |     └─Table Scan | kc_b  |       1 |
                            -------------------------------------------
                            
                              0 - keys: [ax, bx]
                              1 - columns: [a.x AS ax, b.x AS bx]
                              2 - condition: a.k = b.k
                              4 - filter: b.x > b.k
                            
                            Note
                              - operation 2 builds the input that reports fewer rows when it executes and probes the other
                            """);
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE b.x+a.k>6 ORDER BY ax,bx",
                    "ax\tbx\n20\t25\n50\t4\n50\t60\n");
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a JOIN (SELECT k,x FROM kc_b WHERE x>1) b ON a.k=b.k "
                    + "WHERE b.x>a.k ORDER BY ax,bx", "ax\tbx\n20\t25\n50\t60\n");
            // a.x is no key column, and a.k=b.k is the key itself
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE b.x>a.x ORDER BY ax,bx",
                    "ax\tbx\n20\t25\n30\t35\n50\t60\n");
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE a.k=b.k ORDER BY ax,bx",
                    "ax\tbx\n10\t1\n20\t25\n30\t35\n50\t4\n50\t60\n");
            // a LEFT join keeps the master rows the residual rejects, so the residual stays on the join
            assertRowsOnly("SELECT a.x ax,b.x bx FROM kc_a a LEFT JOIN kc_b b ON a.k=b.k AND b.x>a.k ORDER BY ax,bx",
                    "ax\tbx\n10\tnull\n20\t25\n30\tnull\n50\t60\n");
            // an unstable conjunct stays above the join
            assertQuery("SELECT a.x ax,b.x bx FROM kc_a a JOIN kc_b b ON a.k=b.k WHERE b.x>a.k+rnd_int(0,1,0)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Filter           |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | kc_b  |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | kc_a  |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.x AS ax, b.x AS bx]
                              1 - filter: b.x > a.k + rnd_int(0, 1, 0)
                              2 - condition: a.k = b.k
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Filter filter: a.k+rnd_int(0,1,0)<b.x
                                    Hash Join Light
                                      condition: b.k=a.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: kc_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: kc_a
                            """);
        });
    }

    @Test
    public void testKeySubstitutedFiltersMoveIntoInputJoin() throws Exception {
        // d.y > o.k filters the join on d.x = a.x twice, in ON and in WHERE. Once the join reads its LATERAL outer
        // column through a key, each conjunct moves into the input of d, which holds a join of its own and moves it
        // on into that join, before the second conjunct moves.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, null), (4, 1), (5, 3), (6, 4), (7, 0)");
            execute("CREATE TABLE a (id INT, x INT, y INT)");
            execute("INSERT INTO a VALUES (10, 1, 1), (11, 2, 2), (12, null, 3), (13, 3, null), (14, 1, 0), (15, 2, 5)");
            execute("CREATE TABLE c (id INT, x INT, y INT)");
            execute("INSERT INTO c VALUES (30, 2, 1), (31, 3, 2), (32, null, null), (33, 1, 4), (34, 5, 0)");
            execute("CREATE TABLE d (id INT, x INT, y INT)");
            execute("INSERT INTO d VALUES (40, 1, 1), (41, 4, 2), (42, 3, null), (43, 2, 3)");
            final String body = """
                    SELECT a.id aid, c.id cid, d.id did FROM a
                    JOIN (SELECT * FROM c WHERE y > o.k) c ON c.x = a.x
                    JOIN (SELECT x, y, id FROM d WHERE x <> o.k) d ON d.x = a.x AND d.y > o.k
                    WHERE d.y > o.k""";
            final String matches = """
                    7\t10\t33\t40
                    7\t11\t30\t43
                    7\t14\t33\t40
                    7\t15\t30\t43
                    """;
            for (String join : new String[]{"JOIN", "CROSS JOIN"}) {
                assertQuery("SELECT o.id oid, l.* FROM o " + join + " LATERAL (" + body + ") l ORDER BY 1, 2, 3, 4")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("oid\taid\tcid\tdid\n" + matches);
            }
            assertQuery("SELECT o.id oid, l.* FROM o LEFT JOIN LATERAL (" + body + ") l ORDER BY 1, 2, 3, 4")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            oid\taid\tcid\tdid
                            1\tnull\tnull\tnull
                            2\tnull\tnull\tnull
                            3\tnull\tnull\tnull
                            4\tnull\tnull\tnull
                            5\tnull\tnull\tnull
                            6\tnull\tnull\tnull
                            """ + matches);
        });
    }

    private void createKeyClassRows() throws Exception {
        execute("CREATE TABLE kc_a(k INT,s SYMBOL,x INT)");
        execute("CREATE TABLE kc_b(k INT,s SYMBOL,x INT)");
        execute("CREATE TABLE kc_c(k INT,s SYMBOL,x INT)");
        execute("INSERT INTO kc_a VALUES (1,'p',10),(2,'q',20),(null,null,30),(5,'r',50)");
        execute("INSERT INTO kc_b VALUES (1,'p',1),(2,'q',25),(null,null,35),(5,'r',4),(5,'r',60)");
        execute("INSERT INTO kc_c VALUES (1,'p',100),(5,'r',500),(null,null,300)");
    }

    private void assertOuterJoinRows(String kind, String on, String where, String rows) throws Exception {
        assertQuery(outerJoinQuery(kind, on, where)).noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(rows);
    }

    private void assertRowsAndPlan(String sql, String rows, String plan, String batchPlan) throws Exception {
        assertQuery(sql).noLeakCheck().withPlan(plan).withBatchPlan(batchPlan).inferRandomAccess().inferTimestamp().sizeMayVary().returns(rows);
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_trans_l(id INT,k INT)");
        execute("CREATE TABLE lp_trans_r(id INT,k INT)");
        execute("INSERT INTO lp_trans_l VALUES (1,1),(2,2),(3,3),(4,null)");
        execute("INSERT INTO lp_trans_r VALUES (11,1),(12,2),(13,3),(14,null)");
    }

    private int filterCount(RecordCursorFactory factory) {
        final TextPlanSink plan = new TextPlanSink();
        plan.of(factory, sqlExecutionContext);
        // BATCH prints pushed-down predicates as inline "filter:" lines rather than LEGACY "Filter" operator lines.
        final String needle = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? "filter:" : "Filter";
        int count = 0;
        for (int i = 1, n = plan.getLineCount(); i <= n; i++) {
            if (plan.getLine(i).toString().contains(needle)) {
                count++;
            }
        }
        return count;
    }

    private static String outerJoinQuery(String kind, String on, String where) {
        return "SELECT l.id lid,r.id rid FROM lp_outer_l l " + kind + " JOIN lp_outer_r r ON " + on + where + " ORDER BY lid,rid";
    }

    private static String query(String condition) {
        return "SELECT l.id lid,r.id rid FROM lp_trans_l l JOIN lp_trans_r r ON l.k=r.k WHERE "
                + condition + " ORDER BY lid,rid";
    }
}
