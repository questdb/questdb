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

package io.questdb.test.cairo;

import io.questdb.griffin.codegen.SqlCodeGenerator;
import io.questdb.test.AbstractCairoTest;
import org.junit.Before;
import org.junit.Test;

public class ArrayOrderBookTest extends AbstractCairoTest {

    @Before
    public void setUpThisTest() throws Exception {
        execute("CREATE TABLE order_book (ts TIMESTAMP, asks DOUBLE[][], bids DOUBLE[][])" +
                "TIMESTAMP(ts) PARTITION BY HOUR");
        SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
    }

    @Test
    public void testBidAskSpread() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "('2025-07-01T12:00:00Z', ARRAY[ [10.1, 10.2], [0, 0] ], ARRAY[ [9.3, 9.2], [0, 0] ]), " +
                    "('2025-07-01T12:00:01Z', ARRAY[ [10.3, 10.5], [0, 0] ], ARRAY[ [9.7, 9.4], [0, 0] ])"
            );
            assertQuery("SELECT second(ts), round(asks[1][1] - bids[1][1], 2) spread FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            second\tspread
                            0\t0.8
                            1\t0.6
                            """);
        });
    }

    @Test
    public void testImbalanceAtTopLevel() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [0.0,0], [10.0, 15] ], ARRAY[ [0.0,0], [20.0, 25] ]), " +
                    "(1, ARRAY[ [0.0,0], [15.0,  2] ], ARRAY[ [0.0,0], [14.0, 45] ])"
            );
            assertQuery("SELECT round(bids[2, 1] / asks[2, 1], 2) imbalance FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("imbalance\n2.0\n0.93\n");
        });
    }

    @Test
    public void testImbalanceCumulative() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [0.0,0,0,0], [10.0, 15, 13, 12] ], ARRAY[ [0.0,0,0,0], [20.0, 25, 23, 22] ]), " +
                    "(1, ARRAY[ [0.0,0,0,0], [15.0,  2, 20, 23] ], ARRAY[ [0.0,0,0,0], [14.0, 45, 22,  5] ])"
            );
            String sql = "SELECT " +
                    "array_sum(asks[2, 1:4]) ask_vol, " +
                    "array_sum(bids[2, 1:4]) bid_vol, " +
                    "bid_vol / ask_vol ratio " +
                    "FROM order_book";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Projection   |            |       1 |
                            |  1 | └─Table Scan | order_book |       1 |
                            --------------------------------------------
                            
                              0 - columns: [array_sum([](asks, 2, 1 : 4)) AS ask_vol, array_sum([](bids, 2, 1 : 4)) AS bid_vol, bid_vol / ask_vol AS ratio]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [memoize(array_sum(asks[2,1:4])),memoize(array_sum(bids[2,1:4])),bid_vol/ask_vol]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: order_book
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ask_vol\tbid_vol\tratio
                            38.0\t68.0\t1.7894736842105263
                            37.0\t81.0\t2.189189189189189
                            """);
        });
    }

    @Test
    public void testPriceLevelForTargetVolume() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [10.0, 10.02, 10.04, 10.10, 10.12, 10.14], [10.0, 15, 13, 12, 18, 20] ], NULL), " +
                    "(1, ARRAY[ [10.0, 10.02, 10.04, 10.10, 10.12, 10.14], [10.0,  5,  3, 12, 18, 20] ], NULL)"
            );
            assertQuery("SELECT " +
                    "array_cum_sum(asks[2]) cum_volumes, " +
                    "insertion_point(cum_volumes, 30.0, true) target_level, " +
                    "asks[1, target_level] price " +
                    "FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            cum_volumes\ttarget_level\tprice
                            [10.0,25.0,38.0,50.0,68.0,88.0]\t3\t10.04
                            [10.0,15.0,18.0,30.0,48.0,68.0]\t4\t10.1
                            """);
        });
    }

    @Test
    public void testPriceWeightedVolumeImbalance() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [6.0, 6.1], [15.0, 25] ], ARRAY[ [5.0, 5.1], [10.0, 20] ]), " +
                    "(1, ARRAY[ [6.2, 6.4], [20.0,  9] ], ARRAY[ [5.1, 5.2], [20.0, 25] ])"
            );
            String sql = "SELECT " +
                    "round((asks[1][1] + bids[1][1]) / 2, 2) mid_price, " +
                    "(asks[1] - mid_price) * asks[2] weighted_ask_pressure, " +
                    "(mid_price - bids[1]) * bids[2] weighted_bid_pressure " +
                    "FROM order_book";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Projection   |            |       1 |
                            |  1 | └─Table Scan | order_book |       1 |
                            --------------------------------------------
                            
                              0 - columns: [round(([]([](asks, 1), 1) + []([](bids, 1), 1)) / 2, 2) AS mid_price, ([](asks, 1) - mid_price) * [](asks, 2) AS weighted_ask_pressure, (mid_price - [](bids, 1)) * [](bids, 2) AS weighted_bid_pressure]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [memoize(round(asks[1,1]+bids[1,1]/2,2)),asks[1]-mid_price*asks[2],mid_price-bids[1]*bids[2]]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: order_book
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            mid_price\tweighted_ask_pressure\tweighted_bid_pressure
                            5.5\t[7.5,14.999999999999991]\t[5.0,8.000000000000007]
                            5.65\t[10.999999999999996,6.75]\t[11.000000000000014,11.250000000000004]
                            """);
        });
    }

    @Test
    public void testSuddenVolumeDrop() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0_000_000, ARRAY[ [0.0], [10.0] ], ARRAY[ [0.0], [10.0] ]), " +
                    "(1_000_000, ARRAY[ [0.0], [ 9.0] ], ARRAY[ [0.0], [ 9.0] ]), " +
                    "(2_000_000, ARRAY[ [0.0], [ 4.0] ], ARRAY[ [0.0], [ 8.0] ]), " +
                    "(3_000_000, ARRAY[ [0.0], [ 4.0] ], ARRAY[ [0.0], [ 4.0] ])"
            );
            assertQuery("SELECT * FROM (SELECT " +
                    "ts ts, " +
                    "lag(asks[2, 1]) OVER () prev_ask_vol, " +
                    "asks[2, 1] curr_ask_vol, " +
                    "lag(bids[2, 1]) OVER () prev_bid_vol, " +
                    "bids[2, 1] curr_bid_vol " +
                    "FROM order_book)" +
                    "WHERE prev_bid_vol > curr_bid_vol * 1.5 OR prev_ask_vol > curr_ask_vol * 1.5")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tprev_ask_vol\tcurr_ask_vol\tprev_bid_vol\tcurr_bid_vol
                            1970-01-01T00:00:02.000000Z\t9.0\t4.0\t9.0\t8.0
                            1970-01-01T00:00:03.000000Z\t4.0\t4.0\t8.0\t4.0
                            """);
        });
    }

    @Test
    public void testVolumeAvailableUpToGivenPrice() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [10.0, 10.02, 10.04, 10.10, 10.12, 10.14], [10.0, 15, 13, 12, 18, 20] ], NULL), " +
                    "(1, ARRAY[ [10.0, 10.10, 10.12, 10.14, 10.16, 10.18], [1.0, 5, 3, 2, 8, 10] ], NULL)"
            );
            assertQuery("SELECT asks[1,1] + 0.1 inflated_top FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("inflated_top\n10.1\n10.1\n");
            assertQuery("SELECT insertion_point(asks[1], asks[1,1] + 0.1) FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("insertion_point\n5\n3\n");
            assertQuery("SELECT array_sum(asks[2, 1:insertion_point(asks[1], asks[1,1] + 0.1)]) volume" +
                    " FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("volume\n50.0\n6.0\n");
        });
    }

    @Test
    public void testVolumeAvailableWithin1Percent() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [10.0, 10.02, 10.04, 10.1, 10.12, 10.14], [10.0, 15, 13, 12, 18, 20] ], NULL), " +
                    "(1, ARRAY[ [20.0, 20.02, 20.04, 20.1, 20.12, 20.14], [1.0, 5, 3, 2, 8, 10] ], NULL)"
            );
            assertQuery("SELECT 1.01 * asks[1,1] inflated_top FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("inflated_top\n10.1\n20.2\n");
            assertQuery("SELECT insertion_point(asks[1], 1.01 * asks[1,1]) FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("insertion_point\n5\n7\n");
            assertQuery("SELECT array_sum(" +
                    "asks[2, 1:insertion_point(asks[1], 1.01 * asks[1, 1])]" +
                    ") volume FROM order_book")
                    .noLeakCheck()
                    .expectSize()
                    .returns("volume\n50.0\n29.0\n");
        });
    }

    @Test
    public void testVolumeDropoff() throws Exception {
        assertMemoryLeak(() -> {
            execute("INSERT INTO order_book VALUES " +
                    "(0, ARRAY[ [0.0,0,0,0,0,0], [20.0, 15, 13, 12, 18, 20] ], NULL), " +
                    "(1, ARRAY[ [0.0,0,0,0,0,0], [20.0, 25,  3,  7,  5,  2] ], NULL)"
            );
            String sql = "SELECT * FROM (SELECT " +
                    "array_avg(asks[2, 1:3]) top, " +
                    "array_avg(asks[2, 3:6]) deep " +
                    "FROM order_book) " +
                    "WHERE top > 3 * deep";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation    | Table      | Workers |
                            --------------------------------------------
                            |  0 | Projection   |            |       1 |
                            |* 1 | └─Table Scan | order_book |       1 |
                            --------------------------------------------
                            
                              0 - columns: [array_avg([](asks, 2, 1 : 3)) AS top, array_avg([](asks, 2, 3 : 6)) AS deep]
                              1 - filter: array_avg([](asks, 2, 1 : 3)) > 3 * array_avg([](asks, 2, 3 : 6))
                            """)
                    .assertsPlan("""
                            Filter filter: 3*deep<top
                                VirtualRecord
                                  functions: [memoize(array_avg(asks[2,1:3])),memoize(array_avg(asks[2,3:6]))]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: order_book
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("top\tdeep\n22.5\t5.0\n");
        });
    }
}
