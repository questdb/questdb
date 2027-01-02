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

package io.questdb.test.griffin.batch;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Deterministic regression tests for Round-2 optimiser, binder, and plan-verifier fixes.
 */
public class Round2OptimiserFixesTest extends AbstractCairoTest {

    @Test
    public void testPlanVerifierF3Queries() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t0 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE t1 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE t2 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE t3 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE t4 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE t5 (id INT, a INT, b INT, c LONG, d DOUBLE, e DECIMAL(18, 2), y VARCHAR, s SYMBOL, f BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t1 VALUES (0, -2, NULL, 29, 6.5, 148.25m, 'y3', 'a1', false, 1600025200000000::TIMESTAMP)");
                execute("INSERT INTO t2 VALUES (0, NULL, 0, -3, 9.5, NULL, 'y2', 'b1', false, 1600000000000000::TIMESTAMP), (1, NULL, 0, 17, 9.25, -49.25m, NULL, 'c1', true, 1600018000000000::TIMESTAMP), (2, 5, NULL, 5, 6.5, 257.25m, 'y3', 'd0', true, 1600018000000000::TIMESTAMP), (3, NULL, NULL, 22, 7.0, NULL, 'y2', 'a0', false, 1600018000000000::TIMESTAMP), (4, 2, -1, -10, 5.0, -5.25m, 'y4', 'c2', false, 1600018000000000::TIMESTAMP), (5, NULL, NULL, NULL, 9.5, -46.25m, 'y2', NULL, true, 1600082800000000::TIMESTAMP)");
                execute("INSERT INTO t3 VALUES (0, 5, 1, 26, 0.5, 178.25m, 'y2', 'e2', false, 1600000000000000::TIMESTAMP), (1, -1, NULL, 24, 2.25, 150.25m, NULL, 'b1', true, 1600050400000000::TIMESTAMP), (2, NULL, NULL, -4, -4.25, NULL, 'y1', 'b2', true, 1600075600000000::TIMESTAMP), (3, 2, 2, 7, 8.75, -25.25m, 'y0', 'b1', true, 1600100800000000::TIMESTAMP), (4, 2, 1, 15, -4.75, NULL, 'y3', 'a1', true, 1600133200000000::TIMESTAMP), (5, 0, 2, 6, 7.75, NULL, 'y1', 'c1', true, 1600201600000000::TIMESTAMP), (6, 4, 1, 6, -1.25, 178.25m, 'y3', 'b2', true, 1600201600000000::TIMESTAMP), (7, 5, 1, NULL, 0.25, 197.25m, NULL, 'c2', true, 1600223200000000::TIMESTAMP), (8, 4, 2, 22, NULL, 90.25m, NULL, 'b2', false, 1600284400000000::TIMESTAMP), (9, 2, -1, 19, NULL, 170.25m, 'y3', 'e2', false, 1600284400000000::TIMESTAMP), (10, 3, -1, NULL, 8.0, 252.25m, 'y0', 'e2', true, 1600349200000000::TIMESTAMP), (11, NULL, -1, 13, 4.25, 105.25m, 'y2', 'd2', true, 1600417600000000::TIMESTAMP), (12, 3, 0, -6, 7.75, NULL, 'y3', 'e2', true, 1600432000000000::TIMESTAMP), (13, NULL, 0, -7, 2.25, NULL, NULL, NULL, false, 1600432000000000::TIMESTAMP)");
                execute("INSERT INTO t4 VALUES (0, 0, 2, 14, 4.5, 93.25m, NULL, 'e1', false, 1600000000000000::TIMESTAMP), (1, NULL, 2, 26, 1.0, 261.25m, 'y1', 'a1', false, 1600046800000000::TIMESTAMP), (2, 3, -1, 15, 9.0, 182.25m, 'y3', 'a1', true, 1600046800000000::TIMESTAMP), (3, 5, 2, 16, -2.0, NULL, 'y1', 'c2', true, 1600086400000000::TIMESTAMP), (4, 0, 2, NULL, 0.5, 263.25m, 'y1', 'e2', false, 1600151200000000::TIMESTAMP), (5, 5, -1, 27, 9.75, 174.25m, 'y4', 'e1', false, 1600216000000000::TIMESTAMP), (6, -2, 1, NULL, 1.5, 129.25m, 'y4', '', true, 1600216000000000::TIMESTAMP), (7, 2, NULL, -6, 3.5, 74.25m, 'y0', 'a2', true, 1600262800000000::TIMESTAMP), (8, 4, -1, 0, -3.75, 102.25m, 'y2', 'd0', true, 1600270000000000::TIMESTAMP), (9, 5, NULL, NULL, 5.5, 173.25m, NULL, 'e2', false, 1600280800000000::TIMESTAMP), (10, NULL, 0, NULL, NULL, 155.25m, 'y1', 'a1', false, 1600349200000000::TIMESTAMP), (11, 0, 2, NULL, 2.75, 128.25m, NULL, 'b0', true, 1600388800000000::TIMESTAMP), (12, 5, NULL, 9, -3.5, 4.25m, 'y1', 'b2', false, 1600403200000000::TIMESTAMP), (13, -2, -1, 20, NULL, NULL, 'y1', 'b1', true, 1600450000000000::TIMESTAMP), (14, NULL, 1, NULL, -3.0, 140.25m, 'y3', 'a1', false, 1600450000000000::TIMESTAMP), (15, NULL, 0, 7, 0.75, -13.25m, 'y3', 'c1', false, 1600450000000000::TIMESTAMP), (16, NULL, -1, -6, 1.75, 131.25m, 'y0', 'd2', false, 1600468000000000::TIMESTAMP), (17, 2, NULL, 4, -1.25, 242.25m, 'y4', NULL, false, 1600493200000000::TIMESTAMP), (18, -2, -1, 16, 8.75, 122.25m, 'y2', 'e1', true, 1600525600000000::TIMESTAMP), (19, -1, 1, 16, -1.25, NULL, 'y1', 'b0', true, 1600525600000000::TIMESTAMP), (20, NULL, 1, 23, 4.0, 325.25m, 'y3', 'd2', true, 1600529200000000::TIMESTAMP), (21, 2, 1, -6, 1.75, NULL, 'y1', 'e0', false, 1600529200000000::TIMESTAMP), (22, -1, 2, 5, -1.0, 349.25m, 'y2', '', false, 1600532800000000::TIMESTAMP), (23, -1, NULL, -1, 2.0, 133.25m, 'y2', '', true, 1600586800000000::TIMESTAMP), (24, NULL, 1, 21, NULL, -31.25m, NULL, 'a2', false, 1600626400000000::TIMESTAMP)");
                execute("INSERT INTO t5 VALUES (0, 0, NULL, NULL, -3.75, -23.25m, 'y2', 'e1', false, 1600061200000000::TIMESTAMP), (1, -1, 2, 1, 8.25, 91.25m, 'y0', 'd0', false, 1600061200000000::TIMESTAMP), (2, 1, -1, 28, -1.5, 9.25m, 'y3', NULL, true, 1600061200000000::TIMESTAMP), (3, 5, NULL, 8, NULL, 271.25m, NULL, 'c0', false, 1600061200000000::TIMESTAMP), (4, -2, -1, NULL, NULL, 255.25m, 'y3', 'a2', true, 1600061200000000::TIMESTAMP), (5, NULL, NULL, 23, -3.25, -10.25m, 'y4', NULL, false, 1600086400000000::TIMESTAMP), (6, 4, NULL, 22, -0.75, 103.25m, 'y3', 'c1', false, 1600086400000000::TIMESTAMP), (7, NULL, 0, -7, 0.75, 65.25m, 'y1', 'b1', true, 1600129600000000::TIMESTAMP), (8, 5, 2, 18, 4.5, 91.25m, NULL, NULL, true, 1600162000000000::TIMESTAMP), (9, 3, 2, NULL, -4.25, -49.25m, 'y2', 'b0', true, 1600162000000000::TIMESTAMP), (10, 2, 1, 4, -3.75, 247.25m, 'y2', 'd0', false, 1600187200000000::TIMESTAMP), (11, 2, -1, -7, 0.75, 222.25m, 'y3', 'c2', false, 1600187200000000::TIMESTAMP), (12, 5, 2, 21, 6.5, 325.25m, 'y4', 'd1', true, 1600212400000000::TIMESTAMP), (13, 2, 0, 29, 7.0, 262.25m, 'y0', 'e1', true, 1600252000000000::TIMESTAMP), (14, 2, 0, 26, 4.0, 104.25m, 'y2', 'c2', false, 1600252000000000::TIMESTAMP), (15, 4, 0, 18, 0.75, 218.25m, 'y0', 'b2', true, 1600291600000000::TIMESTAMP), (16, 4, 1, 9, NULL, 91.25m, 'y4', NULL, true, 1600313200000000::TIMESTAMP), (17, NULL, 2, 5, 5.0, 161.25m, 'y2', NULL, true, 1600381600000000::TIMESTAMP), (18, -2, 1, 1, 6.0, NULL, NULL, '', true, 1600442800000000::TIMESTAMP), (19, -1, -1, 23, -1.5, 276.25m, 'y3', NULL, true, 1600457200000000::TIMESTAMP), (20, 4, -1, -9, 0.25, 25.25m, 'y2', '', true, 1600475200000000::TIMESTAMP), (21, 4, NULL, NULL, 9.0, 0.25m, 'y4', NULL, false, 1600475200000000::TIMESTAMP), (22, NULL, 0, 19, NULL, 68.25m, 'y0', 'b2', false, 1600543600000000::TIMESTAMP), (23, -2, 0, 27, 9.0, -2.25m, 'y3', 'b2', true, 1600601200000000::TIMESTAMP), (24, NULL, 1, -1, -1.75, 136.25m, 'y3', 'c0', true, 1600619200000000::TIMESTAMP), (25, -1, 0, -1, 8.0, 6.25m, 'y1', 'e1', true, 1600619200000000::TIMESTAMP), (26, 2, 2, 27, 6.5, NULL, 'y0', 'a2', true, 1600658800000000::TIMESTAMP), (27, 4, -1, -1, 5.0, NULL, 'y1', 'd0', false, 1600666000000000::TIMESTAMP), (28, -2, 2, 2, 7.0, 84.25m, NULL, 'b1', true, 1600694800000000::TIMESTAMP), (29, -2, NULL, -6, 0.75, 42.25m, NULL, 'd0', true, 1600694800000000::TIMESTAMP), (30, 5, 0, 22, -0.5, -29.25m, 'y1', 'b2', true, 1600712800000000::TIMESTAMP), (31, 1, 1, 23, NULL, 16.25m, NULL, 'e1', false, 1600745200000000::TIMESTAMP), (32, 4, -1, 25, NULL, -23.25m, 'y4', 'a0', false, 1600745200000000::TIMESTAMP), (33, 4, 2, 14, 0.25, 347.25m, 'y1', 'e1', true, 1600745200000000::TIMESTAMP), (34, 0, 0, 24, -3.0, 33.25m, NULL, 'b1', false, 1600802800000000::TIMESTAMP), (35, NULL, 1, -3, 5.25, 137.25m, 'y0', 'e1', false, 1600806400000000::TIMESTAMP), (36, 5, 0, 14, 1.25, 193.25m, 'y4', NULL, true, 1600867600000000::TIMESTAMP), (37, -2, 0, NULL, NULL, 60.25m, 'y1', 'c0', true, 1600910800000000::TIMESTAMP), (38, 0, NULL, 6, -3.25, 136.25m, 'y3', 'c0', false, 1600925200000000::TIMESTAMP), (39, 4, 1, NULL, 6.25, 24.25m, 'y1', 'a0', false, 1600925200000000::TIMESTAMP)");

                // Q0: no t5.ts matches any t3.ts, so correlated min(z1.e) is NULL for every row;
                // in QuestDB NULL >= NULL is true, matching the 3 rows of t5 where e IS NULL (id=18,a=-2 -> 20; id=26,a=2 -> 24; id=27,a=4 -> 23).
                // Q1: w0 has 5 distinct t3.y groups (including NULL), each with g20 = 4; sum(3.25) over 5 * 40 rows = 650 > 4.25 -> 5 rows of 4.
                // Q2: w0 has 19 distinct t4.ts groups; 0.25m > 43.25m is always false, so RIGHT JOIN yields 19 NULL-extended rows (empty DECIMAL).
                final String[][] cases = {
                        {
                                "SELECT x0.e c2, x0.e c3, (x0.id - x0.a) c4 FROM t5 x0 WHERE (x0.e >= (SELECT min(z1.e) v FROM t3 z1 WHERE (x0.ts = z1.ts) AND (x0.b < z1.id) AND (z1.y IS NOT NULL)))",
                                "c2\tc3\tc4\n\t\t20\n\t\t23\n\t\t24\n"
                        },
                        {
                                "WITH w0 AS (SELECT x5.y, max((4)) g20 FROM (t3) x5) SELECT c31 FROM (SELECT CASE WHEN (x21.g20 < 7) THEN x21.g20 END c31 FROM w0 x21 WHERE (4.25 < (SELECT sum(3.25) FROM (w0 CROSS JOIN t5))))",
                                "c31\n4\n4\n4\n4\n4\n"
                        },
                        {
                                "WITH w0 AS (SELECT x0.ts k1, sum(x0.c) g2 FROM t4 x0) SELECT c21 FROM (SELECT x18.c16 c21 FROM (SELECT 43.25m c16, 0.25m c17 FROM (w0 x4 FULL JOIN w0 x5 ON (x4.g2 = x5.g2))) x18 RIGHT JOIN w0 x19 ON (CASE WHEN (x18.c17 > x18.c16) THEN x19.k1 END = '2020-09-25T02:00:00.000000Z'))",
                                "c21\n" + "\n".repeat(19)
                        }
                };

                for (int i = 0; i < cases.length; i++) {
                    final String batch = runSql(QueryEngine.BATCH, cases[i][0]);
                    TestUtils.assertEquals("query #" + i, sortLines(cases[i][1]), sortLines(batch));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testWindowOverAggregateInSingleSelect() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS (SELECT x::INT a, (x % 3)::INT k, (x % 2)::INT g, x::DOUBLE p FROM long_sequence(30))");
                // Independent arithmetic over x = 1..30:
                // k=0: 165, k=1: 145, k=2: 155, total = 465.
                // (g, k): (0,0)=90, (0,1)=80, (0,2)=70 (g=0 sum=240, avg=80.0);
                //         (1,0)=75, (1,1)=65, (1,2)=85 (g=1 sum=225, avg=75.0).
                final String[][] cases = {
                        {
                                "SELECT k, sum(a) s, rank() OVER (ORDER BY sum(a)) r FROM t GROUP BY k ORDER BY k",
                                """
                                        k\ts\tr
                                        0\t165\t3
                                        1\t145\t1
                                        2\t155\t2
                                        """
                        },
                        {
                                "SELECT k, sum(a) * 100.0 / sum(sum(a)) OVER () r FROM t GROUP BY k ORDER BY k",
                                "k\tr\n"
                                        + "0\t" + (165 * 100.0 / 465) + "\n"
                                        + "1\t" + (145 * 100.0 / 465) + "\n"
                                        + "2\t" + (155 * 100.0 / 465) + "\n"
                        },
                        {
                                "SELECT g, k, sum(a) s, avg(sum(a)) OVER (PARTITION BY g) avg_s, rank() OVER (PARTITION BY g ORDER BY sum(a) DESC) r FROM t GROUP BY g, k ORDER BY g, k",
                                """
                                        g\tk\ts\tavg_s\tr
                                        0\t0\t90\t80.0\t1
                                        0\t1\t80\t80.0\t2
                                        0\t2\t70\t80.0\t3
                                        1\t0\t75\t75.0\t2
                                        1\t1\t65\t75.0\t3
                                        1\t2\t85\t75.0\t1
                                        """
                        },
                        {
                                "SELECT k, sum(a) s, rank() OVER (ORDER BY s DESC) r FROM t GROUP BY k HAVING sum(a) > 100 ORDER BY k",
                                """
                                        k\ts\tr
                                        0\t165\t1
                                        1\t145\t3
                                        2\t155\t2
                                        """
                        },
                        {
                                "SELECT g, k, grouping(g) + grouping(k) lochierarchy, sum(a) s, rank() OVER (PARTITION BY grouping(g) + grouping(k), CASE WHEN grouping(k) = 0 THEN g END ORDER BY sum(a) DESC) r FROM t GROUP BY ROLLUP(g, k) ORDER BY lochierarchy DESC, CASE WHEN grouping(g) + grouping(k) = 0 THEN g END, r, k",
                                """
                                        g\tk\tlochierarchy\ts\tr
                                        null\tnull\t2\t465\t1
                                        0\tnull\t1\t240\t1
                                        1\tnull\t1\t225\t2
                                        0\t0\t0\t90\t1
                                        0\t1\t0\t80\t2
                                        0\t2\t0\t70\t3
                                        1\t2\t0\t85\t1
                                        1\t0\t0\t75\t2
                                        1\t1\t0\t65\t3
                                        """
                        }
                };
                for (int i = 0; i < cases.length; i++) {
                    TestUtils.assertEquals("window-over-agg #" + i, cases[i][1], runSql(QueryEngine.BATCH, cases[i][0]));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testScalarSubqueries() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS (SELECT x::INT a, (x % 3)::INT k, (x * 10)::DOUBLE m FROM long_sequence(6))");
                execute("CREATE TABLE u AS (SELECT x::INT a, (x % 3)::INT k, (x * 2)::INT v FROM long_sequence(4))");
                execute("CREATE TABLE empty_u (a INT, v INT)");

                // t.a = 1..6, t.m = 10..60 (max m = 60); u.a = 1..4 (min=1, max=4), u.v = 2,4,6,8
                final String[][] cases = {
                        // SELECT list: bare, arithmetic, CASE WHEN (TPC-DS Q9 shape), coalesce, empty LIMIT 1 -> NULL
                        {
                                "SELECT (SELECT max(a) FROM u) mx",
                                "mx\n4\n"
                        },
                        {
                                "SELECT a, a + (SELECT max(a) FROM u) s FROM t ORDER BY a",
                                "a\ts\n1\t5\n2\t6\n3\t7\n4\t8\n5\t9\n6\t10\n"
                        },
                        {
                                "SELECT CASE WHEN (SELECT count() FROM u) > 2 THEN (SELECT max(v) FROM u) ELSE (SELECT min(v) FROM u) END res",
                                "res\n8\n"
                        },
                        {
                                "SELECT a, coalesce((SELECT v FROM empty_u LIMIT 1), 99) c FROM t WHERE a <= 2 ORDER BY a",
                                "a\tc\n1\t99\n2\t99\n"
                        },
                        // SELECT with GROUP BY and keyless aggregate
                        {
                                "SELECT k, sum(a) s, (SELECT max(v) FROM u) mv FROM t GROUP BY k ORDER BY k",
                                "k\ts\tmv\n0\t9\t8\n1\t5\t8\n2\t7\t8\n"
                        },
                        {
                                "SELECT sum(a) + (SELECT max(a) FROM u) total FROM t",
                                "total\n25\n"
                        },
                        // Correlated scalar subquery in SELECT list
                        {
                                "SELECT t.a, (SELECT max(u.v) FROM u WHERE u.a = t.a) mv FROM t ORDER BY t.a",
                                "a\tmv\n1\t2\n2\t4\n3\t6\n4\t8\n5\tnull\n6\tnull\n"
                        },
                        // WHERE: arithmetic, = (SELECT..) + 1, non-timestamp BETWEEN, coalesce, CASE result
                        {
                                "SELECT a FROM t WHERE m > (50 / 100.0) * (SELECT max(m) FROM t) ORDER BY a",
                                "a\n4\n5\n6\n"
                        },
                        {
                                "SELECT a FROM t WHERE a = (SELECT max(a) FROM u) + 1 ORDER BY a",
                                "a\n5\n"
                        },
                        {
                                "SELECT a FROM t WHERE a BETWEEN (SELECT min(a) FROM u) + 1 AND (SELECT max(a) FROM u) - 1 ORDER BY a",
                                "a\n2\n3\n"
                        },
                        {
                                "SELECT a FROM t WHERE a BETWEEN (SELECT min(a) FROM u) AND (SELECT max(a) FROM u) ORDER BY a",
                                "a\n1\n2\n3\n4\n"
                        },
                        {
                                "SELECT a FROM t WHERE a = coalesce((SELECT a FROM empty_u LIMIT 1), 3) ORDER BY a",
                                "a\n3\n"
                        },
                        {
                                "SELECT a FROM t WHERE CASE WHEN a > 2 THEN (SELECT max(a) FROM u) ELSE 1 END = a ORDER BY a",
                                "a\n1\n4\n"
                        },
                };

                for (int i = 0; i < cases.length; i++) {
                    final String sql = cases[i][0];
                    final String expected = cases[i][1];
                    TestUtils.assertEquals("BATCH scalar #" + i + ": " + sql, expected, runSql(QueryEngine.BATCH, sql));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testMaterializedCteSharedProducerIsolation() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS (SELECT x::INT a, (x % 4)::INT b, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE w AS (SELECT ('s' || (x % 4))::SYMBOL s, (x * 10)::DOUBLE p, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");

                // Exact failing forms from Round-2 H1 + hint & differing readers (columns, ORDER BY, LIMIT, WHERE, twap)
                final StringBuilder cte0 = new StringBuilder("ts\ta\n");
                for (int pass = 0; pass < 2; pass++) {
                    for (int x = 1; x <= 10; x++) {
                        cte0.append(String.format("2024-01-01T00:%02d:00.000000Z\t%d\n", x - 1, x));
                    }
                }
                final StringBuilder cte1 = new StringBuilder("ts\ta\n");
                for (int x = 36; x <= 40; x++) {
                    cte1.append(String.format("2024-01-01T00:%02d:00.000000Z\t%d\n", x - 1, x));
                }
                for (int x = 1; x <= 40; x++) {
                    cte1.append(String.format("2024-01-01T00:%02d:00.000000Z\t%d\n", x - 1, x));
                }
                final StringBuilder cte8 = new StringBuilder("ts\ta\n");
                for (int x = 1; x <= 5; x++) {
                    cte8.append(String.format("2024-01-01T00:%02d:00.000000Z\t%d\n", x - 1, x));
                }
                for (int pass = 0; pass < 2; pass++) {
                    for (int x = 1; x <= 3; x++) {
                        cte8.append(String.format("2024-01-01T00:%02d:00.000000Z\t%d\n", x - 1, x));
                    }
                }
                final String[][] cteCases = {
                        {
                                "WITH c AS MATERIALIZED (SELECT ts, a FROM t LIMIT 10) SELECT * FROM c UNION ALL SELECT * FROM c",
                                cte0.toString()
                        },
                        {
                                "WITH c AS MATERIALIZED (SELECT ts, a FROM t ORDER BY ts, a) SELECT * FROM (SELECT * FROM c LIMIT -5) UNION ALL SELECT * FROM c",
                                cte1.toString()
                        },
                        {
                                "WITH c AS MATERIALIZED (SELECT * FROM t ORDER BY a, ts) SELECT count() FROM (SELECT * FROM c LIMIT 3) y JOIN c x ON x.ts = y.ts",
                                "count\n3\n"
                        },
                        {
                                // s0: 600/5=120, s3: 550/5=110, s2: 500/5=100, s1: 450/5=90 -> top 2 are s0, s3
                                "WITH c AS MATERIALIZED (SELECT s, sum(p) t, sum(p) / count() q FROM w GROUP BY s) SELECT s, q FROM (SELECT * FROM c ORDER BY t DESC LIMIT 2) UNION ALL SELECT s, q FROM c",
                                "s\tq\ns0\t120.0\ns0\t120.0\ns1\t90.0\ns2\t100.0\ns3\t110.0\ns3\t110.0\n"
                        },
                        {
                                // b=0 top 3 DESC: 40, 36, 32; a<=4 -> b in {1, 2, 3, 0}
                                "WITH c AS (SELECT ts, a, b FROM t) SELECT /*+ materialize(c) */ a FROM (SELECT a FROM c WHERE b = 0 ORDER BY a DESC LIMIT 3) UNION ALL SELECT b FROM c WHERE a <= 4",
                                "a\n0\n1\n2\n3\n32\n36\n40\n"
                        },
                        {
                                // 20 observations 1m apart, p = 10..200: sum_{i=1..19}(10*i)/19 = 100.0
                                "WITH c AS MATERIALIZED (SELECT ts, p FROM w) SELECT twap(p, ts) tw FROM c UNION ALL SELECT twap(p, ts) tw FROM c",
                                "tw\n100.0\n100.0\n"
                        },
                        // L3: AS NOT MATERIALIZED respected even when body ends in HAVING, ORDER BY, LIMIT, DISTINCT
                        {
                                "WITH c AS NOT MATERIALIZED (SELECT s, sum(p) sp FROM w GROUP BY s HAVING sum(p) > 0) SELECT * FROM c UNION ALL SELECT * FROM c",
                                "s\tsp\ns0\t600.0\ns0\t600.0\ns1\t450.0\ns1\t450.0\ns2\t500.0\ns2\t500.0\ns3\t550.0\ns3\t550.0\n"
                        },
                        {
                                "WITH c AS NOT MATERIALIZED (SELECT DISTINCT s FROM w ORDER BY s LIMIT 3) SELECT * FROM c UNION ALL SELECT * FROM c",
                                "s\ns0\ns0\ns1\ns1\ns2\ns2\n"
                        },
                        // L4: outer materialize(a) preserves inner materialize(b)
                        {
                                "WITH a AS (SELECT ts, a FROM t LIMIT 5), b AS (SELECT ts, a FROM t LIMIT 3) SELECT /*+ materialize(a) */ * FROM a UNION ALL SELECT /*+ materialize(b) */ * FROM b UNION ALL SELECT * FROM b",
                                cte8.toString()
                        }
                };

                for (int i = 0; i < cteCases.length; i++) {
                    final String batch = runSql(QueryEngine.BATCH, cteCases[i][0]);
                    TestUtils.assertEquals("H1/L3/L4 query #" + i, sortLines(cteCases[i][1]), sortLines(batch));
                }

                // Exact row counts for the two ISSUES.md queries (10+10=20 rows, 5+40=45 rows)
                TestUtils.assertEquals(
                        "cnt\n20\n",
                        runSql(QueryEngine.BATCH, "SELECT count() cnt FROM (WITH c AS MATERIALIZED (SELECT ts, a FROM t LIMIT 10) SELECT * FROM c UNION ALL SELECT * FROM c)")
                );
                TestUtils.assertEquals(
                        "cnt\n45\n",
                        runSql(QueryEngine.BATCH, "SELECT count() cnt FROM (WITH c AS MATERIALIZED (SELECT ts, a FROM t ORDER BY ts, a) SELECT * FROM (SELECT * FROM c LIMIT -5) UNION ALL SELECT * FROM c)")
                );
                // L4: misspelled CTE name in materialize hint produces a note in EXPLAIN
                final String misspelledExplain = explainSql(
                        QueryEngine.BATCH,
                        "WITH c AS (SELECT ts, a FROM t) SELECT /*+ materialize(missing_cte) */ * FROM c"
                );
                TestUtils.assertContains(misspelledExplain, "no CTE of that name");

                // L5: volatile MATERIALIZED CTE is computed once across self-join in BATCH
                TestUtils.assertEquals(
                        "cnt\n10\n",
                        runSql(QueryEngine.BATCH, "WITH c AS MATERIALIZED (SELECT x id, rnd_int(1, 1_000_000_000, 0) r FROM long_sequence(10)) SELECT count() cnt FROM c a JOIN c b ON a.id = b.id AND a.r = b.r")
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testIsOrderedAndHaversineInReversedSampleBy() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE a (v INT, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO a VALUES
                        -- hour 00: strictly rising (isOrdered = true)
                        (1, 0.0, 0.0, '2024-01-01T00:05:00.000000Z'),
                        (2, 0.0, 1.0, '2024-01-01T00:10:00.000000Z'),
                        (3, 1.0, 1.0, '2024-01-01T00:15:00.000000Z'),
                        -- hour 01: strictly falling (isOrdered = false)
                        (9, 1.0, 1.0, '2024-01-01T01:05:00.000000Z'),
                        (5, 1.0, 2.0, '2024-01-01T01:10:00.000000Z'),
                        (1, 2.0, 2.0, '2024-01-01T01:15:00.000000Z'),
                        -- hour 02: unsorted (isOrdered = false)
                        (1, 0.0, 0.0, '2024-01-01T02:05:00.000000Z'),
                        (5, 0.0, 2.0, '2024-01-01T02:10:00.000000Z'),
                        (3, 2.0, 0.0, '2024-01-01T02:15:00.000000Z'),
                        -- hour 03: rising with NULLs (NULLs ignored -> true)
                        (NULL, 0.0, 0.0, '2024-01-01T03:05:00.000000Z'),
                        (10, 0.0, 1.0, '2024-01-01T03:10:00.000000Z'),
                        (20, 1.0, 1.0, '2024-01-01T03:15:00.000000Z')
                        """);

                final String descSql = "SELECT ts, isOrdered(v) ord FROM a SAMPLE BY 1h ORDER BY ts DESC";
                final String expectedDesc = """
                        ts\tord
                        2024-01-01T03:00:00.000000Z\ttrue
                        2024-01-01T02:00:00.000000Z\tfalse
                        2024-01-01T01:00:00.000000Z\tfalse
                        2024-01-01T00:00:00.000000Z\ttrue
                        """;
                TestUtils.assertEquals(expectedDesc, runSql(QueryEngine.LEGACY, descSql));
                TestUtils.assertEquals(expectedDesc, runSql(QueryEngine.BATCH, descSql));

                final String negLimitSql = "SELECT ts, isOrdered(v) ord FROM a SAMPLE BY 1h LIMIT -2";
                final String expectedNegLimit = """
                        ts\tord
                        2024-01-01T02:00:00.000000Z\tfalse
                        2024-01-01T03:00:00.000000Z\ttrue
                        """;
                TestUtils.assertEquals(expectedNegLimit, runSql(QueryEngine.LEGACY, negLimitSql));
                TestUtils.assertEquals(expectedNegLimit, runSql(QueryEngine.BATCH, negLimitSql));

                final String havSql = "SELECT ts, round(haversine_dist_deg(lat, lon, ts), 4) d FROM a SAMPLE BY 1h ORDER BY ts DESC";
                final String expectedHav = """
                        ts\td
                        2024-01-01T03:00:00.000000Z\t222.3929
                        2024-01-01T02:00:00.000000Z\t536.8721
                        2024-01-01T01:00:00.000000Z\t222.376
                        2024-01-01T00:00:00.000000Z\t222.3929
                        """;
                TestUtils.assertEquals(expectedHav, runSql(QueryEngine.BATCH, havSql));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testIndexedSymbolSubqueryAndSemiJoinPlacement() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE ix (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ix SELECT ('k' || (x % 50))::SYMBOL, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(200)");
                execute("CREATE TABLE a (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO a SELECT ('k' || (x % 20))::SYMBOL, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(100)");
                execute("CREATE TABLE q (s SYMBOL, r LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO q SELECT ('k' || (x % 20))::SYMBOL, x * 10, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(100)");
                execute("CREATE TABLE small (s SYMBOL)");
                execute("INSERT INTO small VALUES ('k1'), ('k2')");

                // H2: indexed SYMBOL behind subquery/view/join stays on index scan (not Hash Semi Join)
                // ix: x in 1..200 with x % 50 in {1, 2} -> {1, 2, 51, 52, 101, 102, 151, 152}, sum = 612
                final String behindSubquery = "SELECT sum(v) s FROM (SELECT * FROM ix) WHERE s IN (SELECT s FROM small)";
                final String behindSubPlan = explainSql(QueryEngine.BATCH, behindSubquery);
                TestUtils.assertContains(behindSubPlan, "Index");
                Assert.assertFalse("expected index scan, not Hash Semi Join:\n" + behindSubPlan, behindSubPlan.contains("Hash Semi Join"));
                TestUtils.assertEquals("s\n612\n", runSql(QueryEngine.BATCH, behindSubquery));

                // ix ASOF JOIN q: x <= 100 matches q.r = 10*x; x > 100 matches last q.r = 1000 -> 612 + 10*(1+2+51+52) + 4*1000 = 5672
                final String behindJoin = "SELECT sum(ix.v + q.r) s FROM ix ASOF JOIN q WHERE ix.s IN (SELECT s FROM small)";
                final String behindJoinPlan = explainSql(QueryEngine.BATCH, behindJoin);
                TestUtils.assertContains(behindJoinPlan, "Index");
                TestUtils.assertEquals("s\n5672\n", runSql(QueryEngine.BATCH, behindJoin));

                // H2: non-indexed SYMBOL semi-join over ASOF/LT/LEFT pushes semi-join below outer/temporal join
                // a: x in 1..100 with x % 20 in {1, 2} -> 10 rows summing to 415; a.v + q.r = 11*x -> 4565
                final String asofSemi = "SELECT sum(a.v + q.r) s FROM a ASOF JOIN q WHERE a.s IN (SELECT s FROM small)";
                final String asofPlan = explainSql(QueryEngine.BATCH, asofSemi);
                Assert.assertTrue("expected Hash Semi Join below ASOF Join:\n" + asofPlan,
                        asofPlan.indexOf("AsOf Join") < asofPlan.indexOf("Hash Semi Join"));
                TestUtils.assertEquals("s\n4565\n", runSql(QueryEngine.BATCH, asofSemi));

                final String leftSemi = "SELECT count() c FROM a LEFT JOIN q ON a.v = q.r WHERE a.s IN (SELECT s FROM small)";
                TestUtils.assertEquals("c\n10\n", runSql(QueryEngine.BATCH, leftSemi));

                // M5: duplicate SYMBOL IN subquery deduplicates to a single Hash Semi Join
                final String dupSemi = "SELECT sum(v) s FROM a WHERE s IN (SELECT s FROM small) AND s IN (SELECT s FROM small)";
                final String dupPlan = explainSql(QueryEngine.BATCH, dupSemi);
                final int firstIdx = dupPlan.indexOf("Hash Semi Join");
                Assert.assertTrue("expected Hash Semi Join:\n" + dupPlan, firstIdx >= 0);
                Assert.assertEquals("expected single Hash Semi Join:\n" + dupPlan, -1, dupPlan.indexOf("Hash Semi Join", firstIdx + 1));
                TestUtils.assertEquals("s\n415\n", runSql(QueryEngine.BATCH, dupSemi));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testLongDisjunctionAndConjunctionOverJoinNoStackOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a INT)");
            execute("CREATE TABLE u (id INT, a INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
            execute("INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)");

            final StringBuilder orSql = new StringBuilder("SELECT t.id FROM t, u WHERE ");
            for (int i = 0; i < 12_000; i++) {
                if (i > 0) {
                    orSql.append(" OR ");
                }
                orSql.append("(t.a = u.a AND t.id = ").append(i == 11_999 ? 2 : (i + 100)).append(')');
            }
            final String expected = "id\n2\n";
            TestUtils.assertEquals(expected, runSql(QueryEngine.LEGACY, orSql.toString()));
            TestUtils.assertEquals(expected, runSql(QueryEngine.BATCH, orSql.toString()));

            final StringBuilder andSql = new StringBuilder("SELECT t.id FROM t JOIN u ON t.a = u.a WHERE (t.id = 1 OR t.id = 2)");
            for (int i = 0; i < 12_000; i++) {
                andSql.append(" AND t.id > ").append(-1 - i);
            }
            andSql.append(" ORDER BY t.id");
            final String expectedAnd = "id\n1\n2\n";
            TestUtils.assertEquals(expectedAnd, runSql(QueryEngine.LEGACY, andSql.toString()));
            TestUtils.assertEquals(expectedAnd, runSql(QueryEngine.BATCH, andSql.toString()));
        });
    }

    @Test
    public void testWindowTopNPreservesTimestampAndOrderSensitiveAggregates() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (p DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        (11.0, '2024-01-01T00:00:00.000000Z'),
                        (4.0,  '2024-01-01T00:01:00.000000Z'),
                        (15.0, '2024-01-01T00:02:00.000000Z'),
                        (2.0,  '2024-01-01T00:03:00.000000Z'),
                        (8.0,  '2024-01-01T00:04:00.000000Z'),
                        (1.0,  '2024-01-01T00:05:00.000000Z')
                        """);

                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    // M1: CTAS preserves designated timestamp without explicit TIMESTAMP(ts), and works with PARTITION BY DAY
                    execute("CREATE TABLE top_plain AS (SELECT ts, p FROM (SELECT ts, p, row_number() OVER (ORDER BY p DESC) rn FROM t) WHERE rn <= 4)");
                    try (TableReader reader = getReader("top_plain")) {
                        Assert.assertEquals(0, reader.getMetadata().getTimestampIndex());
                    }
                    execute("CREATE TABLE top_part AS (SELECT ts, p FROM (SELECT ts, p, row_number() OVER (ORDER BY p DESC) rn FROM t) WHERE rn <= 4) PARTITION BY DAY");
                    try (TableReader reader = getReader("top_part")) {
                        Assert.assertEquals(0, reader.getMetadata().getTimestampIndex());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }

                // M1: twap, sparkline, first, last preserve time order (top 4 by p DESC are 15, 11, 8, 4 -> in ts order: (0m,11), (1m,4), (2m,15), (4m,8))
                // twap = (11*1 + 4*1 + 15*2) / 4 = 11.25; sparkline bins [4, 0, 7, 2] -> ▅▁█▃
                final String[][] m1Cases = {
                        {"SELECT twap(p, ts) tw FROM (SELECT ts, p, row_number() OVER (ORDER BY p DESC) rn FROM t) WHERE rn <= 4", "tw\n11.25\n"},
                        {"SELECT sparkline(p) sp FROM (SELECT ts, p, row_number() OVER (ORDER BY p DESC) rn FROM t) WHERE rn <= 4", "sp\n▅▁█▃\n"},
                        {"SELECT first(p) f, last(p) l FROM (SELECT ts, p, row_number() OVER (ORDER BY p DESC) rn FROM t) WHERE rn <= 4", "f\tl\n11.0\t8.0\n"}
                };
                for (int i = 0; i < m1Cases.length; i++) {
                    TestUtils.assertEquals("M1 query #" + i, m1Cases[i][1], runSql(QueryEngine.BATCH, m1Cases[i][0]));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testInAndExistsNegativeZeroDoubleAndFloatParity() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, d DOUBLE, f FLOAT)");
                execute("INSERT INTO t VALUES (1, -0.0, -0.0::FLOAT), (2, 0.0, 0.0::FLOAT), (3, 1.5, 1.5::FLOAT), (4, NULL, NULL), (5, 2.5, 2.5::FLOAT), (6, -2.5, -2.5::FLOAT)");
                execute("CREATE TABLE u (d DOUBLE, f FLOAT)");
                execute("INSERT INTO u VALUES (0.0, 0.0::FLOAT), (2.5, 2.5::FLOAT)");
                execute("CREATE TABLE u_neg (d DOUBLE, f FLOAT)");
                execute("INSERT INTO u_neg VALUES (-0.0, -0.0::FLOAT), (2.5, 2.5::FLOAT)");

                // Correlated EXISTS and DOUBLE/FLOAT IN subqueries are joined on BATCH; -0.0 and +0.0 must match symmetrically
                final String[][] batchCases = {
                        {"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.d = t.d) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.f = t.f) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u_neg WHERE u_neg.d = t.d) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.d = t.d) ORDER BY id", "id\n3\n4\n6\n"},
                        {"SELECT id FROM t WHERE d IN (SELECT d FROM u) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE f IN (SELECT f FROM u) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE d IN (SELECT d FROM u_neg) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE f IN (SELECT f FROM u_neg) ORDER BY id", "id\n1\n2\n5\n"},
                        {"SELECT id FROM t WHERE d NOT IN (SELECT d FROM u) ORDER BY id", "id\n3\n4\n6\n"},
                        {"SELECT id FROM t WHERE f NOT IN (SELECT f FROM u) ORDER BY id", "id\n3\n4\n6\n"},
                        {"SELECT id FROM t WHERE id = 3 OR d IN (SELECT d FROM u) ORDER BY id", "id\n1\n2\n3\n5\n"},
                        {"SELECT id FROM t WHERE id = 3 OR f IN (SELECT f FROM u) ORDER BY id", "id\n1\n2\n3\n5\n"}
                };
                for (int i = 0; i < batchCases.length; i++) {
                    TestUtils.assertEquals("BATCH M2-float #" + i, batchCases[i][1], runSql(QueryEngine.BATCH, batchCases[i][0]));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testGuardedFallibleSubqueriesAndNonCorrelatedWindowInOr() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE ch (id INT, c VARCHAR)");
                execute("INSERT INTO ch VALUES (1, 'x'), (2, '10'), (3, '20'), (4, '30')");
                execute("CREATE TABLE bi (x INT)");
                execute("INSERT INTO bi VALUES (10), (30)");

                // M4: short-circuit guard prevents c::INT from running on c = 'x' (nested IN/EXISTS below OR/CASE is BATCH-only)
                final String[] m4Queries = {
                        "SELECT id FROM ch WHERE c = 'x' OR c::INT IN (SELECT x FROM bi) ORDER BY id",
                        "SELECT id FROM ch WHERE CASE WHEN c = 'x' THEN true ELSE c::INT IN (SELECT x FROM bi) END ORDER BY id",
                        "SELECT id FROM ch WHERE CASE c WHEN 'x' THEN true ELSE c::INT IN (SELECT x FROM bi) END ORDER BY id",
                        "SELECT id FROM ch WHERE c = 'x' OR EXISTS (SELECT 1 FROM bi WHERE bi.x = c::INT) ORDER BY id"
                };
                final String expected = "id\n1\n2\n4\n";
                for (int i = 0; i < m4Queries.length; i++) {
                    TestUtils.assertEquals("BATCH M4 #" + i, expected, runSql(QueryEngine.BATCH, m4Queries[i]));
                }

                // L1: non-correlated WindowPlan inside IN below OR must not fail as correlated scalar subquery
                final String l1Sql = "SELECT id FROM ch WHERE id = 4 OR id IN (SELECT rn FROM (SELECT row_number() OVER (ORDER BY x) rn FROM bi)) ORDER BY id";
                final String l1Expected = "id\n1\n2\n4\n";
                TestUtils.assertEquals(l1Expected, runSql(QueryEngine.BATCH, l1Sql));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testRangePushdownPastSemiLeftAndDerivedDeduplicated() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t SELECT x::INT, ('v' || x)::VARCHAR, timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(48)");
                execute("CREATE TABLE u (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO u SELECT x::INT, ('v' || x)::VARCHAR, timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(48)");
                execute("CREATE TABLE flt (a INT)");
                execute("INSERT INTO flt VALUES (10), (30), (40)");

                // M6: range pushed past SEMI step onto t (INT IN subquery is joined on BATCH)
                final String pastSemi = "SELECT t.a FROM t JOIN u ON t.ts = u.ts WHERE u.ts > '2024-01-02T00:00:00.000000Z' AND t.a IN (SELECT a FROM flt) ORDER BY t.a";
                final String pastSemiPlan = explainSql(QueryEngine.BATCH, pastSemi);
                TestUtils.assertContains(pastSemiPlan, "Interval Scan");
                TestUtils.assertEquals("a\n30\n40\n", runSql(QueryEngine.BATCH, pastSemi));

                // M6: range pulled out of derived table / CTE onto joined table
                final String fromDerived = "SELECT t.a FROM (SELECT * FROM u WHERE ts > '2024-01-02T20:00:00.000000Z') d JOIN t ON t.ts = d.ts ORDER BY t.a";
                final String fromDerivedPlan = explainSql(QueryEngine.BATCH, fromDerived);
                final int firstInterval = fromDerivedPlan.indexOf("Interval Scan");
                Assert.assertTrue("expected two Interval Scans:\n" + fromDerivedPlan,
                        firstInterval >= 0 && fromDerivedPlan.indexOf("Interval Scan", firstInterval + 1) > firstInterval);
                TestUtils.assertEquals("a\n46\n47\n48\n", runSql(QueryEngine.BATCH, fromDerived));

                // M6: LEFT JOIN preserves outer NULL semantics when pushing range onto slave
                final String leftRange = "SELECT t.a, u.a ua FROM t LEFT JOIN u ON t.a = u.a WHERE t.a > 45 ORDER BY t.a";
                TestUtils.assertEquals("a\tua\n46\t46\n47\t47\n48\t48\n", runSql(QueryEngine.BATCH, leftRange));

                // L0: duplicate range on both sides of a join does not duplicate the filter on t
                final String dupRange = "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.a > 45 AND u.a > 45 ORDER BY t.a";
                final String dupRangePlan = explainSql(QueryEngine.BATCH, dupRange);
                Assert.assertFalse("duplicate predicate on t:\n" + dupRangePlan, dupRangePlan.contains("a > 45 and a > 45"));
                TestUtils.assertEquals("a\n46\n47\n48\n", runSql(QueryEngine.BATCH, dupRange));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSemiJoinReductionSkipsFallibleUnreadInput() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE bad (k INT, s VARCHAR)");
                execute("INSERT INTO bad VALUES (1, 'not_an_int')");
                execute("CREATE TABLE empty_src (k INT)");

                // M8 / join L5: empty_src returns 0 rows so bad's fallible cast must never be forced early by SemiJoinReduction
                final String sql = "SELECT b.k FROM empty_src e JOIN (SELECT k, s::INT v FROM bad) b ON e.k = b.k WHERE e.k > 0";
                TestUtils.assertEquals("k\n", runSql(QueryEngine.LEGACY, sql));
                TestUtils.assertEquals("k\n", runSql(QueryEngine.BATCH, sql));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testRangeExistsAndStatsFreeRewrites() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE d (id INT, a INT, da DOUBLE)");
                execute("INSERT INTO d VALUES (1, 5, -0.0), (2, 10, 0.0), (3, 15, 2.0), (4, NULL, NULL)");
                execute("CREATE TABLE u (k INT, y INT, dy DOUBLE)");
                execute("INSERT INTO u VALUES (1, 10, 0.0), (2, 12, 1.0), (3, NULL, NULL)");
                execute("CREATE TABLE empty_u (k INT, y INT)");
                execute("CREATE TABLE ts_t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ts_t SELECT x::INT, timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(48)");

                // join M5: range-only EXISTS / NOT EXISTS rewrites to min/max scalar aggregate + CROSS JOIN.
                // Note: in QuestDB, NULL >= NULL and NULL <= NULL are true, so id=4 (NULL) matches u (k=3, NULL).
                final String[][] rangeExists = {
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.y > d.a) ORDER BY id", "id\n1\n2\n"},
                        {"SELECT id FROM d WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.y > d.a) ORDER BY id", "id\n3\n4\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.y >= d.a) ORDER BY id", "id\n1\n2\n4\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.y < d.a) ORDER BY id", "id\n3\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE d.a < u.y) ORDER BY id", "id\n1\n2\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.dy >= d.da) ORDER BY id", "id\n1\n2\n4\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM empty_u WHERE empty_u.y > d.a) ORDER BY id", "id\n"},
                        {"SELECT id FROM d WHERE NOT EXISTS (SELECT 1 FROM empty_u WHERE empty_u.y > d.a) ORDER BY id", "id\n1\n2\n3\n4\n"},
                        {"SELECT id FROM d WHERE EXISTS (SELECT 1 FROM empty_u WHERE empty_u.y >= d.a) ORDER BY id", "id\n"},
                        {"SELECT id FROM d WHERE NOT EXISTS (SELECT 1 FROM empty_u WHERE empty_u.y >= d.a) ORDER BY id", "id\n1\n2\n3\n4\n"}
                };
                final String rangePlan = explainSql(QueryEngine.BATCH, rangeExists[0][0]);
                TestUtils.assertContains(rangePlan, "max(y)");
                Assert.assertFalse("expected no Nested Loop:\n" + rangePlan, rangePlan.contains("Nested Loop"));
                for (int i = 0; i < rangeExists.length; i++) {
                    TestUtils.assertEquals("BATCH range EXISTS #" + i, rangeExists[i][1], runSql(QueryEngine.BATCH, rangeExists[i][0]));
                }

                // section 4: EXISTS (.. LIMIT 1) strips redundant LIMIT/Window
                final String existsLimit1 = "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.k = d.id LIMIT 1) ORDER BY id";
                final String existsLimitPlan = explainSql(QueryEngine.BATCH, existsLimit1);
                Assert.assertFalse("expected no Window in EXISTS(.. LIMIT 1):\n" + existsLimitPlan, existsLimitPlan.contains("Window"));
                TestUtils.assertEquals("id\n1\n2\n3\n", runSql(QueryEngine.BATCH, existsLimit1));

                // section 4: ORDER BY below GROUP BY, count() over join, and IN/hash build dropped on BATCH
                final String sortBelowGroup = "SELECT a, count() c FROM (SELECT a FROM d ORDER BY id DESC) GROUP BY a ORDER BY a";
                final String sortBelowGroupPlan = explainSql(QueryEngine.BATCH, sortBelowGroup);
                Assert.assertEquals("expected only final Sort:\n" + sortBelowGroupPlan,
                        sortBelowGroupPlan.indexOf("Sort"), sortBelowGroupPlan.lastIndexOf("Sort"));
                TestUtils.assertEquals("a\tc\nnull\t1\n5\t1\n10\t1\n15\t1\n", runSql(QueryEngine.BATCH, sortBelowGroup));

                final String sortBelowJoinCount = "SELECT count() c FROM (SELECT id FROM d ORDER BY id DESC) x JOIN u ON x.id = u.k";
                Assert.assertFalse(explainSql(QueryEngine.BATCH, sortBelowJoinCount).contains("Sort"));
                TestUtils.assertEquals("c\n3\n", runSql(QueryEngine.BATCH, sortBelowJoinCount));

                final String sortInSemi = "SELECT id FROM d WHERE id IN (SELECT k FROM u ORDER BY y DESC) ORDER BY id";
                final String sortInSemiPlan = explainSql(QueryEngine.BATCH, sortInSemi);
                Assert.assertEquals("expected only final Sort:\n" + sortInSemiPlan,
                        sortInSemiPlan.indexOf("Sort"), sortInSemiPlan.lastIndexOf("Sort"));
                TestUtils.assertEquals("id\n1\n2\n3\n", runSql(QueryEngine.BATCH, sortInSemi));

                // section 4: unused LEFT JOIN of unique GROUP BY / DISTINCT dropped, non-unique LEFT JOIN kept
                final String unusedUniqueLeft = "SELECT d.id FROM d LEFT JOIN (SELECT k, count() c FROM u GROUP BY k) g ON d.id = g.k ORDER BY d.id";
                Assert.assertFalse("expected unused unique LEFT JOIN dropped:\n" + explainSql(QueryEngine.BATCH, unusedUniqueLeft),
                        explainSql(QueryEngine.BATCH, unusedUniqueLeft).contains("Join"));
                TestUtils.assertEquals("id\n1\n2\n3\n4\n", runSql(QueryEngine.BATCH, unusedUniqueLeft));

                execute("CREATE TABLE dup_u (k INT)");
                execute("INSERT INTO dup_u VALUES (1), (1)");
                final String nonUniqueLeft = "SELECT d.id FROM d LEFT JOIN dup_u ON d.id = dup_u.k ORDER BY d.id";
                TestUtils.assertEquals("id\n1\n1\n2\n3\n4\n", runSql(QueryEngine.LEGACY, nonUniqueLeft));
                TestUtils.assertEquals("id\n1\n1\n2\n3\n4\n", runSql(QueryEngine.BATCH, nonUniqueLeft));

                // section 4: ts < X OR ts > Y and ts BETWEEN A AND B OR ts > C use Interval Scan
                final String tsDisjunction = "SELECT count() c FROM ts_t WHERE ts < '2024-01-01T03:00:00.000000Z' OR ts > '2024-01-02T20:00:00.000000Z'";
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, tsDisjunction), "Interval Scan");
                TestUtils.assertEquals("c\n6\n", runSql(QueryEngine.BATCH, tsDisjunction));

                final String tsBetweenOr = "SELECT count() c FROM ts_t WHERE ts BETWEEN '2024-01-01T01:00:00.000000Z' AND '2024-01-01T03:00:00.000000Z' OR ts > '2024-01-02T21:00:00.000000Z'";
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, tsBetweenOr), "Interval Scan");
                TestUtils.assertEquals("c\n5\n", runSql(QueryEngine.BATCH, tsBetweenOr));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSubstringColumnNamedForAndFrom() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sub_t (v VARCHAR, \"for\" INT, \"from\" INT)");
            execute("INSERT INTO sub_t VALUES ('abcdef', 3, 2)");

            final String[][] cases = {
                    {"SELECT substring(v, 1, for) s FROM sub_t", "s\nabc\n"},
                    {"SELECT substring(v, from, for) s FROM sub_t", "s\nbcd\n"},
                    {"SELECT substring(v FROM from FOR for) s FROM sub_t", "s\nbcd\n"},
                    {"SELECT substring(v FROM 2 FOR 3) s FROM sub_t", "s\nbcd\n"}
            };
            for (int i = 0; i < cases.length; i++) {
                TestUtils.assertEquals("LEGACY L2 #" + i, cases[i][1], runSql(QueryEngine.LEGACY, cases[i][0]));
                TestUtils.assertEquals("BATCH L2 #" + i, cases[i][1], runSql(QueryEngine.BATCH, cases[i][0]));
            }
        });
    }

    @Test
    public void testReviewFindingsRegressions() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE a (id INT, v INT)");
                execute("INSERT INTO a VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
                execute("CREATE TABLE u (k INT, v INT)");
                execute("INSERT INTO u VALUES (1, 100), (1, 150), (2, 200), (3, 300)");
                execute("CREATE TABLE t (id INT, k INT, g INT, a INT)");
                execute("INSERT INTO t VALUES (1, 0, 0, 10), (2, 1, 0, 20), (3, 0, 1, 30), (4, 1, 1, 40), (5, 0, 0, 5)");
                execute("CREATE TABLE ch (id INT, flag INT, x CHAR, y CHAR)");
                execute("INSERT INTO ch VALUES (10, 1, 'x', '3'), (2, 1, '2', '3'), (3, 1, '1', '9'), (4, 1, '8', '9')");
                execute("CREATE TABLE ch_flag (id INT, flag INT, x CHAR, y CHAR)");
                execute("INSERT INTO ch_flag VALUES (1, 0, 'x', 'x'), (10, 1, 'x', '3'), (2, 1, '2', '3'), (3, 1, '1', '9'), (4, 1, '8', '9')");
                execute("CREATE TABLE bi (x INT)");
                execute("INSERT INTO bi VALUES (10), (3)");
                execute("CREATE TABLE bad (k INT, s CHAR)");
                execute("INSERT INTO bad VALUES (1, 'x')");
                execute("CREATE TABLE u_null (y INT, z INT)");
                execute("INSERT INTO u_null VALUES (10, 10), (20, 99), (NULL, 20)");
                execute("CREATE TABLE ts_t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ts_t SELECT x::INT, timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(48)");
                execute("CREATE TABLE raw_ts (a INT, ts TIMESTAMP)");
                execute("""
                        INSERT INTO raw_ts VALUES
                        (2, '2024-01-02T01:00:00.000000Z'),
                        (1, '2024-01-01T00:00:00.000000Z'),
                        (1, '2024-01-01T02:00:00.000000Z'),
                        (3, '2024-01-02T00:00:00.000000Z')
                        """);
                execute("CREATE TABLE ts_ns (a INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ts_ns VALUES (1, '2024-01-01T00:00:00.000000000Z'), (2, '2024-01-02T00:00:00.000000000Z')");

                // #1: SourceReadPlan + dropped unused unique LEFT JOIN must not wipe sourceReads before requireSourceColumns
                final String sourceReadAndDroppedLeft = """
                        SELECT a.id, l.mv
                        FROM a
                        LEFT JOIN (SELECT k, count() c FROM u GROUP BY k) g ON a.id = g.k
                        LEFT JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k = a.id) l ON true
                        ORDER BY a.id
                        """;
                final String expectedLateral = "id\tmv\n1\t150\n2\t200\n3\t300\n4\tnull\n";
                TestUtils.assertEquals(expectedLateral, runSql(QueryEngine.LEGACY, sourceReadAndDroppedLeft));
                TestUtils.assertEquals(expectedLateral, runSql(QueryEngine.BATCH, sourceReadAndDroppedLeft));

                // #1: SourceReadPlan targeting the LEFT JOIN step itself must prevent dropping that step
                final String sourceReadTargetsLeft = """
                        SELECT a.id, l.mv
                        FROM a
                        LEFT JOIN (SELECT k, count() c FROM u GROUP BY k) g ON a.id = g.k
                        LEFT JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k = g.k) l ON true
                        ORDER BY a.id
                        """;
                TestUtils.assertEquals(expectedLateral, runSql(QueryEngine.LEGACY, sourceReadTargetsLeft));
                TestUtils.assertEquals(expectedLateral, runSql(QueryEngine.BATCH, sourceReadTargetsLeft));

                // #2: SELECT (SELECT ...) timestamp FROM t preserves alias and lexer state without clobbering tok
                TestUtils.assertEquals(
                        "timestamp\n1\n1\n1\n1\n",
                        runSql(QueryEngine.BATCH, "SELECT (SELECT min(k) FROM u) timestamp FROM a")
                );
                TestUtils.assertEquals(
                        "timestamp\tcol2\n1\t2\n1\t2\n1\t2\n1\t2\n",
                        runSql(QueryEngine.BATCH, "SELECT (SELECT min(k) FROM u) timestamp, 2 col2 FROM a")
                );
                assertSqlError(QueryEngine.BATCH, "SELECT (SELECT 1) timestamp FROM a", "[column=timestamp]");
                assertSqlError(QueryEngine.BATCH, "SELECT (SELECT 1) timestamp(id) FROM a", "query is not expected");

                // #3: Self-referential / cyclic named windows fail cleanly without StackOverflowError on LEGACY and BATCH
                assertSqlError(QueryEngine.LEGACY, "SELECT sum(a) OVER w FROM t WINDOW w AS (w)", "window 'w' is not defined");
                assertSqlError(QueryEngine.BATCH, "SELECT sum(a) OVER w FROM t WINDOW w AS (w)", "window 'w' is not defined");
                assertSqlError(QueryEngine.LEGACY, "SELECT sum(a) OVER w1 FROM t WINDOW w1 AS (w2), w2 AS (w1)", "window 'w2' is not defined");
                assertSqlError(QueryEngine.BATCH, "SELECT sum(a) OVER w1 FROM t WINDOW w1 AS (w2), w2 AS (w1)", "window 'w2' is not defined");
                assertSqlError(QueryEngine.LEGACY, "SELECT rank() OVER w1 FROM t GROUP BY k WINDOW w1 AS (w2), w2 AS (w1)", "window 'w2' is not defined");
                assertSqlError(QueryEngine.BATCH, "SELECT rank() OVER w1 FROM t GROUP BY k WINDOW w1 AS (w2), w2 AS (w1)", "window 'w2' is not defined");

                // #3/#4: Chained named-window inheritance over aggregate (OVER w2 where w2 inherits w1)
                final String expectedPartitionedWin = """
                        g\tk\ts\tr
                        0\t0\t15\t2
                        0\t1\t20\t1
                        1\t0\t30\t2
                        1\t1\t40\t1
                        """;
                final String chainedWinOverAgg = "SELECT g, k, sum(a) s, rank() OVER w2 r FROM t GROUP BY g, k WINDOW w1 AS (PARTITION BY g), w2 AS (w1 ORDER BY sum(a) DESC) ORDER BY g, k";
                TestUtils.assertEquals(expectedPartitionedWin, runSql(QueryEngine.BATCH, chainedWinOverAgg));

                // #4: Window-over-aggregate using named window OVER w and derived table without outer ORDER BY
                final String namedWinOverAgg = "SELECT k, sum(a) s, rank() OVER w r FROM t GROUP BY k WINDOW w AS (ORDER BY sum(a) DESC) ORDER BY k";
                // k=0: 10+30+5=45 (rank 2); k=1: 20+40=60 (rank 1)
                final String expectedNamedWin = "k\ts\tr\n0\t45\t2\n1\t60\t1\n";
                TestUtils.assertEquals(expectedNamedWin, runSql(QueryEngine.LEGACY, namedWinOverAgg));
                TestUtils.assertEquals(expectedNamedWin, runSql(QueryEngine.BATCH, namedWinOverAgg));

                final String baseNamedWinOverAgg = "SELECT g, k, sum(a) s, rank() OVER (w ORDER BY sum(a) DESC) r FROM t GROUP BY g, k WINDOW w AS (PARTITION BY g) ORDER BY g, k";
                TestUtils.assertEquals(expectedPartitionedWin, runSql(QueryEngine.BATCH, baseNamedWinOverAgg));

                final String derivedNamedWin = "SELECT * FROM (SELECT k, sum(a) s, rank() OVER w r FROM t GROUP BY k WINDOW w AS (ORDER BY sum(a) DESC)) ORDER BY k";
                TestUtils.assertEquals(expectedNamedWin, runSql(QueryEngine.LEGACY, derivedNamedWin));
                TestUtils.assertEquals(expectedNamedWin, runSql(QueryEngine.BATCH, derivedNamedWin));

                // #5: Shared keyless scalar aggregate via SubplanSharing.readRow() passes shared-producer barrier
                final String sharedScalarBoth = "SELECT id FROM a WHERE id >= (SELECT min(k) FROM u) AND id <= (SELECT min(k) FROM u) ORDER BY id";
                TestUtils.assertEquals("id\n1\n", runSql(QueryEngine.LEGACY, sharedScalarBoth));
                TestUtils.assertEquals("id\n1\n", runSql(QueryEngine.BATCH, sharedScalarBoth));
                final String sharedScalarBatch = "SELECT id FROM a WHERE id >= (SELECT min(k) FROM u) AND id <= (SELECT min(k) FROM u) + 1 ORDER BY id";
                TestUtils.assertEquals("id\n1\n2\n", runSql(QueryEngine.BATCH, sharedScalarBatch));

                // #6: 3-level nested grandparent correlation inside NOT EXISTS innerSource must not rewrite into range min/max (correlated EXISTS is BATCH-only)
                final String grandparentNotExists = """
                        SELECT o.id
                        FROM a o
                        JOIN LATERAL (
                            SELECT p.id
                            FROM a p
                            WHERE p.id = 2
                              AND NOT EXISTS (
                                  SELECT u.k, max(u.v) mv
                                  FROM u
                                  WHERE u.k = o.id
                                  GROUP BY u.k
                                  HAVING max(u.v) > p.v * 10
                              )
                        ) q
                        ORDER BY o.id
                        """;
                // p.v * 10 = 200; u rows per o.id: 1->{100,150} (none >200), 2->{200} (none >200), 3->{300} (>200!), 4->{} (none >200)
                final String expectedGrandparent = "id\n1\n2\n4\n";
                TestUtils.assertEquals(expectedGrandparent, runSql(QueryEngine.BATCH, grandparentNotExists));

                final String grandparentNestedExists = """
                        SELECT o.id
                        FROM a o
                        WHERE EXISTS (
                            SELECT 1 FROM a p
                            WHERE p.id = 2
                              AND NOT EXISTS (
                                  SELECT 1 FROM u
                                  WHERE u.k = o.id AND u.v > p.v * 10
                              )
                        )
                        ORDER BY o.id
                        """;
                TestUtils.assertEquals(expectedGrandparent, runSql(QueryEngine.BATCH, grandparentNestedExists));

                // #6: Fallible expression inside aggregate subtree of range EXISTS must not be silently rewritten into scalar min/max
                final String fallibleExistsAgg = "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM (SELECT k, max(s::INT) m FROM bad GROUP BY k) b WHERE b.m > a.id)";
                assertRuntimeError(QueryEngine.BATCH, fallibleExistsAgg, ImplicitCastException.class);
                // Also ensure volatile/fallible aggregate inside range EXISTS keeps its inner aggregate rather than folding a second outer max(m)
                final String fallibleExistsPlan = runSql(QueryEngine.BATCH, "EXPLAIN " + fallibleExistsAgg);
                Assert.assertFalse("fallible aggregate must not trigger scalar range-exists max() rewrite:\n" + fallibleExistsPlan,
                        fallibleExistsPlan.contains("max(m)"));

                // #7: Fallible expression after EXISTS in OR / CASE must not be hoisted past EXISTS into a later mark join guard
                final String fallibleAfterExistsOr = """
                        SELECT id FROM ch
                        WHERE (EXISTS (SELECT 1 FROM bi WHERE bi.x = ch.id) OR ch.x::INT = 1)
                           OR ch.y::INT IN (SELECT x FROM bi)
                        ORDER BY id
                        """;
                // id=10 (x='x', y='3') short-circuits x::INT on EXISTS; id=2 (y='3') matches IN; id=3 (x='1') matches x::INT = 1; id=4 false
                TestUtils.assertEquals("id\n2\n3\n10\n", runSql(QueryEngine.BATCH, fallibleAfterExistsOr));

                final String fallibleAfterExistsRightAssoc = """
                        SELECT id FROM ch
                        WHERE EXISTS (SELECT 1 FROM bi WHERE bi.x = ch.id)
                           OR (ch.x::INT = 1 OR ch.y::INT IN (SELECT x FROM bi))
                        ORDER BY id
                        """;
                TestUtils.assertEquals("id\n2\n3\n10\n", runSql(QueryEngine.BATCH, fallibleAfterExistsRightAssoc));

                final String fallibleAfterExistsCase = """
                        SELECT id FROM ch
                        WHERE CASE
                            WHEN EXISTS (SELECT 1 FROM bi WHERE bi.x = ch.id) THEN true
                            WHEN ch.x::INT = 1 THEN true
                            ELSE ch.y::INT IN (SELECT x FROM bi)
                        END
                        ORDER BY id
                        """;
                TestUtils.assertEquals("id\n2\n3\n10\n", runSql(QueryEngine.BATCH, fallibleAfterExistsCase));

                // #7: Pure prefix before EXISTS / fallible branch still guards later IN (id=1 has flag=0, x='x', y='x')
                final String purePrefixBeforeExists = """
                        SELECT id FROM ch_flag
                        WHERE ch_flag.flag = 0
                           OR EXISTS (SELECT 1 FROM bi WHERE bi.x = ch_flag.id)
                           OR ch_flag.x::INT = 1
                           OR ch_flag.y::INT IN (SELECT x FROM bi)
                        ORDER BY id
                        """;
                TestUtils.assertEquals("id\n1\n2\n3\n10\n", runSql(QueryEngine.BATCH, purePrefixBeforeExists));

                // #8: AggregatePlan whose output designates a timestamp (e.g. DistinctAggregateRewrite over SAMPLE BY)
                // or calls a timestamp aggregate must preserve child ORDER BY / designated timestamp on BATCH
                final String distinctSampleBy = "SELECT ts, count_distinct(a) c FROM (SELECT a, ts FROM raw_ts ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1d";
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("CREATE TABLE grouped_ts AS (" + distinctSampleBy + ")");
                    try (TableReader reader = getReader("grouped_ts")) {
                        Assert.assertEquals(0, reader.getMetadata().getTimestampIndex());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
                TestUtils.assertEquals(
                        """
                                ts\tc
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-02T00:00:00.000000Z\t2
                                """,
                        runSql(QueryEngine.BATCH, distinctSampleBy)
                );
                // Sorted raw_ts: (1, 0h), (1, 2h), (3, 24h), (2, 25h) -> (1*2 + 1*22 + 3*1) / 25 = 27 / 25 = 1.08
                final String twapOrdered = "SELECT twap(a::DOUBLE, ts) tw FROM (SELECT a, ts FROM raw_ts ORDER BY ts) TIMESTAMP(ts)";
                TestUtils.assertEquals("tw\n1.08\n", runSql(QueryEngine.BATCH, twapOrdered));

                // #9: Materialized CTE whose first consumer is pruned away reattaches surviving read as root cleanly
                final String rootSurvivingCte = "WITH c AS MATERIALIZED (SELECT id FROM a WHERE id <= 3) SELECT id FROM c WHERE false UNION ALL SELECT id FROM c";
                TestUtils.assertEquals("id\n1\n2\n3\n", sortLines(runSql(QueryEngine.LEGACY, rootSurvivingCte)));
                TestUtils.assertEquals("id\n1\n2\n3\n", sortLines(runSql(QueryEngine.BATCH, rootSurvivingCte)));

                // #10: DATE and narrow integer constants in disjunctive timestamp filters stay out of static interval union
                final String dateOrTs = "SELECT count() c FROM ts_t WHERE ts < '2024-01-01'::DATE OR ts > '2024-01-02'::DATE";
                TestUtils.assertEquals("c\n23\n", runSql(QueryEngine.BATCH, dateOrTs));

                final String shortOrTs = "SELECT count() c FROM ts_t WHERE ts < 1::SHORT OR ts > 2::SHORT";
                TestUtils.assertEquals("c\n48\n", runSql(QueryEngine.BATCH, shortOrTs));

                final String dateOverflowNs = "SELECT count() c FROM ts_ns WHERE ts < to_date('2500-01-01', 'yyyy-MM-dd') OR ts > to_date('2600-01-01', 'yyyy-MM-dd')";
                assertSqlError(QueryEngine.LEGACY, dateOverflowNs, "inconvertible value");
                assertSqlError(QueryEngine.BATCH, dateOverflowNs, "inconvertible value");

                // #11: Unused unique LEFT JOIN with fallible grouping key or aggregate (retained by HAVING) on RHS must NOT be dropped
                final String fallibleLeftGroupKey = "SELECT a.id FROM a LEFT JOIN (SELECT s::INT k, count() c FROM bad GROUP BY s::INT) g ON a.id = g.k ORDER BY a.id";
                assertRuntimeError(QueryEngine.LEGACY, fallibleLeftGroupKey, ImplicitCastException.class);
                assertRuntimeError(QueryEngine.BATCH, fallibleLeftGroupKey, ImplicitCastException.class);
                final String fallibleLeftHaving = "SELECT a.id FROM a LEFT JOIN (SELECT k, sum(s::INT) total FROM bad GROUP BY k HAVING sum(s::INT) > 0) g ON a.id = g.k ORDER BY a.id";
                assertRuntimeError(QueryEngine.LEGACY, fallibleLeftHaving, ImplicitCastException.class);
                assertRuntimeError(QueryEngine.BATCH, fallibleLeftHaving, ImplicitCastException.class);

                // #12: Skipped uncorrelated multi-column scalar subquery in SELECT detaches cleanly
                assertSqlError(QueryEngine.BATCH, "SELECT (SELECT k, v FROM u LIMIT 1) FROM a", "cursor function cannot be used as a column");

                // #12: SemiJoinPlacement must verify 1-to-1 key bijection (duplicate key in second NOT EXISTS must not match same key twice)
                final String nonBijectiveNotExists = """
                        SELECT id FROM a
                        WHERE NOT EXISTS (SELECT 1 FROM u_null WHERE u_null.y = a.v AND u_null.z = a.v)
                          AND NOT EXISTS (SELECT 1 FROM u_null WHERE u_null.y = a.v AND u_null.y = a.v)
                        ORDER BY id
                        """;
                // id=1 (v=10) excluded by (10,10); id=2 (v=20) passes first (no (20,20)) but is excluded by second ((20,99) has y=20)
                TestUtils.assertEquals("id\n3\n4\n", runSql(QueryEngine.BATCH, nonBijectiveNotExists));

                final String distinctKeyPairs = """
                        SELECT id FROM a
                        WHERE EXISTS (SELECT 1 FROM u_null WHERE u_null.y = a.v AND u_null.z = a.v)
                          AND EXISTS (SELECT 1 FROM u_null WHERE u_null.y = a.v AND u_null.z = a.id)
                        ORDER BY id
                        """;
                // Only row with v=10 & id=10 would match both; in table a (1,10) matches first (10,10) but not second (10,1) -> 0 rows
                TestUtils.assertEquals("id\n", runSql(QueryEngine.BATCH, distinctKeyPairs));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testRangeExistsExhaustiveNullEmptyAndFloatMatrix() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE re_outer (
                            id INT,
                            i INT,
                            l LONG,
                            dt DATE,
                            ts TIMESTAMP,
                            f FLOAT,
                            d DOUBLE
                        )""");
                execute("""
                        INSERT INTO re_outer VALUES
                            (1, 1, 1L, 1000::DATE, 1000::TIMESTAMP, -0.0f, -0.0),
                            (2, 5, 5L, 5000::DATE, 5000::TIMESTAMP, 0.0f, 0.0),
                            (3, 10, 10L, 10000::DATE, 10000::TIMESTAMP, 10.0f, 10.0),
                            (4, 20, 20L, 20000::DATE, 20000::TIMESTAMP, 20.0f, 20.0),
                            (5, NULL, NULL, NULL, NULL, NULL, NULL),
                            (6, -100, -100L, -1000::DATE, -1000::TIMESTAMP, (exp(1000.0))::FLOAT, exp(1000.0)),
                            (7, 100, 100L, 100000::DATE, 100000::TIMESTAMP, (-exp(1000.0))::FLOAT, -exp(1000.0))
                        """);
                execute("CREATE TABLE re_empty (i INT, l LONG, dt DATE, ts TIMESTAMP, f FLOAT, d DOUBLE)");
                execute("CREATE TABLE re_all_null (i INT, l LONG, dt DATE, ts TIMESTAMP, f FLOAT, d DOUBLE)");
                execute("INSERT INTO re_all_null VALUES (NULL, NULL, NULL, NULL, NULL, NULL), (NULL, NULL, NULL, NULL, NULL, NULL)");
                execute("CREATE TABLE re_no_null (i INT, l LONG, dt DATE, ts TIMESTAMP, f FLOAT, d DOUBLE)");
                execute("""
                        INSERT INTO re_no_null VALUES
                            (3, 3L, 3000::DATE, 3000::TIMESTAMP, 3.0f, 3.0),
                            (12, 12L, 12000::DATE, 12000::TIMESTAMP, 12.0f, 12.0),
                            (7, 7L, 7000::DATE, 7000::TIMESTAMP, 7.0f, 7.0)
                        """);
                execute("CREATE TABLE re_mixed (i INT, l LONG, dt DATE, ts TIMESTAMP, f FLOAT, d DOUBLE)");
                execute("""
                        INSERT INTO re_mixed VALUES
                            (3, 3L, 3000::DATE, 3000::TIMESTAMP, 3.0f, 3.0),
                            (NULL, NULL, NULL, NULL, NULL, NULL),
                            (15, 15L, 15000::DATE, 15000::TIMESTAMP, 15.0f, 15.0)
                        """);
                execute("CREATE TABLE re_fp_inf (f FLOAT, d DOUBLE)");
                execute("""
                        INSERT INTO re_fp_inf VALUES
                            (5.0f, 5.0),
                            ((exp(1000.0))::FLOAT, exp(1000.0)),
                            ((-exp(1000.0))::FLOAT, -exp(1000.0))
                        """);

                final String allIds = "id\n1\n2\n3\n4\n5\n6\n7\n";
                // Pin exact independently derived results on representative empty / all-NULL / no-NULL / mixed cases
                // so a shared defect in both CROSS JOIN and decorrelated EXISTS cannot hide.
                final String[][] exactMatrix = {
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_empty u WHERE u.i >= o.i) ORDER BY o.id", "id\n"},
                        {"SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_empty u WHERE u.i >= o.i) ORDER BY o.id", allIds},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_all_null u WHERE u.i > o.i) ORDER BY o.id", "id\n"},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_all_null u WHERE u.i >= o.i) ORDER BY o.id", "id\n5\n"},
                        {"SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_all_null u WHERE u.i >= o.i) ORDER BY o.id", "id\n1\n2\n3\n4\n6\n7\n"},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_no_null u WHERE u.i > o.i) ORDER BY o.id", "id\n1\n2\n3\n6\n"},
                        {"SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_no_null u WHERE u.i > o.i) ORDER BY o.id", "id\n4\n5\n7\n"},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_no_null u WHERE u.i >= o.i) ORDER BY o.id", "id\n1\n2\n3\n6\n"},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_mixed u WHERE u.i > o.i) ORDER BY o.id", "id\n1\n2\n3\n6\n"},
                        {"SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_mixed u WHERE u.i >= o.i) ORDER BY o.id", "id\n1\n2\n3\n5\n6\n"},
                        {"SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_mixed u WHERE u.i >= o.i) ORDER BY o.id", "id\n4\n7\n"},
                };
                for (String[] tc : exactMatrix) {
                    TestUtils.assertEquals(tc[0], tc[1], runSql(QueryEngine.BATCH, tc[0]));
                }

                final String[] innerTables = {"re_empty", "re_all_null", "re_no_null", "re_mixed"};
                final String[] cols = {"i", "l", "dt", "ts", "f", "d"};
                final String[] ops = {"<", "<=", ">", ">="};

                for (String tbl : innerTables) {
                    for (String col : cols) {
                        for (String op : ops) {
                            for (boolean isInnerLeft : new boolean[]{true, false}) {
                                final String pred = isInnerLeft
                                        ? "u." + col + " " + op + " o." + col
                                        : "o." + col + " " + op + " u." + col;
                                final String existsRef = runSql(
                                        QueryEngine.BATCH,
                                        "SELECT DISTINCT o.id FROM re_outer o CROSS JOIN " + tbl + " u WHERE " + pred + " ORDER BY o.id"
                                );
                                final String notExistsRef = complementIdRows(allIds, existsRef);
                                final String existsSql = "SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM " + tbl + " u WHERE " + pred + ") ORDER BY o.id";
                                final String notExistsSql = "SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM " + tbl + " u WHERE " + pred + ") ORDER BY o.id";
                                TestUtils.assertEquals(existsSql, existsRef, runSql(QueryEngine.BATCH, existsSql));
                                TestUtils.assertEquals(notExistsSql, notExistsRef, runSql(QueryEngine.BATCH, notExistsSql));
                            }
                        }
                    }
                }

                // Specifically check FLOAT/DOUBLE with +/-Infinity in the inner table (min/max ignore Inf).
                for (String col : new String[]{"f", "d"}) {
                    for (String op : ops) {
                        final String pred = "u." + col + " " + op + " o." + col;
                        final String existsRef = runSql(
                                QueryEngine.BATCH,
                                "SELECT DISTINCT o.id FROM re_outer o CROSS JOIN re_fp_inf u WHERE " + pred + " ORDER BY o.id"
                        );
                        final String notExistsRef = complementIdRows(allIds, existsRef);
                        final String existsSql = "SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_fp_inf u WHERE " + pred + ") ORDER BY o.id";
                        final String notExistsSql = "SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_fp_inf u WHERE " + pred + ") ORDER BY o.id";
                        TestUtils.assertEquals(existsSql, existsRef, runSql(QueryEngine.BATCH, existsSql));
                        TestUtils.assertEquals(notExistsSql, notExistsRef, runSql(QueryEngine.BATCH, notExistsSql));
                    }
                }

                // Cross-type: INT/LONG inner vs DOUBLE outer (including NaN and +/-Infinity on outer).
                for (String op : ops) {
                    final String pred = "u.l " + op + " o.d";
                    final String existsRef = runSql(
                            QueryEngine.BATCH,
                            "SELECT DISTINCT o.id FROM re_outer o CROSS JOIN re_mixed u WHERE " + pred + " ORDER BY o.id"
                    );
                    final String notExistsRef = complementIdRows(allIds, existsRef);
                    final String existsSql = "SELECT o.id FROM re_outer o WHERE EXISTS (SELECT 1 FROM re_mixed u WHERE " + pred + ") ORDER BY o.id";
                    final String notExistsSql = "SELECT o.id FROM re_outer o WHERE NOT EXISTS (SELECT 1 FROM re_mixed u WHERE " + pred + ") ORDER BY o.id";
                    TestUtils.assertEquals(existsSql, existsRef, runSql(QueryEngine.BATCH, existsSql));
                    TestUtils.assertEquals(notExistsSql, notExistsRef, runSql(QueryEngine.BATCH, notExistsSql));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPlanOrderAndOracleRegressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE po_t AS (
                        SELECT
                            timestamp_sequence('2024-01-01', 1_800_000_000L) ts,
                            ('s' || (x % 5))::SYMBOL sym,
                            (x % 10)::INT k,
                            (x % 20)::LONG lk,
                            ('v' || (x % 7))::VARCHAR vk,
                            (x % 13)::INT c1,
                            (x % 17)::INT c2,
                            (x % 19)::LONG c3,
                            (x % 23)::DOUBLE c4,
                            ('u' || (x % 3))::VARCHAR c6,
                            ('2025-06-09T20:22:52.355Z'::TIMESTAMP + (x % 5) * 1_000_000L) c8
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String[] sqls = {
                    // Q1: NegativeLimitReversal column-ID shift in SubtreeCompiler.resolveGeneratedNode
                    "SELECT '2024-01-27T17:38:00.000000Z'::TIMESTAMP FROM (SELECT ts AS ts, c1 AS k, count() AS cnt FROM po_t SAMPLE BY 1h ORDER BY ts, k) LIMIT -40",
                    // Q2: NegativeLimitReversal + Filter column-ID shift and referenceReversed preservation
                    "WITH cte0 AS (SELECT ts AS ts, c8 AS k, count() AS cnt FROM po_t SAMPLE BY 1h ORDER BY ts, k) SELECT CASE WHEN extract(isoyear FROM t0.k) > 0.779146::FLOAT THEN '2024-01-26T01:55:00.000000Z'::TIMESTAMP END, true FROM cte0 t0 WHERE NOT (NOT (t0.ts < t0.k)) LIMIT -31",
                    // Q3: Descending timestamp sort with NULLS FIRST and negative LIMIT
                    "SELECT t0.c2 FROM po_t t0 WHERE (NOT (t0.ts < ((t0.c4 * (CASE WHEN t0.c3 IS NULL THEN NULL END)))::TIMESTAMP) AND NOT (t0.sym IS NULL)) ORDER BY t0.ts DESC NULLS FIRST LIMIT -23",
                    // Q4: Projected-out ts in ORDER BY ts DESC, sym with intermediate Project renumbering ts
                    "SELECT 737608.7::DECIMAL(9, 1), t0.lk, t0.sym, abs(abs((CASE WHEN t0.c1 IS NULL THEN NULL END)::SHORT)), 71::DECIMAL(2, 0) FROM po_t t0 WHERE 'QYZU'::VARCHAR = 'ZOPEUR'::VARCHAR ORDER BY t0.ts DESC, t0.sym",
                    // Q5: Projected-out ts in ORDER BY ts DESC, vk with intermediate Project renumbering ts
                    "SELECT c4, 786 FROM po_t WHERE NOT (((cast(0.701338::FLOAT AS TIMESTAMP WITH TIME ZONE) != (CASE WHEN -48185 > c1 THEN lk END)::TIMESTAMP) != (c6 = upper('HKWL'::VARCHAR)) OR -42 != c2)) ORDER BY ts DESC, vk",
                    // Q6: COPIED_LIMITED over WindowPlan over reversed SAMPLE BY LIMIT -20
                    "SELECT cnt AS e0, cnt AS e1, ksum(cnt) OVER (ORDER BY ts) AS w0, first_value(CASE WHEN (CASE WHEN cnt IS NULL THEN NULL END) > ((CASE WHEN cnt IS NULL THEN NULL END)::FLOAT + -172051) THEN extract(minute FROM ts) END) OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS w1 FROM (SELECT ts AS ts, count() AS cnt FROM po_t SAMPLE BY 1d LIMIT -20) ORDER BY w1 DESC, e0 LIMIT 7"
            };

            final StringBuilder q3Expected = new StringBuilder();
            for (int x = 23; x >= 1; x--) {
                q3Expected.append(x % 17).append("\t\n");
            }
            final String[] exactRows = {
                    "2024-01-27T17:38:00.000000Z\t\n".repeat(40),
                    "2024-01-26T01:55:00.000000Z\ttrue\t\n".repeat(31),
                    q3Expected.toString(),
                    "",
                    "",
                    null // Q6 ties on (w1=null, e0=48) across 19 daily running sums; verified below
            };

            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    final StringSink batchRows = new StringSink();
                    try (io.questdb.griffin.SqlCompilerImpl comp = new io.questdb.griffin.SqlCompilerImpl(engine);
                         RecordCursorFactory f = engine.select(comp, sql, sqlExecutionContext);
                         PlanOrderOracle.Captured cut = oracle.capture(sql, comp)) {
                        try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                            io.questdb.test.griffin.fuzz.FuzzQueryProbe.materialize(c, f.getMetadata(), f.getMetadata().getColumnCount(), batchRows);
                        }
                        if (cut != null) {
                            final StringSink cutRows = new StringSink();
                            try (RecordCursor c = cut.factory().getCursor(sqlExecutionContext)) {
                                io.questdb.test.griffin.fuzz.FuzzQueryProbe.materialize(c, cut.factory().getMetadata(), cut.factory().getMetadata().getColumnCount(), cutRows);
                            }
                            cut.verify(cutRows);
                        }
                    }
                    if (exactRows[q] != null) {
                        TestUtils.assertEquals(sql, exactRows[q], batchRows);
                    } else {
                        // Q6: 20 daily buckets (19 full days of 48 rows, last day of 32 rows); ORDER BY w1 DESC (all null), e0 LIMIT 7
                        final String[] lines = batchRows.toString().split("\n");
                        Assert.assertEquals(sql, 7, lines.length);
                        Assert.assertEquals(sql, "32\t32\t944.0\tnull\t", lines[0]);
                        final Set<String> valid48 = new HashSet<>();
                        for (int i = 1; i <= 19; i++) {
                            valid48.add("48\t48\t" + (48.0 * i) + "\tnull\t");
                        }
                        final Set<String> seen48 = new HashSet<>();
                        for (int i = 1; i < 7; i++) {
                            Assert.assertTrue(sql + " unexpected row: " + lines[i], valid48.contains(lines[i]));
                            Assert.assertTrue(sql + " duplicate row: " + lines[i], seen48.add(lines[i]));
                        }
                    }
                }

                // Sliding-frame window covar_pop exact-zero cancellation oracle: accepts +/- ULP noise around exact 0.0
                // and rejects genuine value divergence on exact-zero and non-zero frames alike.
                // First argument abs(-845223) is constant, so the true covar_pop is exact 0.0 on every row.
                final String covarZeroSql = "SELECT k, covar_pop(abs(-845223), (0.093377 * (lk + k))) OVER (ORDER BY ts ASC ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) AS w0 FROM po_t LIMIT 30";
                final StringSink covarExact = new StringSink();
                for (int x = 1; x <= 30; x++) {
                    covarExact.put(x % 10).put("\t0.0\t\n");
                }
                final StringSink covarBatch = new StringSink();
                try (RecordCursorFactory f = engine.select(covarZeroSql, sqlExecutionContext);
                     RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    io.questdb.test.griffin.fuzz.FuzzQueryProbe.materialize(c, f.getMetadata(), f.getMetadata().getColumnCount(), covarBatch);
                }
                if (!io.questdb.std.Chars.equals(covarExact, covarBatch)) {
                    Assert.assertTrue(oracle.compareWindowMoment(covarZeroSql, covarExact, covarBatch));
                }
                // Genuine non-zero corruption must still be rejected by compareWindowMoment.
                final String corrupted = covarBatch.toString().replaceFirst("\t[^\t\n]+\t\n", "\t1.25\t\n");
                Assert.assertFalse(oracle.compareWindowMoment(covarZeroSql, covarExact, corrupted));
                // Non-moment column corruption (while moment column still canonicalizes) must still fail comparison.
                if (!io.questdb.std.Chars.equals(covarExact, covarBatch)) {
                    final String corruptedKey = covarBatch.toString().replaceFirst("^[^\t]+\t", "999\t");
                    Assert.assertThrows(AssertionError.class, () -> oracle.compareWindowMoment(covarZeroSql, covarExact, corruptedKey));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testWindowJoinSubqueryWithHorizonAndSpliceOrderContract() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wj_f0 AS (
                        SELECT timestamp_sequence('2024-01-01', 60_000_000L) ts,
                               ('s' || (x % 5))::SYMBOL sym,
                               (x % 10)::INT k,
                               (x % 20)::LONG lk,
                               ('v' || (x % 7))::VARCHAR vk,
                               (x % 13)::INT c2,
                               (x % 19)::LONG c3,
                               (x % 23)::DOUBLE c4,
                               (x % 29)::DOUBLE c6,
                               ('c' || (x % 11))::VARCHAR c7,
                               ('d' || (x % 11))::VARCHAR c8
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE wj_f1 AS (SELECT * FROM wj_f0) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] sqls = {
                    // Fused HorizonJoin over WindowJoin subquery ordered by ts
                    "SELECT h.offset AS e0, last(p.vk) AS a0, avg(p.c6) AS a1, count(p.ts) AS a2 FROM (SELECT t.*, count() AS wc, sum(p.k) AS ws FROM wj_f0 t WINDOW JOIN wj_f1 p ON (t.sym = p.sym) RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts) t HORIZON JOIN wj_f1 p LIST (-60m, -30m, 0m) AS h GROUP BY e0",
                    // Projected HorizonJoin over WindowJoin subquery ordered by ts
                    "SELECT e0, count(*) AS a0, count(e2) AS a1, count(s0) AS a2 FROM (SELECT h.offset AS e0, t.ts AS e1, p.ts AS e2, p.c4 AS s0, t.sym AS m0, t.c3 AS m1 FROM (SELECT t.*, count() AS wc, sum(p.k) AS ws FROM wj_f0 t WINDOW JOIN wj_f1 p ON (t.sym = p.sym) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts) t HORIZON JOIN wj_f1 p LIST (-30m, 0m) AS h WHERE 'YF'::STRING IS NOT NULL) GROUP BY e0 ORDER BY e0",
                    // SPLICE JOIN over WindowJoin subquery ordered by ts
                    "SELECT a.lk AS e0, b.vk AS e1, b.c7 AS e2, 103 AS e3 FROM wj_f0 a SPLICE JOIN (SELECT t.*, count() AS wc, sum(p.k) AS ws FROM wj_f1 t WINDOW JOIN wj_f0 p RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts) b ORDER BY 3, 2"
            };
            // Independent reference for Q0 (fused HorizonJoin over WindowJoin, offsets -60m, -30m, 0m):
            // wj_f0 == wj_f1 have 200 rows at 1-minute spacing (x = 1..200).
            final StringSink q0Expected = new StringSink();
            q0Expected.put("e0\ta0\ta1\ta2\n");
            for (int offMin : new int[]{-60, -30, 0}) {
                final int matchedCount = 200 + offMin; // rows x = 1..matchedCount
                double sumC6 = 0;
                for (int x = 1; x <= matchedCount; x++) {
                    sumC6 += x % 29;
                }
                final String lastVk = "v" + (matchedCount % 7);
                q0Expected.put(offMin * 60_000_000L).put('\t')
                        .put(lastVk).put('\t')
                        .put(sumC6 / matchedCount).put('\t')
                        .put(matchedCount).put('\n');
            }
            TestUtils.assertEquals("Horizon Q0", sortLines(q0Expected.toString()), sortLines(runSql(QueryEngine.BATCH, sqls[0])));

            // Q1: projected HorizonJoin over WindowJoin, offsets -30m and 0m ordered by e0
            TestUtils.assertEquals(
                    "Horizon Q1",
                    """
                            e0\ta0\ta1\ta2
                            -1800000000\t200\t170\t170
                            0\t200\t200\t200
                            """,
                    runSql(QueryEngine.BATCH, sqls[1])
            );

            // Q2: SPLICE JOIN over WindowJoin (identical timestamps -> 1-to-1 match for x = 1..200), ORDER BY e2 (c7), e1 (vk)
            final StringSink q2Expected = new StringSink();
            q2Expected.put("e0\te1\te2\te3\n");
            for (int x = 1; x <= 200; x++) {
                q2Expected.put(x % 20).put('\t').put("v").put(x % 7).put('\t').put("c").put(x % 11).put("\t103\n");
            }
            final String q2Actual = runSql(QueryEngine.BATCH, sqls[2]);
            TestUtils.assertEquals("Splice Q2 multiset", sortLines(q2Expected.toString()), sortLines(q2Actual));
            final String[] q2Lines = q2Actual.split("\n");
            Assert.assertEquals(201, q2Lines.length);
            for (int i = 2; i < q2Lines.length; i++) {
                final String[] prevCols = q2Lines[i - 1].split("\t");
                final String[] curCols = q2Lines[i].split("\t");
                int cmp = prevCols[2].compareTo(curCols[2]);
                if (cmp == 0) {
                    cmp = prevCols[1].compareTo(curCols[1]);
                }
                Assert.assertTrue("Splice Q2 out of order at line " + i + ": " + q2Lines[i - 1] + " > " + q2Lines[i], cmp <= 0);
            }
        });
    }

    @Test
    public void testSampleByJoinHiddenBucketKeyUnderSortAndLimitOrderContract() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sb_l AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts,
                               ('s' || (x % 3))::SYMBOL sym,
                               (x % 5)::INT k,
                               (x % 7)::LONG lk
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE sb_r AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts,
                               ('s' || (x % 3))::SYMBOL sym,
                               (x % 5)::INT k,
                               CASE WHEN x % 4 = 0 THEN NULL ELSE ('v' || (x % 3)) END::VARCHAR c10
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT r.c10 AS e0, '2024-10-09'::DATE AS e1, bit_xor(l.lk) AS a0, count(*) AS a1, count() AS a2, count(r.k) AS a3 "
                    + "FROM sb_l l JOIN sb_r r ON r.k = l.k AND l.sym = r.sym "
                    + "WHERE (r.k > extract(second FROM r.ts)) "
                    + "SAMPLE BY 6h ALIGN TO CALENDAR ORDER BY a1, a1 LIMIT 10";
            // Independent reference: compute all (6h bucket, r.c10) groups over sb_l JOIN sb_r WHERE r.k > 0.
            final Map<String, long[]> groups = new HashMap<>(); // key -> {count, bitXor}
            for (int lx = 1; lx <= 100; lx++) {
                final int lk = lx % 5;
                if (lk <= 0) {
                    continue;
                }
                final int lSym = lx % 3;
                final long lLk = lx % 7;
                final int bucketH = ((lx - 1) / 6) * 6;
                for (int rx = 1; rx <= 100; rx++) {
                    if (rx % 5 == lk && rx % 3 == lSym) {
                        final String c10 = rx % 4 == 0 ? "\\N" : ("v" + (rx % 3));
                        final String key = bucketH + "\0" + c10;
                        final long[] acc = groups.computeIfAbsent(key, ignored -> new long[2]);
                        acc[0]++;
                        acc[1] ^= lLk;
                    }
                }
            }
            final Map<String, Integer> expectedCount4 = new HashMap<>();
            final Map<String, Integer> expectedCount5 = new HashMap<>();
            for (var entry : groups.entrySet()) {
                final String c10 = entry.getKey().substring(entry.getKey().indexOf('\0') + 1);
                final long cnt = entry.getValue()[0];
                final long bx = entry.getValue()[1];
                final String encoded = c10 + "\t2024-10-09T00:00:00.000Z\t" + bx + "\t" + cnt + "\t" + cnt + "\t" + cnt + "\t";
                if (cnt == 4) {
                    expectedCount4.merge(encoded, 1, Integer::sum);
                } else if (cnt == 5) {
                    expectedCount5.merge(encoded, 1, Integer::sum);
                }
            }

            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final StringSink batchRows = new StringSink();
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (io.questdb.griffin.SqlCompilerImpl comp = new io.questdb.griffin.SqlCompilerImpl(engine);
                 RecordCursorFactory f = engine.select(comp, sql, sqlExecutionContext);
                 PlanOrderOracle.Captured cut = oracle.capture(sql, comp)) {
                Assert.assertNull("outer Sort absorbs hidden bucket key beneath LIMIT", cut);
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    io.questdb.test.griffin.fuzz.FuzzQueryProbe.materialize(c, f.getMetadata(), f.getMetadata().getColumnCount(), batchRows);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
            // Exact contract for ORDER BY a1, a1 LIMIT 10: first 6 rows are all a1=4 groups, next 4 are from the 10 a1=5 groups.
            final String[] lines = batchRows.toString().split("\n");
            Assert.assertEquals(10, lines.length);
            final Map<String, Integer> actual4 = new HashMap<>();
            for (int i = 0; i < 6; i++) {
                actual4.merge(lines[i], 1, Integer::sum);
            }
            Assert.assertEquals(expectedCount4, actual4);
            final Map<String, Integer> remaining5 = new HashMap<>(expectedCount5);
            for (int i = 6; i < 10; i++) {
                final Integer avail = remaining5.get(lines[i]);
                Assert.assertTrue("unexpected a1=5 row at index " + i + ": " + lines[i], avail != null && avail > 0);
                remaining5.put(lines[i], avail - 1);
            }
        });
    }

    @Test
    public void testPinnedTimestampSortDirectionAndBoundedSampleByFill() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE pinned_ts (
                            ts TIMESTAMP,
                            ts2 TIMESTAMP,
                            k INT,
                            vk VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                execute("""
                        INSERT INTO pinned_ts VALUES
                            ('2024-02-03T12:00:00.000000Z', '2024-03-01T00:00:00.000000Z', 1, 'alpha'),
                            ('2024-02-03T22:57:00.000000Z', '2024-03-02T00:00:00.000000Z', 2, 'beta'),
                            ('2024-02-03T22:57:00.000000Z', '2024-03-02T00:00:00.000000Z', 3, 'gamma'),
                            ('2024-02-04T05:00:00.000000Z', '2024-03-03T00:00:00.000000Z', 4, 'delta')
                        """);

                // 1. SAMPLE BY ... FROM/TO FILL(0) synthesizes multiple buckets even when input ts is pinned:
                //    ORDER BY ts DESC MUST NOT be elided on BATCH.
                final String boundedFillDesc = """
                        SELECT ts, count() AS cnt
                        FROM pinned_ts
                        WHERE ts = '2024-02-03T12:00:00.000000Z'
                        SAMPLE BY 6h FROM '2024-02-03T00:00:00.000000Z' TO '2024-02-04T00:00:00.000000Z' FILL(0)
                        ORDER BY ts DESC
                        """;
                final String expectedBoundedDesc = """
                        ts\tcnt
                        2024-02-03T18:00:00.000000Z\t0
                        2024-02-03T12:00:00.000000Z\t1
                        2024-02-03T06:00:00.000000Z\t0
                        2024-02-03T00:00:00.000000Z\t0
                        """;
                TestUtils.assertEquals(expectedBoundedDesc, runSql(QueryEngine.LEGACY, boundedFillDesc));
                TestUtils.assertEquals(expectedBoundedDesc, runSql(QueryEngine.BATCH, boundedFillDesc));

                // 2. Pinned timestamp under SAMPLE BY FILL(LINEAR) ORDER BY 2 DESC and non-designated ts2 DESC
                //    must report timestampIndex == 1 and SCAN_DIRECTION_BACKWARD on BATCH.
                final String[][] descCases = {
                        {
                                "SELECT max(length(vk)), ts FROM pinned_ts WHERE (5344::SHORT IS NULL OR '2024-02-03T22:57:00.000000Z'::TIMESTAMP = ts) SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR ORDER BY 2 DESC",
                                "max\tts\n5\t2024-02-03T00:00:00.000000Z\n"
                        },
                        {
                                "SELECT ts, ts2, k FROM pinned_ts WHERE ts2 = '2024-03-02T00:00:00.000000Z' ORDER BY ts2 DESC",
                                """
                                        ts\tts2\tk
                                        2024-02-03T22:57:00.000000Z\t2024-03-02T00:00:00.000000Z\t2
                                        2024-02-03T22:57:00.000000Z\t2024-03-02T00:00:00.000000Z\t3
                                        """
                        }
                };
                for (String[] tc : descCases) {
                    final String sql = tc[0];
                    final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                    try {
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        final int batchTsIdx;
                        final int batchDir;
                        try (RecordCursorFactory f = select(sql)) {
                            batchTsIdx = f.getMetadata().getTimestampIndex();
                            batchDir = f.getScanDirection();
                        }
                        Assert.assertEquals(sql, 1, batchTsIdx);
                        Assert.assertEquals(sql, RecordCursorFactory.SCAN_DIRECTION_BACKWARD, batchDir);
                    } finally {
                        sqlExecutionContext.setQueryEngine(prevEngine);
                    }
                    TestUtils.assertEquals(sql, sortLines(tc[1]), sortLines(runSql(QueryEngine.BATCH, sql)));
                }

                // 3. Outer Sort over negative-limit SAMPLE BY with dropped secondary key k
                //    must produce non-cut KEYS contract and exact rows on BATCH.
                final String hiddenKeyInputOrderSql = "SELECT 'x' AS e0, t0.ts AS e1, t0.cnt AS e2 "
                        + "FROM (SELECT ts AS ts, k, count() AS cnt FROM pinned_ts SAMPLE BY 1d ORDER BY ts, k LIMIT -2) t0 "
                        + "ORDER BY e1 ASC";
                final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (io.questdb.griffin.SqlCompilerImpl comp = new io.questdb.griffin.SqlCompilerImpl(engine);
                         RecordCursorFactory ignored = engine.select(comp, hiddenKeyInputOrderSql, sqlExecutionContext);
                         PlanOrderOracle.Captured cut = oracle.capture(hiddenKeyInputOrderSql, comp)) {
                        Assert.assertNull("BATCH Sort must absorb hidden-key cut", cut);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
                TestUtils.assertEquals(
                        """
                                e0\te1\te2
                                x\t2024-02-03T00:00:00.000000Z\t1
                                x\t2024-02-04T00:00:00.000000Z\t1
                                """,
                        runSql(QueryEngine.BATCH, hiddenKeyInputOrderSql)
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPhase1ImplicitGroupingAndRegressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, a INT)");
            execute("INSERT INTO t VALUES (0, 1), (0, 2), (1, 3), (1, 4)");
            execute("CREATE TABLE u (uk INT, a INT, v INT)");
            execute("INSERT INTO u VALUES (0, 2, 4), (1, 4, 8)");
            execute("CREATE TABLE ts_tbl (ts TIMESTAMP, k INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ts_tbl SELECT timestamp_sequence('2024-01-01', 3_600_000_000L), (x % 3)::INT, x FROM long_sequence(100)");

            // P0-8: computed implicit grouping key with uncorrelated cursor comparison groups by the expression, both engines.
            final String p08Sql = "SELECT x % 2 = (SELECT 1) p, count() n FROM long_sequence(1_000) ORDER BY p";
            final String p08Expected = """
                    p\tn
                    false\t500
                    true\t500
                    """;
            TestUtils.assertEquals(p08Expected, runSql(QueryEngine.LEGACY, p08Sql));
            TestUtils.assertEquals(p08Expected, runSql(QueryEngine.BATCH, p08Sql));

            // C1: BATCH implicit aggregation with lifted uncorrelated and correlated SELECT scalar subqueries.
            execute("CREATE TABLE t_empty (k INT, v LONG)");
            execute("CREATE TABLE tb (b BOOLEAN)");
            execute("INSERT INTO tb VALUES (true), (false), (true)");
            execute("CREATE TABLE tu (id INT, u UUID)");
            execute("INSERT INTO tu VALUES (1, '11111111-1111-1111-1111-111111111111'), (2, '22222222-2222-2222-2222-222222222222'), (3, '33333333-3333-3333-3333-333333333333')");
            execute("CREATE TABLE uc (uk INT, v INT)");
            execute("INSERT INTO uc VALUES (0, 0), (1, 9)");
            TestUtils.assertEquals("""
                    s\tn
                    5\t4
                    """, runSql(QueryEngine.BATCH, "SELECT 1 + (SELECT max(a) FROM u) s, count() n FROM t"));
            TestUtils.assertEquals("""
                    s\tn
                    5\t0
                    """, runSql(QueryEngine.BATCH, "SELECT 1 + (SELECT max(a) FROM u) s, count() n FROM t_empty"));
            TestUtils.assertEquals("""
                    k\tc\tn
                    0\t8\t2
                    1\t8\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k, coalesce((SELECT max(v) FROM u), 0) c, count() n FROM t ORDER BY k"));
            TestUtils.assertEquals("""
                    k\ts\tn
                    0\t8\t2
                    1\t4\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k, CASE WHEN k = 0 THEN (SELECT max(v) FROM u) ELSE (SELECT min(v) FROM u) END s, count() n FROM t ORDER BY k"));
            TestUtils.assertEquals("""
                    s\tn
                    4\t2
                    5\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k + (SELECT max(a) FROM u) s, count() n FROM t ORDER BY s"));
            TestUtils.assertEquals("""
                    k\ts\tn
                    0\t5\t2
                    1\t6\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k, k + 1 + (SELECT max(a) FROM u) s, count() n FROM t ORDER BY k"));
            TestUtils.assertEquals("""
                    s\tn
                    1\t50
                    2\t50
                    """, runSql(QueryEngine.BATCH, "SELECT (x % 2) + (SELECT 1) s, count() n FROM long_sequence(100) ORDER BY s"));
            // Correlated scalar subquery inside a comparison under implicit GROUP BY.
            TestUtils.assertEquals("""
                    k\teq\tn
                    0\ttrue\t2
                    1\tfalse\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k, k = (SELECT max(uc.v) FROM uc WHERE uc.uk = t.k) eq, count() n FROM t ORDER BY k"));
            // Non-cursor comparison types (BOOLEAN, UUID) group by the exact boolean comparison result, not the raw column.
            TestUtils.assertEquals("""
                    eq\tn
                    false\t1
                    true\t2
                    """, runSql(QueryEngine.BATCH, "SELECT b = (SELECT true) eq, count() n FROM tb ORDER BY eq"));
            TestUtils.assertEquals("""
                    eq\tn
                    false\t3
                    """, runSql(QueryEngine.BATCH, "SELECT u = (SELECT '00000000-0000-0000-0000-000000000000'::UUID) eq, count() n FROM tu"));
            // Computed/cast non-literal operands of non-cursor types compared against cursor-supported scalar subqueries.
            TestUtils.assertEquals("""
                    eq\tn
                    false\t2
                    true\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k::DECIMAL(10, 2) = (SELECT 1) eq, count() n FROM t ORDER BY eq"));
            TestUtils.assertEquals("""
                    eq\tn
                    false\t2
                    true\t2
                    """, runSql(QueryEngine.BATCH, "SELECT cast(k AS IPv4) = (SELECT '0.0.0.1'::IPv4) eq, count() n FROM t ORDER BY eq"));
            TestUtils.assertEquals("""
                    eq\tn
                    false\t2
                    true\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k::DATE = (SELECT 0L) eq, count() n FROM t ORDER BY eq"));
            TestUtils.assertEquals("""
                    eq\tn
                    false\t4
                    """, runSql(QueryEngine.BATCH, "SELECT concat('00000000-0000-0000-0000-00000000000', k)::UUID = (SELECT null) eq, count() n FROM t ORDER BY eq"));
            // Subquery on LHS of IN under both implicit GROUP BY and plain SELECT.
            TestUtils.assertEquals("""
                    k\tm\tn
                    0\tfalse\t2
                    1\ttrue\t2
                    """, runSql(QueryEngine.BATCH, "SELECT k, (SELECT max(uk) FROM uc) IN (2, k) m, count() n FROM t ORDER BY k"));
            TestUtils.assertEquals("""
                    k\tm
                    0\tfalse
                    0\tfalse
                    1\ttrue
                    1\ttrue
                    """, runSql(QueryEngine.BATCH, "SELECT k, (SELECT max(uk) FROM uc) IN (2, k) m FROM t ORDER BY k"));
            // SAMPLE BY stays on standard cursor comparison path.
            final String sampleSubSql = "SELECT ts, k = (SELECT 1) p, count() n FROM ts_tbl SAMPLE BY 1d";
            TestUtils.assertEquals(
                    sortLines("""
                            ts\tp\tn
                            2024-01-01T00:00:00.000000Z\tfalse\t16
                            2024-01-01T00:00:00.000000Z\ttrue\t8
                            2024-01-02T00:00:00.000000Z\tfalse\t16
                            2024-01-02T00:00:00.000000Z\ttrue\t8
                            2024-01-03T00:00:00.000000Z\tfalse\t16
                            2024-01-03T00:00:00.000000Z\ttrue\t8
                            2024-01-04T00:00:00.000000Z\tfalse\t16
                            2024-01-04T00:00:00.000000Z\ttrue\t8
                            2024-01-05T00:00:00.000000Z\tfalse\t2
                            2024-01-05T00:00:00.000000Z\ttrue\t2
                            """),
                    sortLines(runSql(QueryEngine.BATCH, sampleSubSql))
            );

            // P1-51: empty static interval combined with timestamp filter must not fail after dead timestamp pruning.
            final String p151Sql = "SELECT k, count() n FROM ts_tbl WHERE v != v AND ts >= '2024-01-02' GROUP BY k";
            TestUtils.assertEquals("k\tn\n", runSql(QueryEngine.LEGACY, p151Sql));
            TestUtils.assertEquals("k\tn\n", runSql(QueryEngine.BATCH, p151Sql));

            // P0-7: keyless count_distinct with FILTER inside SAMPLE BY must produce exact counts without UAF.
            final String p07Sql = "SELECT ts, count_distinct(v) FILTER (WHERE v % 3 = 0) c FROM ts_tbl SAMPLE BY 1d";
            TestUtils.assertEquals(
                    """
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t8
                            2024-01-02T00:00:00.000000Z\t8
                            2024-01-03T00:00:00.000000Z\t8
                            2024-01-04T00:00:00.000000Z\t8
                            2024-01-05T00:00:00.000000Z\t1
                            """,
                    runSql(QueryEngine.BATCH, p07Sql)
            );
        });
    }

    private static String complementIdRows(String allRows, String matchedRows) {
        final String[] allLines = allRows.split("\n");
        final String[] matchedLines = matchedRows.split("\n");
        final StringBuilder out = new StringBuilder();
        out.append(allLines[0]).append('\n');
        for (int i = 1; i < allLines.length; i++) {
            boolean isMatched = false;
            for (int j = 1; j < matchedLines.length; j++) {
                if (allLines[i].equals(matchedLines[j])) {
                    isMatched = true;
                    break;
                }
            }
            if (!isMatched) {
                out.append(allLines[i]).append('\n');
            }
        }
        return out.toString();
    }

    private static String sortLines(String output) {
        final String[] lines = output.split("\n", -1);
        if (lines.length <= 2) {
            return output;
        }
        Arrays.sort(lines, 1, lines.length - 1);
        return String.join("\n", lines);
    }

    private void assertRuntimeError(QueryEngine engine, String sql, Class<? extends Throwable> expectedType) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try {
            try (RecordCursorFactory factory = select(sql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                Assert.fail("expected " + expectedType.getSimpleName() + " on " + engine + " for: " + sql);
            }
        } catch (Throwable t) {
            if (!expectedType.isInstance(t)) {
                throw t;
            }
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertSqlError(QueryEngine engine, String sql, String expectedMessage) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try {
            try (RecordCursorFactory ignored = select(sql)) {
                Assert.fail("expected SqlException containing '" + expectedMessage + "' on " + engine + " for: " + sql);
            }
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String explainSql(QueryEngine engine, String sql) throws Exception {
        return runSql(engine, "EXPLAIN " + sql);
    }

    private String runSql(QueryEngine engine, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink first = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), first);
            cursor.toTop();
            final StringSink second = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), second);
            TestUtils.assertEquals("toTop() second pass diverged on " + engine + " for: " + sql, first, second);
            return first.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
