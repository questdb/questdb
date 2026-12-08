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
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * Operators that compare two rows of a projection with memoized columns. They hold the
 * projection cursor's record A on one row and its record B on another and read both between two
 * cursor moves; the two records share one memoizer per column, which must keep their values apart.
 * <p>
 * The optimiser memoizes a projected column that the query references more than once. Tests
 * disable memoization by default, hence {@link #allowFunctionMemoization()}. Joins over such a
 * projection are in {@code TemporalJoinOverProjectionTest}.
 * <p>
 * Each test asserts the operator in its plan besides the memoized column. The same query returns
 * the right rows on another route, such as the encoded sort or the window cursor that
 * {@code cairo.sql.window.cached.light.enabled=false} selects, even with memoizers that mix the
 * two records up, so a test that takes such a route passes without checking anything.
 */
public class MemoizedProjectionTest extends AbstractCairoTest {

    @Test
    public void testDistinctWithWindowFunction() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            // two rows per timestamp, which differ in the memoized column
            execute("CREATE TABLE dup (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dup VALUES
                    (1, '2026-12-01T00:00:00.000000Z'),
                    (6, '2026-12-01T00:00:00.000000Z'),
                    (2, '2026-12-01T00:00:01.000000Z'),
                    (7, '2026-12-01T00:00:01.000000Z'),
                    (3, '2026-12-01T00:00:02.000000Z'),
                    (8, '2026-12-01T00:00:02.000000Z'),
                    (4, '2026-12-01T00:00:03.000000Z'),
                    (9, '2026-12-01T00:00:03.000000Z')
                    """);
            // DISTINCT over a designated timestamp compares each row with the previous row of the same
            // timestamp. ORDER BY reads the DISTINCT cursor to its end before it returns a row.
            assertQuery("SELECT DISTINCT ts, x % 2 a, a + 1 a1, count() OVER () c FROM dup ORDER BY ts, a")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("DistinctTimeSeries", "memoize(x%2)")
                    .returns("""
                            ts\ta\ta1\tc
                            2026-12-01T00:00:00.000000Z\t0\t1\t8
                            2026-12-01T00:00:00.000000Z\t1\t2\t8
                            2026-12-01T00:00:01.000000Z\t0\t1\t8
                            2026-12-01T00:00:01.000000Z\t1\t2\t8
                            2026-12-01T00:00:02.000000Z\t0\t1\t8
                            2026-12-01T00:00:02.000000Z\t1\t2\t8
                            2026-12-01T00:00:03.000000Z\t0\t1\t8
                            2026-12-01T00:00:03.000000Z\t1\t2\t8
                            """);
        });
    }

    @Test
    public void testOrderByLimitWithEncodedSortDisabled() throws Exception {
        allowFunctionMemoization();
        // the tree-based top-K sort compares the incoming row with a row it kept
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
        assertMemoryLeak(() -> {
            // three rows per partition: the rows the query returns come from the last partition
            execute("CREATE TABLE tab (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tab SELECT x, timestamp_sequence('2026-12-01T00:00:00.000000Z', 1_200_000_000) FROM long_sequence(12)");

            assertQuery("SELECT 100 - x a, a + 1 b FROM tab ORDER BY a LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 3", "memoize(100-x)")
                    .returns("""
                            a\tb
                            88\t89
                            89\t90
                            90\t91
                            """);

            assertQuery("SELECT concat('k', (100 - x)::string) s, s || 'x' s1 FROM tab ORDER BY s LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 3", "memoize(concat(")
                    .returns("""
                            s\ts1
                            k88\tk88x
                            k89\tk89x
                            k90\tk90x
                            """);
        });
    }

    @Test
    public void testWindowRankFunctions() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab SELECT x, timestamp_sequence('2026-12-01T00:00:00.000000Z', 1_000_000) FROM long_sequence(10)");

            // rank() and dense_rank() compare each row with the previous row in the window's order:
            // a = 0 for two rows, 1 for three, 2 for three and 3 for two
            assertQuery("""
                    SELECT a, a1, rank() OVER (ORDER BY a) r, dense_rank() OVER (ORDER BY a) dr
                    FROM (SELECT x % 4 a, a + 1 a1 FROM tab)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight", "memoize(x%4)")
                    .returns("""
                            a\ta1\tr\tdr
                            1\t2\t3\t2
                            2\t3\t6\t3
                            3\t4\t9\t4
                            0\t1\t1\t1
                            1\t2\t3\t2
                            2\t3\t6\t3
                            3\t4\t9\t4
                            0\t1\t1\t1
                            1\t2\t3\t2
                            2\t3\t6\t3
                            """);

            assertQuery("""
                    SELECT s, s1, rank() OVER (ORDER BY s) r, dense_rank() OVER (ORDER BY s) dr
                    FROM (SELECT concat('k', (x % 4)::string) s, s || 'x' s1 FROM tab)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight", "memoize(concat(")
                    .returns("""
                            s\ts1\tr\tdr
                            k1\tk1x\t3\t2
                            k2\tk2x\t6\t3
                            k3\tk3x\t9\t4
                            k0\tk0x\t1\t1
                            k1\tk1x\t3\t2
                            k2\tk2x\t6\t3
                            k3\tk3x\t9\t4
                            k0\tk0x\t1\t1
                            k1\tk1x\t3\t2
                            k2\tk2x\t6\t3
                            """);

            // a partitioned window keeps a rank per partition: p = 0 holds a = 2, 0, 2, 0, 2 and p = 1 holds 1, 3, 1, 3, 1
            assertQuery("""
                    SELECT p, a, a1, rank() OVER (PARTITION BY p ORDER BY a) r, dense_rank() OVER (PARTITION BY p ORDER BY a) dr
                    FROM (SELECT x % 2 p, x % 4 a, a + 1 a1 FROM tab)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight", "memoize(x%4)")
                    .returns("""
                            p\ta\ta1\tr\tdr
                            1\t1\t2\t1\t1
                            0\t2\t3\t3\t2
                            1\t3\t4\t4\t2
                            0\t0\t1\t1\t1
                            1\t1\t2\t1\t1
                            0\t2\t3\t3\t2
                            1\t3\t4\t4\t2
                            0\t0\t1\t1\t1
                            1\t1\t2\t1\t1
                            0\t2\t3\t3\t2
                            """);
        });
    }
}
