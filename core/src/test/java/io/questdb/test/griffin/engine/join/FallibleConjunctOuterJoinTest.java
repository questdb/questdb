/*******************************************************************************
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

import io.questdb.PropertyKey;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import org.junit.Before;
import org.junit.Test;

/**
 * An outer join drops the rows of its dropped side that no row matches before WHERE reads them. Once WHERE reduces the
 * join, a conjunct whose function may fail on a value of that side still reads only the rows the join keeps, and a
 * conjunct whose function cannot fail still filters the scan of that side.
 */
public class FallibleConjunctOuterJoinTest extends AbstractCairoTest {
    // each conjunct holds on the l row of k = 1 and fails on the l row of k = 2, which no r row matches
    private static final String[] FALLIBLE_CONJUNCTS = {
            "l.d76 + l.d76 > 0m",
            "l.d76 - l.d76b > 0m",
            "l.d40 * l.d40 > 0m",
            "l.d10 / l.z10 > 0m",
            "l.d76 / 1.55m > 0m",
            "l.d10 % l.z10 > 0m",
            "l.d76 % 1.55m > 0m",
            "ceil(l.dr, l.sc) IS NOT NULL",
            "ceiling(l.dr, l.sc) IS NOT NULL",
            "round_up(l.dr, l.sc) IS NOT NULL",
            "floor(l.drn, l.sc) IS NOT NULL",
            "ceil(l.dr, -9) IS NOT NULL",
            "round(l.r76) IS NOT NULL",
            "round(l.r76, 0) >= 0m",
            "round_half_even(l.r76) IS NOT NULL",
            "round_down(l.r76, l.k - 2) >= 0m",
            "ceil(l.r76) IS NOT NULL",
            "ceiling(l.r76) IS NOT NULL",
            "round_up(l.r76) IS NOT NULL",
            "round_down(l.r76) IS NOT NULL",
            "dateadd(l.u, l.stride, l.ts) IS NOT NULL",
            "dateadd(l.u, l.stride, l.ts, 'UTC') IS NOT NULL",
            "dateadd('M', l.stride, l.ts) IS NOT NULL",
            "dateadd('M', 2_147_483_647, l.ts) IS NOT NULL",
            "dateadd('d', 1, l.ts, l.tz) IS NOT NULL",
            "dateadd('d', l.ns, l.ts, 'UTC') IS NOT NULL",
            "dateadd('M', l.stride, l.ts, 'UTC') IS NOT NULL",
            "dateadd('M', 2_147_483_647, l.ts, 'UTC') IS NOT NULL",
            "substring(l.s, 1, l.n) <> 'zz'",
            "__lateral_limit(l.n, 0) > 0",
            "interval(l.lo, l.hi) IS NOT NULL",
            "interval('2024-01-15', l.hi) IS NOT NULL",
            "l.a1[l.i0] > 0",
            "l.a1[l.i0:2][1] > 0",
            "dim_length(l.a1, l.i0) > 0",
            "ARRAY[l.a1, l.a2][1, 1] > 0",
            "(l.a1 + l.a2)[1] > 0",
            "(l.a1 - l.a2)[1] < 0",
            "(l.a1 * l.a2)[1] > 0",
            "(l.a1 / l.a2)[1] > 0",
            "dot_product(l.a1, l.a2) > 0",
            "matmul(l.m1, l.m2)[1, 1] > 0",
            "array_build(1, l.n, 1.0)[1] > 0",
            "l2price(1.0, l.a1, l.a2) > 0",
            "geo_distance_meters(l.lat, l.lon, 0.0, 0.0) > 0",
            "geo_distance_meters(0.0, 0.0, l.lat, l.lon) > 0",
            "geo_within_radius_latlon(l.lat, l.lon, 0.0, 0.0, 1e6)",
            "geo_within_radius_latlon(0.0, 0.0, l.lat, l.lon, l.w * 1e5)",
            "lpad(l.s, l.w) <> 'zz'",
            "lpad(l.s, l.w, 'x') <> 'zz'",
            "lpad(l.v, l.w) <> 'zz'",
            "lpad(l.v, l.w, l.v) <> 'zz'",
            "rpad(l.s, l.w) <> 'zz'",
            "rpad(l.s, l.w, 'x') <> 'zz'",
            "rpad(l.v, l.w) <> 'zz'",
            "rpad(l.v, l.w, l.v) <> 'zz'",
            "replace(l.s, 'a', 'aaaaaaaaaa') <> 'zz'",
            "replace(l.v, 'a', 'aaaaaaaaaa') <> 'zz'",
            "regexp_replace(l.s, 'a', 'aaaaaaaaaa') <> 'zz'",
            "regexp_replace(l.v, 'a', 'aaaaaaaaaa') <> 'zz'",
            "bar(l.lat, 0.0, 1000.0, l.w) <> 'zz'",
            "l.sy = '2024-01-10T00:00:00.000000Z'::timestamp",
            "l.sy = l.ts",
            "l.ts = l.sy",
            "l.sy <> l.lo",
            "l.lo != l.sy",
            "l.sy <> '2024-01-01T00:00:00.000000Z'::timestamp",
            "l.ts <= l.sy",
            "l.ts = l.vt",
            "l.vt = '2024-01-10T00:00:00.000000Z'::timestamp",
            "l.ts >= l.st",
            "l.ts::date = l.vt",
            "l.ts IN (l.sy, '2024-01-05')",
            "l.ts IN (l.sy)",
            "l.lo NOT IN (l.sy, '2024-01-05')",
            "l.ts IN (l.vt, '2024-01-05')",
            "l.ts IN (l.st, l.lo)",
            "greatest(l.d76, l.g38) > 0m",
            "least(l.d76, l.g38) > 0m",
            "greatest(l.f74, l.w) > 0m",
            "greatest(NULL, l.d76, l.g38) > 0m",
            "least(l.d76, NULL, l.g38) > 0m",
    };

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 120);
    }

    @Test
    public void testFallibleConjunctStaysAtJoin() throws Exception {
        // each conjunct may fail on a value of l, as most fail on every l row that holds a value, so the plan shows
        // that it filters the joined rows
        assertMemoryLeak(() -> {
            createTables();
            for (String conjunct : new String[]{
                    "l.d10 / 0 > 0m",
                    "l.d10 / 0.00m > 0m",
                    "l.d10 % 0 > 0m",
                    "l.d10 % 0." + "0".repeat(21) + "m > 0m",
                    "l.d10 % 0." + "0".repeat(40) + "m > 0m",
                    "l.f74 / 1.5m > 0m",
                    "l.f74 % 0." + "0".repeat(75) + "1m > 0m",
                    "round(l.d76, -76) IS NOT NULL",
                    "l.a1[0] > 0",
                    "geo_within_radius_latlon(1.0, 1.0, 999.0, 0.0, l.w)",
                    "geo_distance_meters(1.0, 1.0, 999.0, l.lon) > 0",
                    "geo_distance_meters(0.0, l.lon, 0.0, 0.0) > 0",
                    "geo_distance_meters(0.0, 0.0, 0.0, l.lon) > 0",
                    "geo_within_radius_latlon(0.0, l.lon, 0.0, 0.0, 1.0)",
                    "geo_within_radius_latlon(0.0, 0.0, 0.0, l.lon, 1.0)",
            }) {
                assertQuery("SELECT l.k, r.k FROM l RIGHT JOIN r ON l.k = r.k WHERE l.k > 0 AND " + conjunct)
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Join", "filter: l.k > 0\n")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join")
                        .assertsPlanContaining("filter: 0<k\n");
            }
        });
    }

    @Test
    public void testFallibleConjunctReadsEveryRowOfInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT l.k, r.k FROM l JOIN r ON l.k = r.k WHERE l.k > 0 AND l.d10 / l.z10 > 0m")
                    .noLeakCheck()
                    .failsWith("'/' operation failed: Division by zero");
        });
    }

    @Test
    public void testFallibleConjunctReadsMatchedRowsOfLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String conjunct : FALLIBLE_CONJUNCTS) {
                assertQuery("SELECT r.k, l.k FROM r LEFT JOIN l ON l.k = r.k WHERE l.k > 0 AND " + conjunct)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join")
                        .withPlanContaining("filter: 0<k\n")
                        .withBatchPlanContaining("Hash Join", "filter: l.k > 0\n")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join")
                        .returns("""
                                k\tk1
                                1\t1
                                """);
            }
        });
    }

    @Test
    public void testFallibleConjunctReadsMatchedRowsOfRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String conjunct : FALLIBLE_CONJUNCTS) {
                assertQuery("SELECT l.k, r.k FROM l RIGHT JOIN r ON l.k = r.k WHERE l.k > 0 AND " + conjunct)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join")
                        .withPlanContaining("filter: 0<k\n")
                        .withBatchPlanContaining("Hash Join", "filter: l.k > 0\n")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join")
                        .returns("""
                                k\tk1
                                1\t1
                                """);
            }
        });
    }

    @Test
    public void testInfallibleConjunctFiltersScanOfDroppedSide() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String conjunct : new String[]{
                    "l.d10 + l.d10 > 0m",
                    "l.d10 - l.z10 < 1m",
                    "l.d10 * l.z10 >= 0m",
                    "l.d10 / 2 > 0m",
                    "l.d10 / 0.5m > 0m",
                    "l.d10 % 3 >= 0m",
                    "l.d10 % 3.00m >= 0m",
                    "l.d10 % 12345678901234567890.5m >= 0m",
                    "l.d10 % 0." + "0".repeat(20) + "1m >= 0m",
                    "l.d10 % 1234567890123456789012345678901234567890.5m >= 0m",
                    "l.d10 % -1234567890123456789012345678901234567890.5m >= 0m",
                    "l.d10 % 0." + "0".repeat(40) + "1m >= 0m",
                    "l.d10 % 0." + "0".repeat(20) + "100000000000000000000m >= 0m",
                    "l.d10 / NULL IS NULL",
                    "l.d10 + NULL IS NULL",
                    "l.d10 * NULL IS NULL",
                    "ceil(l.dr, -8) IS NOT NULL",
                    "ceil(l.dr, 1) IS NOT NULL",
                    "round(l.dr, l.sc) IS NOT NULL",
                    "round_down(l.dr, l.sc) IS NOT NULL",
                    "round_half_even(l.dr, l.sc) IS NOT NULL",
                    "floor(l.drn) IS NOT NULL",
                    "round(l.d76, -75) IS NOT NULL",
                    "dateadd('d', l.stride, l.ts) IS NOT NULL",
                    "dateadd('M', 1, l.ts) IS NOT NULL",
                    "dateadd('M', 2_147_483_636, l.ts) IS NOT NULL",
                    "dateadd('d', 1, l.ts, 'UTC') IS NOT NULL",
                    "dateadd('M', 1, l.ts, 'UTC') IS NOT NULL",
                    "l.ts < interval_end(interval(now(), now()))",
                    "substring(l.s, 1, 2) <> 'zz'",
                    "l.a1[1] > 0",
                    "l.a1[1:2][1] > 0",
                    "dim_length(l.a1, 1) > 0",
                    "ARRAY[ARRAY[l.lat, l.lon], ARRAY[l.lon, l.lat]][1, 1] > 0",
                    "ARRAY[l.lat, l.lon][1] > 0",
                    "ARRAY[l.a1][1, 1] > 0",
                    "ARRAY[ARRAY[1.0, 2.0], ARRAY[3.0, 4.0]][1, 1] <= l.lat",
                    "geo_within_radius_latlon(1.0, 1.0, 0.0, 0.0, l.w * 1e5)",
                    "l.ts = '2024-01-10T00:00:00.000000Z'",
                    "l.sy = '2024-01-10T00:00:00.000000Z'",
                    "l.ts IN ('2024-01-10', '2024-01-05')",
                    "l.ts IN l.vt",
                    "l.ts IN l.st",
                    "greatest(l.d10, l.g38) > 0m",
                    "least(l.d40, l.d10) > 0m",
                    "greatest(l.r76, l.f74) > 0m",
                    "greatest(l.d10, NULL, l.g38) > 0m",
                    "greatest(l.d76, l.g38, l.lat) > 0",
                    "least(l.d76, l.g38, l.lat) > 0",
                    "greatest(l.w, l.k) > 0",
            }) {
                assertQuery("SELECT l.k, r.k FROM l RIGHT JOIN r ON l.k = r.k WHERE l.k > 0 AND " + conjunct)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join", "Filter filter: ")
                        .withBatchPlanContaining("Hash Join", "filter: l.k > 0 AND ")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join", "└─Filter")
                        .returns("""
                                k\tk1
                                1\t1
                                """);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextComparedWithTimestampFiltersScanOfDroppedSide() throws Exception {
        // the comparison reads the text of the bind variable once, when the cursor opens, so it fails in every
        // execution or in none, whatever rows it reads
        assertMemoryLeak(() -> {
            createTables();
            for (String text : new String[]{"2024-01-10T00:00:00.000000Z", "2024-01-10"}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, text);
                assertQuery("SELECT l.k, r.k FROM l RIGHT JOIN r ON l.k = r.k WHERE l.k > 0 AND l.ts = $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join", "Filter filter: ")
                        .withBatchPlanContaining("Hash Join", "filter: l.k > 0 AND ")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join", "└─Filter")
                        .returns("""
                                k\tk1
                                1\t1
                                """);
            }
        });
    }

    @Test
    public void testTextComparedWithTimestampReadsMatchedRowsOfOuterJoin() throws Exception {
        // the comparison alone reduces the join, and it fails on the text of each b row that no a row matches
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT)");
            execute("INSERT INTO a VALUES (1)");
            execute("CREATE TABLE b (id INT, vc VARCHAR)");
            execute("INSERT INTO b VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, ''), (3, 'n/a')");
            for (String query : new String[]{
                    "SELECT a.id, b.id, b.vc FROM a LEFT JOIN b ON a.id = b.id WHERE b.vc = '2024-01-01T00:00:00.000000Z'::timestamp",
                    "SELECT a.id, b.id, b.vc FROM b RIGHT JOIN a ON a.id = b.id WHERE b.vc = '2024-01-01T00:00:00.000000Z'::timestamp",
                    "SELECT a.id, b.id, b.vc FROM a LEFT JOIN b ON a.id = b.id WHERE '2024-01-01T00:00:00.000000Z'::timestamp = b.vc",
            }) {
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("Outer Join", "Async JIT Filter", "Async Filter")
                        .withBatchPlanContaining("Hash Join")
                        .withBatchPlanNotContaining("Right Join", "Left Join", "Full Join")
                        .withBatchPlanMatching("(?m)^\\|\\s+\\d+\\s+\\|[^|]*Table Scan\\s+\\|\\s+b\\s+\\|")
                        .returns("""
                                id\tid1\tvc
                                1\t1\t2024-01-01T00:00:00.000000Z
                                """);
            }
        });
    }

    private static String decimal(String digit, int zeros) {
        return digit + "0".repeat(zeros) + 'm';
    }

    private static void createTables() throws SqlException {
        execute("""
                CREATE TABLE l (
                    k INT, d76 DECIMAL(76, 0), d76b DECIMAL(76, 0), d40 DECIMAL(40, 0), d10 DECIMAL(10, 2),
                    z10 DECIMAL(10, 2), f74 DECIMAL(74, 74), dr DECIMAL(10, 2), drn DECIMAL(10, 2), sc INT, r76 DECIMAL(76, 76), u CHAR,
                    stride INT, ts TIMESTAMP, ns INT, tz STRING, lo TIMESTAMP, hi TIMESTAMP, i0 INT, n INT,
                    a1 DOUBLE[], a2 DOUBLE[], m1 DOUBLE[][], m2 DOUBLE[][], lat DOUBLE, lon DOUBLE, s STRING,
                    v VARCHAR, w INT, sy SYMBOL, vt VARCHAR, st STRING, g38 DECIMAL(40, 38)
                )""");
        execute("INSERT INTO l VALUES "
                + "(1, 2m, 1m, 2m, 2.00m, 3.00m, 0.5m, -2.00m, 2.00m, 0, 0m, 'd', 1, '2024-01-10', 1, 'UTC', '2024-01-01',"
                + " '2024-02-01', 1, 1, ARRAY[1.0, 2.0], ARRAY[3.0, 4.0], ARRAY[[1.0, 2.0]], ARRAY[[1.0], [2.0]], 1.0, 1.0,"
                + " 'b', 'b', 5, '2024-01-10T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z',"
                + " 0.5m), "
                + "(2, " + decimal("9", 75) + ", -" + decimal("9", 75) + ", " + decimal("1", 39) + ", 5.00m, 0.00m, 0.5m, 5.00m,"
                + " -5.00m, -9, 0.5m, 'M', 2_147_483_647, '2024-02-10', NULL, 'bogus', '2024-03-01', '2024-01-01', 0, -1,"
                + " ARRAY[1.0, 2.0], ARRAY[1.0, 2.0, 3.0], ARRAY[[1.0, 2.0]], ARRAY[[1.0, 2.0]], 999.0, 1.0,"
                + " 'aaaaaaaaaaaaaaaaaaaa', 'aaaaaaaaaaaaaaaaaaaa', 1000, 'abc', 'n/a', '', 0.5m)");
        execute("CREATE TABLE r (k INT)");
        execute("INSERT INTO r VALUES (1), (3)");
    }
}
