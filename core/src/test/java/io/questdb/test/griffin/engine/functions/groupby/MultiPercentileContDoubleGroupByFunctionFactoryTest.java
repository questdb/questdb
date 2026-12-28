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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

public class MultiPercentileContDoubleGroupByFunctionFactoryTest extends AbstractCairoTest {

    private static final String txDdl = """
            CREATE TABLE tx_traffic (timestamp TIMESTAMP, value DOUBLE);
            """;
    private static final String txDml = """
            INSERT INTO tx_traffic (timestamp, value) VALUES
            ('2022-05-02T14:51:28Z', '10.978'),
            ('2022-05-02T14:51:58Z', '85.063'),
            ('2022-05-02T14:52:28Z', '148.83'),
            ('2022-05-02T14:52:58Z', '135.881'),
            ('2022-05-02T14:53:28Z', '47.674'),
            ('2022-05-02T14:53:58Z', '61.336'),
            ('2022-05-02T14:54:28Z', '9.651'),
            ('2022-05-02T14:54:58Z', '63.451'),
            ('2022-05-02T14:55:28Z', '8.618'),
            ('2022-05-02T14:55:58Z', '61.774'),
            ('2022-05-02T14:56:28Z', '8.1'),
            ('2022-05-02T14:56:58Z', '177.434'),
            ('2022-05-02T14:57:28Z', '12.955'),
            ('2022-05-02T14:57:58Z', '62.164'),
            ('2022-05-02T14:58:28Z', '161.288'),
            ('2022-05-02T14:58:58Z', '63.363'),
            ('2022-05-02T14:59:28Z', '10.228'),
            ('2022-05-02T14:59:58Z', '60.801'),
            ('2022-05-02T15:00:28Z', '14.053'),
            ('2022-05-02T15:00:58Z', '200.455'),
            ('2022-05-02T15:01:28Z', '406.977'),
            ('2022-05-02T15:01:58Z', '849.035'),
            ('2022-05-02T15:02:28Z', '14.674'),
            ('2022-05-02T15:02:58Z', '126.668'),
            ('2022-05-02T15:03:28Z', '217.782'),
            ('2022-05-02T15:03:58Z', '66.75'),
            ('2022-05-02T15:04:28Z', '39.856'),
            ('2022-05-02T15:04:58Z', '289.615'),
            ('2022-05-02T15:05:28Z', '182.917'),
            ('2022-05-02T15:05:58Z', '219.222'),
            ('2022-05-02T15:06:28Z', '125.86'),
            ('2022-05-02T15:06:58Z', '87.316'),
            ('2022-05-02T15:07:28Z', '191.085'),
            ('2022-05-02T15:07:58Z', '242.04'),
            ('2022-05-02T15:08:28Z', '224.195'),
            ('2022-05-02T15:08:58Z', '240.752'),
            ('2022-05-02T15:09:28Z', '70.349'),
            ('2022-05-02T15:09:58Z', '177.227'),
            ('2022-05-02T15:10:28Z', '184.439'),
            ('2022-05-02T15:10:58Z', '118.329'),
            ('2022-05-02T15:11:28Z', '8.316'),
            ('2022-05-02T15:11:58Z', '63.863'),
            ('2022-05-02T15:12:28Z', '13.639'),
            ('2022-05-02T15:12:58Z', '60.102'),
            ('2022-05-02T15:13:28Z', '47.509'),
            ('2022-05-02T15:13:58Z', '62.541'),
            ('2022-05-02T15:14:28Z', '11.976'),
            ('2022-05-02T15:14:58Z', '59.689'),
            ('2022-05-02T15:15:28Z', '8.939'),
            ('2022-05-02T15:15:58Z', '65.81');
            """;

    @Test
    public void testBindVariablePercentiles() throws Exception {
        // bind variables are runtime constants, so the factories accept them as percentiles
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(100))");
            final String expected = """
                    percentile_cont\tquantile_cont
                    [25.75,50.5]\t[25.75,50.5]
                    """;
            assertQuery("SELECT percentile_cont(x, ARRAY[0.25, 0.5]), quantile_cont(x, ARRAY[0.25, 0.5]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            // an array built from bind variables
            bindVariableService.clear();
            bindVariableService.setDouble(0, 0.25);
            bindVariableService.setDouble(1, 0.5);
            assertQuery("SELECT percentile_cont(x, ARRAY[$1, $2]), quantile_cont(x, ARRAY[$1, $2]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            // an array bind variable
            try (DirectArray percentiles = new DirectArray()) {
                percentiles.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                percentiles.setDimLen(0, 2);
                percentiles.applyShape();
                percentiles.putDouble(0, 0.25);
                percentiles.putDouble(1, 0.5);
                bindVariableService.clear();
                bindVariableService.setArray(0, percentiles);
                assertQuery("SELECT percentile_cont(x, $1), quantile_cont(x, $1) FROM test")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testCompareDiscVsCont() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (2.0), (3.0), (4.0)");
            // For 4 values:
            // percentile_cont at 0.5: position = 1.5, interpolates to 2.5
            // percentile_disc at 0.5: ceil(4*0.5)-1 = 1, returns 2.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.5, 0.5]), percentile_disc(x, ARRAY[0.5, 0.5]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont\tpercentile_disc
                            [2.5,2.5]\t[2.0,2.0]
                            """);
        });
    }

    @Test
    public void testInvalidPercentileInArray1() throws Exception {
        assertException(
                "SELECT percentile_cont(x::DOUBLE, ARRAY[0.98, 1.1]) FROM long_sequence(1)",
                39,
                "invalid percentile"
        );
    }

    @Test
    public void testInvalidPercentileInArray2() throws Exception {
        assertException(
                "SELECT percentile_cont(x::DOUBLE, ARRAY[0.98, -1.1]) FROM long_sequence(1)",
                39,
                "invalid percentile"
        );
    }

    @Test
    public void testInvalidPercentileInArrayMixed() throws Exception {
        assertException(
                "SELECT percentile_cont(x::DOUBLE, ARRAY[0.5, 0.95, 1.5, 0.98]) FROM long_sequence(1)",
                39,
                "invalid percentile"
        );
    }

    @Test
    public void testInterpolationBetweenExtremes() throws Exception {
        // hi - lo overflows for these two values, but every interpolated value lies between them.
        // DuckDB returns the same three values; the last is one ulp below max / 2 because
        // 0.75 * (hi - lo) rounds.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.7976931348623157E308), (-1.7976931348623157E308)");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.5, 0.25, 0.75]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [0.0,-8.988465674311579E307,8.988465674311578E307]
                            """);
        });
    }

    @Test
    public void testPercentilesNotOneDimensional() throws Exception {
        // the result is always one-dimensional, so a deeper percentile list would lose its shape
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(100))");
            for (String function : new String[]{"percentile_cont", "quantile_cont"}) {
                String sql = "SELECT " + function + "(x, ARRAY[[0.1, 0.5], [0.9, 0.99]]) FROM test";
                assertExceptionNoLeakCheck(sql, sql.indexOf('['), "array is not one-dimensional");
                sql = "SELECT " + function + "(x, transpose(ARRAY[[0.1, 0.5], [0.9, 0.99]])) FROM test";
                assertExceptionNoLeakCheck(sql, sql.indexOf("transpose"), "array is not one-dimensional");
            }
        });
    }

    @Test
    public void testNullPercentiles() throws Exception {
        // a NULL percentile list fails like a NULL percentile does, rather than yielding []
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x, (x % 2)::INT k FROM long_sequence(100))");
            for (String function : new String[]{"percentile_cont", "quantile_cont"}) {
                String sql = "SELECT " + function + "(x, NULL::DOUBLE[]) p FROM test";
                assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "percentile array must not be NULL");
                sql = "SELECT k, " + function + "(x, NULL::DOUBLE[]) p FROM test";
                assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "percentile array must not be NULL");
            }
        });
    }

    @Test
    public void testNullPercentilesEmptyTable() throws Exception {
        // like a NULL percentile, a NULL list fails only when a group has values to compute
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE, k INT)");
            execute("INSERT INTO test VALUES (null, 1), (null, 2)");
            for (String function : new String[]{"percentile_cont", "quantile_cont"}) {
                for (String filter : new String[]{"WHERE false", ""}) {
                    assertQuery("SELECT " + function + "(x, NULL::DOUBLE[]) p FROM test " + filter)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    p
                                    null
                                    """);
                }
                assertQuery("SELECT k, " + function + "(x, NULL::DOUBLE[]) p FROM test ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tp
                                1\tnull
                                2\tnull
                                """);
            }
        });
    }

    @Test
    public void testPercentilesNotOneDimensionalEmptyTable() throws Exception {
        // over an empty table the function never reads the percentile list, so only the
        // factory can reject it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            for (String function : new String[]{"percentile_cont", "quantile_cont"}) {
                final String sql = "SELECT " + function + "(x, ARRAY[[0.1, 0.5], [0.9, 0.99]]) FROM test";
                assertExceptionNoLeakCheck(sql, sql.indexOf('['), "array is not one-dimensional");
            }
        });
    }

    @Test
    public void testSlicedPercentiles() throws Exception {
        // a slice or sub-array shares the backing buffer of its parent array, starting at an
        // offset and possibly striding over it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x, (x % 2)::INT k FROM long_sequence(100))");
            for (String percentiles : new String[]{
                    "ARRAY[0.25, 0.5]",
                    "ARRAY[0.1, 0.25, 0.5, 0.99][2:4]",
                    "ARRAY[[0.1, 0.2], [0.25, 0.5]][2]",
                    "ARRAY[[0.1, 0.25], [0.2, 0.5]][1:, 2]",
                    // the slice leaves out the invalid percentile
                    "ARRAY[-1.0, 0.25, 0.5][2:4]"
            }) {
                assertQuery("SELECT percentile_cont(x, " + percentiles + ") p, quantile_cont(x, " + percentiles + ") q FROM test")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                p\tq
                                [25.75,50.5]\t[25.75,50.5]
                                """);
                assertQuery("SELECT k, percentile_cont(x, " + percentiles + ") p FROM test ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tp
                                0\t[26.5,51.0]
                                1\t[25.5,50.0]
                                """);
            }
            assertQuery("SELECT percentile_cont(x, ARRAY[0.1, 0.5][2:2]) p FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            p
                            []
                            """);
        });
    }

    @Test
    public void testNegativePercentileInArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(100))");
            final String sql = "SELECT percentile_cont(x, ARRAY[0.5, -0.25]) FROM test";
            assertExceptionNoLeakCheck(sql, sql.indexOf('['), "invalid percentile [expected=range(0.0, 1.0), actual=-0.25]");
        });
    }

    @Test
    public void testMultiPercentileContGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS category, cast(x AS DOUBLE) AS value FROM long_sequence(10)" +
                    ")");
            assertQuery("SELECT category, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_cont
                            0\t[4.0,6.0,8.0]
                            1\t[3.0,5.0,7.0]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContGroupByWithAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT 1 AS category, null::DOUBLE AS value FROM long_sequence(5)" +
                    ")");
            assertQuery("SELECT category, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) FROM test GROUP BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_cont
                            1\tnull
                            """);
        });
    }

    @Test
    public void testMultiPercentileContGroupByWithExtremePercentiles() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS category, cast(x AS DOUBLE) AS value FROM long_sequence(10)" +
                    ")");
            assertQuery("SELECT category, percentile_cont(value, ARRAY[0.0, 0.5, 1.0]) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_cont
                            0\t[2.0,6.0,10.0]
                            1\t[1.0,5.0,9.0]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContGroupByWithMultipleColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS cat1, x % 3 AS cat2, cast(x AS DOUBLE) AS value " +
                    "FROM long_sequence(12)" +
                    ")");
            // cat1=0, cat2=0: values 6, 12 (2 values), n-1 = 1
            //   25th: 0.25 * 1 = 0.25 → 6 + 0.25*(12-6) = 7.5
            //   50th: 0.50 * 1 = 0.50 → 6 + 0.50*(12-6) = 9.0
            //   75th: 0.75 * 1 = 0.75 → 6 + 0.75*(12-6) = 10.5
            // cat1=0, cat2=1: values 4, 10 (2 values), n-1 = 1
            //   25th: 0.25 * 1 = 0.25 → 4 + 0.25*(10-4) = 5.5
            //   50th: 0.50 * 1 = 0.50 → 4 + 0.50*(10-4) = 7.0
            //   75th: 0.75 * 1 = 0.75 → 4 + 0.75*(10-4) = 8.5
            // cat1=0, cat2=2: values 2, 8 (2 values), n-1 = 1
            //   25th: 0.25 * 1 = 0.25 → 2 + 0.25*(8-2) = 3.5
            //   50th: 0.50 * 1 = 0.50 → 2 + 0.50*(8-2) = 5.0
            //   75th: 0.75 * 1 = 0.75 → 2 + 0.75*(8-2) = 6.5
            // Similar for cat1=1
            assertQuery("SELECT cat1, cat2, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) " +
                    "FROM test GROUP BY cat1, cat2 ORDER BY cat1, cat2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            cat1\tcat2\tpercentile_cont
                            0\t0\t[7.5,9.0,10.5]
                            0\t1\t[5.5,7.0,8.5]
                            0\t2\t[3.5,5.0,6.5]
                            1\t0\t[4.5,6.0,7.5]
                            1\t1\t[2.5,4.0,5.5]
                            1\t2\t[6.5,8.0,9.5]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContGroupByWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS category, " +
                    "CASE WHEN x % 4 = 0 THEN null ELSE cast(x AS DOUBLE) END AS value " +
                    "FROM long_sequence(10)" +
                    ")");
            // cat=0: 2, null, 6, null, 10 → non-null: 2, 6, 10 (3 values), sorted: [2, 6, 10], n-1 = 2
            //   25th: 0.25 * 2 = 0.5 → interpolate between index 0 and 1 → 2 + 0.5*(6-2) = 4.0
            //   50th: 0.50 * 2 = 1.0 → index 1 → 6.0
            //   75th: 0.75 * 2 = 1.5 → interpolate between index 1 and 2 → 6 + 0.5*(10-6) = 8.0
            // cat=1: 1, 3, 5, 7, 9 (5 values)
            //   25th: 0.25 * 4 = 1.0 → index 1 → 3.0
            //   50th: 0.50 * 4 = 2.0 → index 2 → 5.0
            //   75th: 0.75 * 4 = 3.0 → index 3 → 7.0
            assertQuery("SELECT category, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_cont
                            0\t[4.0,6.0,8.0]
                            1\t[3.0,5.0,7.0]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContGroupByWithSingleElement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x, cast(x AS DOUBLE) AS value FROM long_sequence(5)" +
                    ")");
            // Each group has one value, all percentiles should return that value
            assertQuery("SELECT x, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) FROM test GROUP BY x ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tpercentile_cont
                            1\t[1.0,1.0,1.0]
                            2\t[2.0,2.0,2.0]
                            3\t[3.0,3.0,3.0]
                            4\t[4.0,4.0,4.0]
                            5\t[5.0,5.0,5.0]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContWithFineGrainedPercentiles() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) value FROM long_sequence(100))");
            // Test with percentiles that have more decimal places
            final String expected = """
                    p
                    [10.9,25.75,33.967,50.5,67.033,75.25,90.10000000000001]
                    """;
            assertQuery("SELECT percentile_cont(value, ARRAY[0.1, 0.25, 0.333, 0.5, 0.667, 0.75, 0.9]) p FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            // the window function computes over all rows; LIMIT 1 trims only the output
            assertQuery("SELECT percentile_cont(value, ARRAY[0.1, 0.25, 0.333, 0.5, 0.667, 0.75, 0.9]) OVER () p FROM test LIMIT 1")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testMultiPercentileContWithNegativeValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x - 6 AS DOUBLE) value FROM long_sequence(10))");
            // Values: -5, -4, -3, -2, -1, 0, 1, 2, 3, 4
            // 25th: position = 0.25 * 9 = 2.25 → -2.75
            // 50th: position = 0.50 * 9 = 4.5 → -0.5
            // 75th: position = 0.75 * 9 = 6.75 → 1.75
            assertQuery("SELECT value, percentile_cont(value, ARRAY[0.25, 0.5, 0.75]) OVER () FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            value\tpercentile_cont
                            -5.0\t[-2.75,-0.5,1.75]
                            -4.0\t[-2.75,-0.5,1.75]
                            -3.0\t[-2.75,-0.5,1.75]
                            -2.0\t[-2.75,-0.5,1.75]
                            -1.0\t[-2.75,-0.5,1.75]
                            0.0\t[-2.75,-0.5,1.75]
                            1.0\t[-2.75,-0.5,1.75]
                            2.0\t[-2.75,-0.5,1.75]
                            3.0\t[-2.75,-0.5,1.75]
                            4.0\t[-2.75,-0.5,1.75]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContWithTwoPercentiles() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) value FROM long_sequence(10))");
            // Test with just two percentiles
            assertQuery("SELECT value, percentile_cont(value, ARRAY[0.25, 0.75]) OVER () FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            value\tpercentile_cont
                            1.0\t[3.25,7.75]
                            2.0\t[3.25,7.75]
                            3.0\t[3.25,7.75]
                            4.0\t[3.25,7.75]
                            5.0\t[3.25,7.75]
                            6.0\t[3.25,7.75]
                            7.0\t[3.25,7.75]
                            8.0\t[3.25,7.75]
                            9.0\t[3.25,7.75]
                            10.0\t[3.25,7.75]
                            """);
        });
    }

    @Test
    public void testMultiPercentileContWithVeryLargeArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) value FROM long_sequence(10))");
            // Test with 20 percentiles
            final String percentiles = "ARRAY[" +
                    "0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, " +
                    "0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0" +
                    "]";
            final String expected = """
                    p
                    [1.45,1.9,2.3499999999999996,2.8,3.25,3.6999999999999997,4.15,4.6,5.05,5.5,5.95,6.3999999999999995,6.8500000000000005,7.3,7.75,8.2,8.649999999999999,9.1,9.549999999999999,10.0]
                    """;
            assertQuery("SELECT percentile_cont(value, " + percentiles + ") p FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            // the window function computes over all rows; LIMIT 1 trims only the output
            assertQuery("SELECT percentile_cont(value, " + percentiles + ") OVER () p FROM test LIMIT 1")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testMultiplePercentilesAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x LONG)");
            execute("INSERT INTO test VALUES (null), (null), (null)");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            null
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesAllSameValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT 5.0 x FROM long_sequence(100))");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[5.0,5.0,5.0,5.0]\n");
        });
    }

    @Test
    public void testMultiplePercentilesAllZeros() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT 0.0 x FROM long_sequence(100))");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[0.0,0.0,0.0,0.0]\n");
        });
    }

    @Test
    public void testMultiplePercentilesDoubleValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            // For 100 values (indices 0-99):
            // 0.98: position = 0.98 * 99 = 97.02, interpolate between 98.0 and 99.0
            // 0.95: position = 0.95 * 99 = 94.05, interpolate between 95.0 and 96.0
            // 0.90: position = 0.90 * 99 = 89.1, interpolate between 90.0 and 91.0
            // 0.50: position = 0.50 * 99 = 49.5, interpolate between 50.0 and 51.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[98.02,95.05,90.10000000000001,50.5]\n");
        });
    }

    @Test
    public void testMultiplePercentilesEmptyArray() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_cont(x, ARRAY[]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[]\n");
        });
    }

    @Test
    public void testMultiplePercentilesEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            null
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesFloatValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS FLOAT) x FROM long_sequence(100))");
            // Same as double values test
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[98.02,95.05,90.10000000000001,50.5]\n");
        });
    }

    @Test
    public void testMultiplePercentilesIncludingEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            // 1.0 -> position = 99, returns 100.0
            // 0.98 -> position = 97.02, interpolates
            // 0.0 -> position = 0, returns 1.0
            // 0.50 -> position = 49.5, interpolates
            assertQuery("SELECT percentile_cont(x, ARRAY[1.0, 0.98, 0.0, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[100.0,98.02,1.0,50.5]\n");
        });
    }

    @Test
    public void testMultiplePercentilesLargeDataset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(10_000))");
            // For 10000 values (indices 0-9999):
            // 0.98: position = 0.98 * 9999 = 9799.02
            // 0.95: position = 0.95 * 9999 = 9499.05
            // 0.90: position = 0.90 * 9999 = 8999.1
            // 0.50: position = 0.50 * 9999 = 4999.5
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[9800.02,9500.05,9000.1,5000.5]\n");
        });
    }

    @Test
    public void testMultiplePercentilesOrdering() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (5.0), (1.0), (10.0), (3.0), (7.0)");
            // Sorted: 1, 3, 5, 7, 10
            // For 5 values (indices 0-4):
            // 0.98: position = 0.98 * 4 = 3.92, interpolate between 7.0 and 10.0 = 7.0 + 0.92*3 = 9.76
            // 0.95: position = 0.95 * 4 = 3.8, interpolate between 7.0 and 10.0 = 7.0 + 0.8*3 = 9.4
            // 0.90: position = 0.90 * 4 = 3.6, interpolate between 7.0 and 10.0 = 7.0 + 0.6*3 = 8.8
            // 0.50: position = 0.50 * 4 = 2.0, returns 5.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [9.76,9.399999999999999,8.8,5.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesSinglePercentile() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[50.5]\n");
        });
    }

    @Test
    public void testMultiplePercentilesSingleValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (42.0)");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [42.0,42.0,42.0,42.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesSomeNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (null), (null), (null)");
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [1.0,1.0,1.0,1.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesTwoValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (10.0), (20.0)");
            // Sorted: 10.0, 20.0
            // For 2 values (indices 0-1):
            // 0.98: position = 0.98 * 1 = 0.98, interpolate 10 + 0.98*10 = 19.8
            // 0.95: position = 0.95 * 1 = 0.95, interpolate 10 + 0.95*10 = 19.5
            // 0.90: position = 0.90 * 1 = 0.90, interpolate 10 + 0.90*10 = 19.0
            // 0.50: position = 0.50 * 1 = 0.50, interpolate 10 + 0.50*10 = 15.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [19.8,19.5,19.0,15.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesWithDuplicates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (1.0), (2.0), (2.0), (3.0), (3.0)");
            // Sorted: 1.0, 1.0, 2.0, 2.0, 3.0, 3.0
            // For 6 values (indices 0-5):
            // 0.98: position = 0.98 * 5 = 4.9, interpolate between 3.0 and 3.0 = 3.0
            // 0.95: position = 0.95 * 5 = 4.75, interpolate between 3.0 and 3.0 = 3.0
            // 0.90: position = 0.90 * 5 = 4.5, interpolate between 3.0 and 3.0 = 3.0
            // 0.50: position = 0.50 * 5 = 2.5, interpolate between 2.0 and 2.0 = 2.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [3.0,3.0,3.0,2.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (category SYMBOL, value DOUBLE)");
            execute("INSERT INTO test VALUES ('A', 1.0), ('A', 2.0), ('A', 3.0), ('B', 10.0), ('B', 20.0), ('B', 30.0)");
            // For each group with 3 values (indices 0-2):
            // 0.98: position = 0.98 * 2 = 1.96
            // 0.95: position = 0.95 * 2 = 1.9
            // 0.90: position = 0.90 * 2 = 1.8
            // 0.50: position = 0.50 * 2 = 1.0
            // Group A: interpolate between 2.0 and 3.0
            // Group B: interpolate between 20.0 and 30.0
            assertQuery("SELECT category, percentile_cont(value, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_cont
                            A\t[2.96,2.9,2.8,2.0]
                            B\t[29.6,29.0,28.0,20.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesWithKnownData() throws Exception {
        assertMemoryLeak(() -> {
            execute(txDdl);
            execute(txDml);
            // For 50 values (indices 0-49):
            // 0.98: position = 48.02, interpolate between indices 48 and 49
            // 0.95: position = 46.55, interpolate between indices 46 and 47
            // 0.90: position = 44.10, interpolate between indices 44 and 45
            // 0.50: position = 24.50, interpolate between indices 24 and 25
            assertQuery("SELECT percentile_cont(value, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM tx_traffic")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [415.8181599999982,268.20624999999984,225.85070000000002,64.8365]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesWithNegativeValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (-1.0), (5.0), (-5.0), (10.0), (-10.0)");
            // Sorted: -10.0, -5.0, -1.0, 1.0, 5.0, 10.0
            // For 6 values (indices 0-5):
            // 0.98: position = 0.98 * 5 = 4.9, interpolate between 5.0 and 10.0 = 5 + 0.9*5 = 9.5
            // 0.95: position = 0.95 * 5 = 4.75, interpolate between 5.0 and 10.0 = 5 + 0.75*5 = 8.75
            // 0.90: position = 0.90 * 5 = 4.5, interpolate between 5.0 and 10.0 = 5 + 0.5*5 = 7.5
            // 0.50: position = 0.50 * 5 = 2.5, interpolate between -1.0 and 1.0 = -1 + 0.5*2 = 0.0
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_cont
                            [9.500000000000002,8.75,7.5,0.0]
                            """);
        });
    }

    @Test
    public void testMultiplePercentilesWithPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(1000))");
            // For 1000 values (indices 0-999):
            // 0.98: position = 0.98 * 999 = 979.02
            // 0.95: position = 0.95 * 999 = 949.05
            // 0.90: position = 0.90 * 999 = 899.1
            // 0.50: position = 0.50 * 999 = 499.5
            assertQuery("SELECT percentile_cont(x, ARRAY[0.98, 0.95, 0.90, 0.50]) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_cont\n[980.02,950.05,900.1,500.5]\n");
        });
    }

    @Test
    public void testNonConstantPercentile() throws Exception {
        // getArray() evaluates the percentiles against the GROUP BY output record, which holds
        // no input columns, so percentiles that vary per row have no meaningful value
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE, arr DOUBLE[])");
            assertQuery("SELECT percentile_cont(x, arr) FROM test")
                    .noLeakCheck()
                    .fails(26, "percentile must be a constant or runtime constant");
            assertQuery("SELECT percentile_cont(x, ARRAY[x / 100]) FROM test")
                    .noLeakCheck()
                    .fails(31, "percentile must be a constant or runtime constant");
            assertQuery("SELECT quantile_cont(x, arr) FROM test")
                    .noLeakCheck()
                    .fails(24, "percentile must be a constant or runtime constant");
        });
    }

    @Test
    public void testParallelGroupBy() throws Exception {
        // Small page frames spread the rows over 40 frames and only every tenth frame holds values,
        // so the workers regularly hand merge() an empty partial result on either side.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            final WorkerPool pool = new TestWorkerPool(4, workerPoolMode);
            final String batchGroupOp = workerPoolMode == WorkerPoolMode.FIBER_HOST ? "Partial Group By" : "Group By";
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("""
                        CREATE TABLE tab AS (
                            SELECT CASE WHEN ((x - 1) / 100) % 10 = 0 THEN x::DOUBLE END v, (x % 4)::INT k
                            FROM long_sequence(4_000)
                        )""", sqlExecutionContext);
                assertQuery("SELECT percentile_cont(v, ARRAY[0.25, 0.5, 0.75]) p FROM tab")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4")
                        .withBatchPlanContaining(batchGroupOp, "values: [percentile_cont(v, array(0.25, 0.5, 0.75)) AS p]")
                        .returns("""
                                p
                                [775.75,1550.5,2325.25]
                                """);
                assertQuery("SELECT k, percentile_cont(v, ARRAY[0.25, 0.5, 0.75]) p FROM tab ORDER BY k")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4")
                        .withBatchPlanContaining(batchGroupOp, "keys: [k]", "values: [percentile_cont(v, array(0.25, 0.5, 0.75)) AS p]")
                        .returns("""
                                k\tp
                                0\t[778.0,1552.0,2326.0]
                                1\t[775.0,1549.0,2323.0]
                                2\t[776.0,1550.0,2324.0]
                                3\t[777.0,1551.0,2325.0]
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testParallelGroupByPercentileFromSubquery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            final WorkerPool pool = new TestWorkerPool(4, workerPoolMode);
            final String batchGroupOp = workerPoolMode == WorkerPoolMode.FIBER_HOST ? "Partial Group By" : "Group By";
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("CREATE TABLE t AS (SELECT x lx, x::DOUBLE dx, (x % 4)::INT s FROM long_sequence(4_000))", sqlExecutionContext);
                engine.execute("CREATE TABLE t2 (k INT, y INT)", sqlExecutionContext);
                engine.execute("INSERT INTO t2 VALUES (1, 300), (2, 100)", sqlExecutionContext);
                assertQuery("SELECT s, percentile_cont(dx, ARRAY[CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 0.9 ELSE 0.1 END, 0.5]) p FROM t GROUP BY s ORDER BY s")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4", "Frame forward scan on: t2 [state-shared],0.9,0.1")
                        .withBatchPlanContaining(batchGroupOp, "Subquery #1", "percentile_cont(dx, array(case((subquery #1), 0.9, 0.1), 0.5)) AS p")
                        .returns("""
                                s\tp
                                0\t[3600.4,2002.0]
                                1\t[3597.4,1999.0]
                                2\t[3598.4,2000.0]
                                3\t[3599.4,2001.0]
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE AS val, timestamp_sequence('2024-01-01T00:00:00', 3600000000L) ts FROM long_sequence(5)) TIMESTAMP(ts)");
            assertQuery("SELECT ts, percentile_cont(val, ARRAY[0.5]) FROM test SAMPLE BY 1h")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tpercentile_cont\n" +
                            "2024-01-01T00:00:00.000000Z\t[1.0]\n" +
                            "2024-01-01T01:00:00.000000Z\t[2.0]\n" +
                            "2024-01-01T02:00:00.000000Z\t[3.0]\n" +
                            "2024-01-01T03:00:00.000000Z\t[4.0]\n" +
                            "2024-01-01T04:00:00.000000Z\t[5.0]\n");
        });
    }

}
