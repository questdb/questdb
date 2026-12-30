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

package io.questdb.test.griffin.engine.window;

import io.questdb.PropertyKey;
import io.questdb.griffin.engine.functions.window.EmaDoubleWindowFunctionFactory;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.tools.TestUtils.generateRandom;

public class EmaWindowFunctionTest extends AbstractCairoTest {
    private final boolean isCacheLightWindowEnabled;
    private final TestTimestampType timestampType;

    public EmaWindowFunctionTest() {
        Rnd rnd = generateRandom(LOG);
        this.timestampType = TestUtils.getTimestampType(rnd);
        this.isCacheLightWindowEnabled = rnd.nextBoolean();
    }

    @Override
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, Boolean.toString(this.isCacheLightWindowEnabled));
        super.setUp();
    }

    @Test
    public void testEmaAlphaBoundary() throws Exception {
        // Test avg() with alpha=1.0 (should just return current value)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x from long_sequence(5)");

            // alpha=1 means EMA = 1*current + 0*previous = current
            assertQuery("select ts, val, avg(val, 'alpha', 1.0) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t2.0
                            1970-01-01T00:00:00.000003Z\t3.0\t3.0
                            1970-01-01T00:00:00.000004Z\t4.0\t4.0
                            1970-01-01T00:00:00.000005Z\t5.0\t5.0
                            """));
        });
    }

    @Test
    public void testEmaAlphaMode() throws Exception {
        // Test avg() with alpha mode (direct smoothing factor)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x from long_sequence(5)");

            // EMA with alpha=0.5:
            // row 1: ema = 1
            // row 2: ema = 0.5 * 2 + 0.5 * 1 = 1.5
            // row 3: ema = 0.5 * 3 + 0.5 * 1.5 = 2.25
            // row 4: ema = 0.5 * 4 + 0.5 * 2.25 = 3.125
            // row 5: ema = 0.5 * 5 + 0.5 * 3.125 = 4.0625
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t1.5
                            1970-01-01T00:00:00.000003Z\t3.0\t2.25
                            1970-01-01T00:00:00.000004Z\t4.0\t3.125
                            1970-01-01T00:00:00.000005Z\t5.0\t4.0625
                            """));
        });
    }

    @Test
    public void testEmaAlphaModeWithPartition() throws Exception {
        // Test avg() with alpha mode and partition by
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x%2, x from long_sequence(6)");

            // i=0: values 2,4,6 at ts 2,4,6
            //   row 1 (val=2): ema = 2
            //   row 2 (val=4): ema = 0.5 * 4 + 0.5 * 2 = 3
            //   row 3 (val=6): ema = 0.5 * 6 + 0.5 * 3 = 4.5
            // i=1: values 1,3,5 at ts 1,3,5
            //   row 1 (val=1): ema = 1
            //   row 2 (val=3): ema = 0.5 * 3 + 0.5 * 1 = 2
            //   row 3 (val=5): ema = 0.5 * 5 + 0.5 * 2 = 3.5
            assertQuery("select ts, i, val, avg(val, 'alpha', 0.5) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t0\t2.0\t2.0
                            1970-01-01T00:00:00.000003Z\t1\t3.0\t2.0
                            1970-01-01T00:00:00.000004Z\t0\t4.0\t3.0
                            1970-01-01T00:00:00.000005Z\t1\t5.0\t3.5
                            1970-01-01T00:00:00.000006Z\t0\t6.0\t4.5
                            """));
        });
    }

    @Test
    public void testEmaCachedWindowAllPass1Variants() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, sort_key long, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values " +
                    "('1970-01-01T00:00:01.000000Z'::timestamp, 1, 0, 10.0), " +
                    "('1970-01-01T00:00:02.000000Z'::timestamp, 2, 1, 100.0), " +
                    "('1970-01-01T00:00:03.000000Z'::timestamp, 3, 0, 20.0), " +
                    "('1970-01-01T00:00:04.000000Z'::timestamp, 4, 1, 200.0)");

            assertQuery("select ts, sort_key, i, val, " +
                    "avg(val, 'period', 3) over (order by sort_key) ema_period, " +
                    "avg(val, 'period', 3) over (partition by i order by sort_key) ema_period_part, " +
                    "avg(val, 'second', 1) over (order by sort_key) ema_second, " +
                    "avg(val, 'second', 1) over (partition by i order by sort_key) ema_second_part " +
                    "from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tsort_key\ti\tval\tema_period\tema_period_part\tema_second\tema_second_part
                            1970-01-01T00:00:01.000000Z\t1\t0\t10.0\t10.0\t10.0\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t2\t1\t100.0\t55.0\t100.0\t66.89085029457019\t100.0
                            1970-01-01T00:00:03.000000Z\t3\t0\t20.0\t37.5\t15.0\t37.25017980242024\t18.646647167633873
                            1970-01-01T00:00:04.000000Z\t4\t1\t200.0\t118.75\t150.0\t140.12768709496163\t186.46647167633873
                            """));
        });
    }

    @Test
    public void testEmaCachedWindowWithNulls() throws Exception {
        // Forces cached execution via order-by-non-timestamp column and exercises NULL handling
        // through pass1() for both EmaOverPartitionFunction and EmaOverUnboundedRowsFrameFunction.
        // NULL values must keep the previous EMA; a partition that starts with NULL (lowest sort_key
        // in the partition is NULL) must produce NULL until the first finite value.
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, sort_key long, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values " +
                    "('1970-01-01T00:00:01.000000Z'::timestamp, 3, 0, 30.0), " +
                    "('1970-01-01T00:00:02.000000Z'::timestamp, 2, 1, 10.0), " +
                    "('1970-01-01T00:00:03.000000Z'::timestamp, 5, 0, NULL), " +
                    "('1970-01-01T00:00:04.000000Z'::timestamp, 1, 1, NULL), " +
                    "('1970-01-01T00:00:05.000000Z'::timestamp, 4, 0, 100.0)");

            // sort_key order, alpha = 2/(period+1) = 0.5:
            //   no-partition stream: (sk=1,NULL) (sk=2,10) (sk=3,30) (sk=4,100) (sk=5,NULL)
            //     -> NULL, 10, 20, 60, 60
            //   partition i=1: (sk=1,NULL) (sk=2,10) -> NULL (first row NULL), 10 (first valid)
            //   partition i=0: (sk=3,30)  (sk=4,100) (sk=5,NULL) -> 30, 65, 65
            assertQuery("select ts, sort_key, i, val, " +
                    "avg(val, 'period', 3) over (order by sort_key) ema_no_part, " +
                    "avg(val, 'period', 3) over (partition by i order by sort_key) ema_part " +
                    "from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tsort_key\ti\tval\tema_no_part\tema_part
                            1970-01-01T00:00:01.000000Z\t3\t0\t30.0\t20.0\t30.0
                            1970-01-01T00:00:02.000000Z\t2\t1\t10.0\t10.0\t10.0
                            1970-01-01T00:00:03.000000Z\t5\t0\tnull\t60.0\t65.0
                            1970-01-01T00:00:04.000000Z\t1\t1\tnull\tnull\tnull
                            1970-01-01T00:00:05.000000Z\t4\t0\t100.0\t60.0\t65.0
                            """));
        });
    }

    @Test
    public void testEmaEmptyTable() throws Exception {
        // Test avg() with empty table
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());

            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            """));
        });
    }

    @Test
    public void testEmaExceptionAlphaMustBeBetween0And1() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 1.5) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(34, "alpha must be between 0 (exclusive) and 1 (inclusive)");
    }

    @Test
    public void testEmaExceptionFramingNotSupported() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts rows between 1 preceding and current row) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(16, "avg() does not support framing; remove ROWS/RANGE clause");
    }

    @Test
    public void testEmaExceptionInfinityParameterValue() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 1.0/0.0) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(37, "parameter value must be a positive number");
    }

    @Test
    public void testEmaExceptionInvalidKind() throws Exception {
        assertQuery("select ts, val, avg(val, 'invalid', 0.5) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(25, "invalid kind parameter: expected 'alpha', 'period', or a time unit (second, minute, hour, day, week)");
    }

    @Test
    public void testEmaExceptionKindCannotBeNull() throws Exception {
        assertQuery("select ts, val, avg(val, cast(null as string), 0.5) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(25, "kind parameter cannot be null");
    }

    @Test
    public void testEmaExceptionKindMustBeConstant() throws Exception {
        assertQuery("select ts, kind, val, avg(val, kind, 0.5) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", kind string, val double) timestamp(ts)")
                .fails(31, "kind parameter must be a constant");
    }

    @Test
    public void testEmaExceptionNaNParameterValue() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 0.0/0.0) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(37, "parameter value must be a positive number");
    }

    @Test
    public void testEmaExceptionNegativeParameterValue() throws Exception {
        assertQuery("select ts, val, avg(val, 'period', -1) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(35, "parameter value must be a positive number");
    }

    @Test
    public void testEmaExceptionOrderByRequired() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 0.5) over () from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(16, "avg() requires ORDER BY");
    }

    @Test
    public void testEmaExceptionParameterMustBeConstant() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', val) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(34, "parameter value must be a constant");
    }

    @Test
    public void testEmaExceptionTauTooSmall() throws Exception {
        // When value < 1, casting to long produces 0, which would make tau = 0
        assertQuery("select ts, val, avg(val, 'microsecond', 0.5) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(25, "time constant must be at least 1 unit in native timestamp precision");
    }

    @Test
    public void testEmaExceptionZeroParameterValue() throws Exception {
        assertQuery("select ts, val, avg(val, 'alpha', 0) over (order by ts) from tab")
                .ddl("create table tab (ts " + timestampType.getTypeName() + ", val double) timestamp(ts)")
                .fails(34, "parameter value must be a positive number");
    }

    @Test
    public void testEmaExplainPlan() throws Exception {
        // Test that explain shows correct plan for avg() EMA function
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());

            // Non-partitioned alpha mode
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, val, avg]
                              1 - functions: [avg(val, 'alpha', 0.5)]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Window
                              functions: [avg(val, 'alpha', 0.5) over (rows between unbounded preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);

            // Partitioned period mode
            assertQuery("select ts, i, val, avg(val, 'period', 10) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, i, val, avg]
                              1 - functions: [avg(val, 'period', 10)]
                                  partition by: [i]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Window
                              functions: [avg(val, 'period', 10.0) over (partition by [i] rows between unbounded preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);

            // Non-partitioned time-weighted mode
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, val, avg]
                              1 - functions: [avg(val, 'second', 1)]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Window
                              functions: [avg(val, 'second', 1.0) over (rows between unbounded preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);

            // Partitioned time-weighted mode
            assertQuery("select ts, i, val, avg(val, 'minute', 5) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, i, val, avg]
                              1 - functions: [avg(val, 'minute', 5)]
                                  partition by: [i]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Window
                              functions: [avg(val, 'minute', 5.0) over (partition by [i] rows between unbounded preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """);
        });
    }

    @Test
    public void testEmaFactoryIsWindow() {
        // Test that EmaDoubleWindowFunctionFactory is recognized as a window function
        EmaDoubleWindowFunctionFactory factory = new EmaDoubleWindowFunctionFactory();
        Assert.assertTrue(factory.isWindow());
    }

    @Test
    public void testEmaLargeDataset() throws Exception {
        // Test avg() with large dataset to verify memory handling
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            // Create 1000 rows across 10 partitions
            execute("insert into tab select x::timestamp, x%10, x::double from long_sequence(1000)");

            // Just verify it runs without error and returns expected row count
            assertQuery("select count(*) from (select ts, i, val, avg(val, 'alpha', 0.1) over (partition by i order by ts) from tab)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1000\n");
        });
    }

    @Test
    public void testEmaMultiplePartitionsWithNulls() throws Exception {
        // Test avg() with multiple partitions having various NULL patterns
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values (1::timestamp, 1, 10.0)");
            execute("insert into tab values (2::timestamp, 2, NULL)");
            execute("insert into tab values (3::timestamp, 1, NULL)");
            execute("insert into tab values (4::timestamp, 2, 20.0)");
            execute("insert into tab values (5::timestamp, 1, 30.0)");
            execute("insert into tab values (6::timestamp, 2, NULL)");

            // Partition 1: 10, NULL, 30 -> ema: 10, 10, 0.5*30+0.5*10=20
            // Partition 2: NULL, 20, NULL -> ema: NaN, 20, 20
            assertQuery("select ts, i, val, avg(val, 'alpha', 0.5) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1\t10.0\t10.0
                            1970-01-01T00:00:00.000002Z\t2\tnull\tnull
                            1970-01-01T00:00:00.000003Z\t1\tnull\t10.0
                            1970-01-01T00:00:00.000004Z\t2\t20.0\t20.0
                            1970-01-01T00:00:00.000005Z\t1\t30.0\t20.0
                            1970-01-01T00:00:00.000006Z\t2\tnull\t20.0
                            """));
        });
    }

    @Test
    public void testEmaNullHandling() throws Exception {
        // Test that avg handles NULL values correctly (should skip nulls and keep previous ema)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values (1::timestamp, 10.0)");
            execute("insert into tab values (2::timestamp, NULL)");
            execute("insert into tab values (3::timestamp, 20.0)");
            execute("insert into tab values (4::timestamp, NULL)");
            execute("insert into tab values (5::timestamp, 30.0)");

            // EMA with alpha=0.5:
            // row 1 (val=10): ema = 10
            // row 2 (val=NULL): ema = 10 (keep previous)
            // row 3 (val=20): ema = 0.5 * 20 + 0.5 * 10 = 15
            // row 4 (val=NULL): ema = 15 (keep previous)
            // row 5 (val=30): ema = 0.5 * 30 + 0.5 * 15 = 22.5
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t10.0\t10.0
                            1970-01-01T00:00:00.000002Z\tnull\t10.0
                            1970-01-01T00:00:00.000003Z\t20.0\t15.0
                            1970-01-01T00:00:00.000004Z\tnull\t15.0
                            1970-01-01T00:00:00.000005Z\t30.0\t22.5
                            """));
        });
    }

    @Test
    public void testEmaPartitionAllNulls() throws Exception {
        // Test avg() with partition where all values are NULL
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values (1::timestamp, 1, NULL)");
            execute("insert into tab values (2::timestamp, 1, NULL)");
            execute("insert into tab values (3::timestamp, 2, 10.0)");

            // Partition 1 has all NULLs -> EMA should be NaN
            // Partition 2 has a value -> EMA should be 10
            assertQuery("select ts, i, val, avg(val, 'alpha', 0.5) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1\tnull\tnull
                            1970-01-01T00:00:00.000002Z\t1\tnull\tnull
                            1970-01-01T00:00:00.000003Z\t2\t10.0\t10.0
                            """));
        });
    }

    @Test
    public void testEmaPartitionFirstRowNull() throws Exception {
        // Test avg() with partition where first row is NULL
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values (1::timestamp, 1, NULL)");
            execute("insert into tab values (2::timestamp, 1, 10.0)");
            execute("insert into tab values (3::timestamp, 1, 20.0)");

            // Partition 1: NULL, 10, 20
            // Row 1: val=NULL -> ema=NaN
            // Row 2: val=10, first valid -> ema=10
            // Row 3: val=20, alpha=0.5 -> ema = 0.5*20 + 0.5*10 = 15
            assertQuery("select ts, i, val, avg(val, 'alpha', 0.5) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1\tnull\tnull
                            1970-01-01T00:00:00.000002Z\t1\t10.0\t10.0
                            1970-01-01T00:00:00.000003Z\t1\t20.0\t15.0
                            """));
        });
    }

    @Test
    public void testEmaPeriodCachedWindowPartitionedReorderedReplay() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, sort_key long, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values " +
                    "(1::timestamp, 2, 0, 10.0), " +
                    "(2::timestamp, 2, 1, 100.0), " +
                    "(3::timestamp, 1, 0, 20.0), " +
                    "(4::timestamp, 3, 1, 300.0), " +
                    "(5::timestamp, 3, 0, 30.0), " +
                    "(6::timestamp, 1, 1, 200.0)");

            assertQuery("select ts, sort_key, i, val, avg(val, 'period', 3) over (partition by i order by sort_key) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tsort_key\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t2\t0\t10.0\t15.0
                            1970-01-01T00:00:00.000002Z\t2\t1\t100.0\t150.0
                            1970-01-01T00:00:00.000003Z\t1\t0\t20.0\t20.0
                            1970-01-01T00:00:00.000004Z\t3\t1\t300.0\t225.0
                            1970-01-01T00:00:00.000005Z\t3\t0\t30.0\t22.5
                            1970-01-01T00:00:00.000006Z\t1\t1\t200.0\t200.0
                            """));
        });
    }

    @Test
    public void testEmaPeriodMode() throws Exception {
        // Test avg() with period mode (N-period EMA where alpha = 2 / (N + 1))
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x from long_sequence(5)");

            // EMA with period=3 means alpha = 2/(3+1) = 0.5 (same as alpha=0.5 test)
            assertQuery("select ts, val, avg(val, 'period', 3) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t1.5
                            1970-01-01T00:00:00.000003Z\t3.0\t2.25
                            1970-01-01T00:00:00.000004Z\t4.0\t3.125
                            1970-01-01T00:00:00.000005Z\t5.0\t4.0625
                            """));
        });
    }

    @Test
    public void testEmaPeriodModeWithPartition() throws Exception {
        // Test avg() with period mode and partition by
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x%2, x from long_sequence(6)");

            // period=3 means alpha = 0.5 (same as alpha mode partition test)
            assertQuery("select ts, i, val, avg(val, 'period', 3) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t0\t2.0\t2.0
                            1970-01-01T00:00:00.000003Z\t1\t3.0\t2.0
                            1970-01-01T00:00:00.000004Z\t0\t4.0\t3.0
                            1970-01-01T00:00:00.000005Z\t1\t5.0\t3.5
                            1970-01-01T00:00:00.000006Z\t0\t6.0\t4.5
                            """));
        });
    }

    @Test
    public void testEmaPeriodOne() throws Exception {
        // Test avg() with period=1 (alpha = 2/(1+1) = 1.0)
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x from long_sequence(5)");

            // period=1 -> alpha=1 -> EMA equals current value
            assertQuery("select ts, val, avg(val, 'period', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t2.0
                            1970-01-01T00:00:00.000003Z\t3.0\t3.0
                            1970-01-01T00:00:00.000004Z\t4.0\t4.0
                            1970-01-01T00:00:00.000005Z\t5.0\t5.0
                            """));
        });
    }

    @Test
    public void testEmaResetBetweenQueries() throws Exception {
        // Test that EMA state resets properly between queries
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab select x::timestamp, x from long_sequence(3)");

            // First query
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t1.5
                            1970-01-01T00:00:00.000003Z\t3.0\t2.25
                            """));

            // Second query should produce same results (state was reset)
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t1.0\t1.0
                            1970-01-01T00:00:00.000002Z\t2.0\t1.5
                            1970-01-01T00:00:00.000003Z\t3.0\t2.25
                            """));
        });
    }

    @Test
    public void testEmaSameTimestamps() throws Exception {
        // Test time-weighted avg() with identical timestamps (dt=0 -> alpha=1)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 20.0)");
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 30.0)");

            // All same timestamps -> dt=0 -> alpha=1 -> EMA just equals current value
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:01.000000Z\t10.0\t10.0
                            1970-01-01T00:00:01.000000Z\t20.0\t20.0
                            1970-01-01T00:00:01.000000Z\t30.0\t30.0
                            """));
        });
    }

    @Test
    public void testEmaSingleRow() throws Exception {
        // Test avg() with single row
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values (1::timestamp, 42.0)");

            // Single row -> EMA equals the value itself
            assertQuery("select ts, val, avg(val, 'alpha', 0.5) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:00.000001Z\t42.0\t42.0
                            """));
        });
    }

    @Test
    public void testEmaTimeUnitDay() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-02T00:00:00.000000Z'::timestamp, 20.0)");

            // tau = 1 day, dt = 1 day, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-02T00:00:00.000000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'day', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'days', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'DAY', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Days', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitHour() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T01:00:00.000000Z'::timestamp, 20.0)");

            // tau = 1 hour, dt = 1 hour, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-01T01:00:00.000000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'hour', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'hours', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'HOUR', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Hours', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitMicrosecond() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:00.000001Z'::timestamp, 20.0)");

            // tau = 1 microsecond, dt = 1 microsecond, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-01T00:00:00.000001Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'microsecond', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'microseconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'MICROSECOND', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Microseconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitMillisecond() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:00.001Z'::timestamp, 20.0)");

            // tau = 1 millisecond, dt = 1 millisecond, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-01T00:00:00.001000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'millisecond', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'milliseconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'MILLISECOND', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Milliseconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitMinute() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:01:00.000000Z'::timestamp, 20.0)");

            // tau = 1 minute, dt = 1 minute, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-01T00:01:00.000000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'minute', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'minutes', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'MINUTE', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Minutes', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitSecond() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 20.0)");

            // tau = 1 second, dt = 1 second, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-01T00:00:01.000000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'seconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'SECOND', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Seconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnitWeek() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:00.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-08T00:00:00.000000Z'::timestamp, 20.0)");

            // tau = 1 week, dt = 1 week, so alpha = 1 - exp(-1) ≈ 0.6321
            String expected = replaceTimestampSuffix("""
                    ts\tval\tavg
                    1970-01-01T00:00:00.000000Z\t10.0\t10.0
                    1970-01-08T00:00:00.000000Z\t20.0\t16.321205588285576
                    """);
            assertQuery("select ts, val, avg(val, 'week', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'weeks', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'WEEK', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select ts, val, avg(val, 'Weeks', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testEmaTimeUnits() throws Exception {
        // Test that different time unit spellings work (singular and plural)
        // Note: testEmaTimeWeightedMode already tests the actual time-weighted computation with seconds
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            // Create rows 1 second apart (same as testEmaTimeWeightedMode)
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, 20.0)");

            // tau = 1 second, dt = 1 second, so alpha = 1 - exp(-1) ≈ 0.6321
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:01.000000Z\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t20.0\t16.321205588285576
                            """));

            // Also test plural form
            assertQuery("select ts, val, avg(val, 'seconds', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:01.000000Z\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t20.0\t16.321205588285576
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedMode() throws Exception {
        // Test avg() with time-weighted mode
        // alpha = 1 - exp(-dt / tau) where tau = 1 second
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            // Create rows 1 second apart
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, 20.0)");
            execute("insert into tab values ('1970-01-01T00:00:03.000000Z'::timestamp, 30.0)");

            // tau = 1 second, dt = 1 second, so alpha = 1 - exp(-1) ≈ 0.6321
            // row 1: ema = 10
            // row 2: alpha = 1 - exp(-1) ≈ 0.6321; ema = 0.6321 * 20 + 0.3679 * 10 ≈ 16.321
            // row 3: alpha = 1 - exp(-1) ≈ 0.6321; ema = 0.6321 * 30 + 0.3679 * 16.321 ≈ 24.967
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:01.000000Z\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t20.0\t16.321205588285576
                            1970-01-01T00:00:03.000000Z\t30.0\t24.967852755919452
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedModeWithPartition() throws Exception {
        // Test avg() with time-weighted mode and partition by
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            // Create rows for two partitions, 1 second apart within each partition
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 0, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, 1, 100.0)");
            execute("insert into tab values ('1970-01-01T00:00:03.000000Z'::timestamp, 0, 20.0)");
            execute("insert into tab values ('1970-01-01T00:00:04.000000Z'::timestamp, 1, 200.0)");

            // i=0: ts=1s val=10, ts=3s val=20 (dt=2s)
            //   row 1: ema = 10
            //   row 2: alpha = 1 - exp(-2) ≈ 0.8647; ema = 0.8647 * 20 + 0.1353 * 10 ≈ 18.647
            // i=1: ts=2s val=100, ts=4s val=200 (dt=2s)
            //   row 1: ema = 100
            //   row 2: alpha = 1 - exp(-2) ≈ 0.8647; ema = 0.8647 * 200 + 0.1353 * 100 ≈ 186.47
            assertQuery("select ts, i, val, avg(val, 'second', 1) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:01.000000Z\t0\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t1\t100.0\t100.0
                            1970-01-01T00:00:03.000000Z\t0\t20.0\t18.646647167633873
                            1970-01-01T00:00:04.000000Z\t1\t200.0\t186.46647167633873
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedNoPartitionNullKeepsPrevious() throws Exception {
        // Test time-weighted avg() without partition where NULL keeps previous EMA (L586)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, NULL)");
            execute("insert into tab values ('1970-01-01T00:00:03.000000Z'::timestamp, 20.0)");

            // Row 1: val=10 -> ema=10
            // Row 2: val=NULL -> ema=10 (keeps previous, L586 updates timestamp)
            // Row 3: val=20, dt=1s (from t=2s to t=3s), alpha=1-exp(-1)≈0.6321 -> ema≈16.32
            assertQuery("select ts, val, avg(val, 'second', 1) over (order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\tval\tavg
                            1970-01-01T00:00:01.000000Z\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\tnull\t10.0
                            1970-01-01T00:00:03.000000Z\t20.0\t16.321205588285576
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedPartitionFirstRowNull() throws Exception {
        // Test time-weighted avg() with partition where first row is NULL (L391-394)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 1, NULL)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, 1, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:03.000000Z'::timestamp, 1, 20.0)");

            // Partition 1: NULL at t=1s, 10 at t=2s, 20 at t=3s
            // Row 1: val=NULL -> ema=NaN (L391-394)
            // Row 2: val=10, first valid value (L417) -> ema=10
            // Row 3: val=20, dt=1s, alpha=1-exp(-1)≈0.6321 -> ema≈16.32
            assertQuery("select ts, i, val, avg(val, 'second', 1) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:01.000000Z\t1\tnull\tnull
                            1970-01-01T00:00:02.000000Z\t1\t10.0\t10.0
                            1970-01-01T00:00:03.000000Z\t1\t20.0\t16.321205588285576
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedPartitionLargeDataset() throws Exception {
        // Test time-weighted avg() with partition on larger dataset to ensure pass1 coverage (L448-449)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            // Create 100 rows across 5 partitions, 1 second apart
            execute("insert into tab select " +
                    "dateadd('s', x::int, '1970-01-01T00:00:00.000000Z'::timestamp), " +
                    "x % 5, " +
                    "x::double " +
                    "from long_sequence(100)");

            // Verify it runs and returns expected row count
            assertQuery("select count(*) from (select ts, i, val, avg(val, 'second', 1) over (partition by i order by ts) from tab)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n100\n");
        });
    }

    @Test
    public void testEmaTimeWeightedPartitionNullKeepsPrevious() throws Exception {
        // Test time-weighted avg() with partition where NULL keeps previous EMA (L425-426)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 1, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:02.000000Z'::timestamp, 1, NULL)");
            execute("insert into tab values ('1970-01-01T00:00:03.000000Z'::timestamp, 1, 20.0)");

            // Partition 1: 10 at t=1s, NULL at t=2s, 20 at t=3s
            // Row 1: val=10 -> ema=10
            // Row 2: val=NULL -> ema=10 (keeps previous, L425-426)
            // Row 3: val=20, dt=1s (from t=2s to t=3s), alpha=1-exp(-1)≈0.6321 -> ema≈16.32
            assertQuery("select ts, i, val, avg(val, 'second', 1) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:01.000000Z\t1\t10.0\t10.0
                            1970-01-01T00:00:02.000000Z\t1\tnull\t10.0
                            1970-01-01T00:00:03.000000Z\t1\t20.0\t16.321205588285576
                            """));
        });
    }

    @Test
    public void testEmaTimeWeightedPartitionSameTimestamp() throws Exception {
        // Test time-weighted avg() with partition where timestamps are identical (dt=0 -> alpha=1) (L409)
        // Using timestamp strings so test works with both MICRO and NANO precision
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("create table tab (ts #TIMESTAMP, i long, val double) timestamp(ts)", timestampType.getTypeName());
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 1, 10.0)");
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 1, 20.0)");
            execute("insert into tab values ('1970-01-01T00:00:01.000000Z'::timestamp, 1, 30.0)");

            // All same timestamps in partition -> dt=0 -> alpha=1 -> EMA equals current value (L409)
            assertQuery("select ts, i, val, avg(val, 'second', 1) over (partition by i order by ts) from tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(replaceTimestampSuffix("""
                            ts\ti\tval\tavg
                            1970-01-01T00:00:01.000000Z\t1\t10.0\t10.0
                            1970-01-01T00:00:01.000000Z\t1\t20.0\t20.0
                            1970-01-01T00:00:01.000000Z\t1\t30.0\t30.0
                            """));
        });
    }

    private String replaceTimestampSuffix(String expected) {
        return timestampType == TestTimestampType.NANO ? expected.replace("Z\t", "000Z\t").replace("Z\n", "000Z\n") : expected;
    }
}
