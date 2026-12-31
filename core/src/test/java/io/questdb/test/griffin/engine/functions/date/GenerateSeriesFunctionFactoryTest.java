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

package io.questdb.test.griffin.engine.functions.date;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.date.GenerateSeriesLongRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.datetime.nanotime.StationaryNanosClock;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.BaseFunctionFactoryTest;
import io.questdb.test.tools.StationaryMicrosClock;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class GenerateSeriesFunctionFactoryTest extends BaseFunctionFactoryTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        testMicrosClock = StationaryMicrosClock.INSTANCE;
        testNanoClock = StationaryNanosClock.INSTANCE;
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testPartialArgumentInitializationCanBeRetried() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException initFailure = new IllegalStateException("bound argument init");
            final RuntimeException closeFailure = new IllegalStateException("bound argument release");
            class Bound extends LongFunction {
                int closes;
                boolean failClose;
                boolean failInit;
                int opens;

                @Override
                public void cursorClosed() {
                    closes++;
                    if (failClose) {
                        throw closeFailure;
                    }
                }

                @Override
                public long getLong(Record record) {
                    return 1;
                }

                @Override
                public void init(SymbolTableSource symbols, SqlExecutionContext context) {
                    opens++;
                    if (failInit) {
                        throw initFailure;
                    }
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }

            final Bound start = new Bound();
            final Bound end = new Bound();
            final Bound step = new Bound();
            start.failClose = true;
            end.failInit = true;
            try (var factory = new GenerateSeriesLongRecordCursorFactory(start, end, step, IntList.createWithValues(0, 1, 2))) {
                Assert.assertSame(initFailure, Assert.assertThrows(RuntimeException.class, () -> factory.getCursor(sqlExecutionContext)));
                Assert.assertArrayEquals(new Throwable[]{closeFailure}, initFailure.getSuppressed());
                Assert.assertEquals(1, start.closes);
                Assert.assertEquals(1, end.closes);
                Assert.assertEquals(0, step.opens);
                Assert.assertEquals(0, step.closes);
                start.failClose = false;
                end.failInit = false;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(2, start.closes);
                Assert.assertEquals(2, end.closes);
                Assert.assertEquals(1, step.closes);
            }
        });
    }

    @Test
    public void testDivideByZero() throws Exception {
        assertQuery("generate_series(-5, 5, 0);")
                .fails(23, "step cannot be zero");
        assertQuery("generate_series(-5.0, 5.0, 0.0);")
                .fails(27, "step cannot be zero");
        assertQuery("generate_series((-5)::timestamp, (5)::timestamp, 0);")
                .fails(49, "step cannot be zero");
        assertQuery("generate_series('2000', '2020', '0d');")
                .fails(32, "step cannot be zero");
        assertQuery("generate_series('2000', '2020', '0');")
                .fails(32, "invalid period");
        assertQuery("generate_series('2000', '2020', '-0');")
                .fails(32, "invalid period");
    }

    @Test
    public void testDoubleBindVariables() throws Exception {
        bindVariableService.setDouble("d1", -5.2);
        bindVariableService.setDouble("d2", 5.8);
        bindVariableService.setDouble("d3", 1.3);

        assertQuery("generate_series(:d1, :d2, :d3);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.2
                        -3.9000000000000004
                        -2.6
                        -1.3
                        0.0
                        1.3
                        2.6
                        3.9000000000000004
                        5.2
                        """);

        bindVariableService.setDouble("d3", 2.8);

        assertQuery("generate_series(:d1, :d2, :d3);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.2
                        -2.4000000000000004
                        0.39999999999999947
                        3.1999999999999993
                        """);
    }

    @Test
    public void testDoubleDefaultGeneration() throws Exception {
        assertQuery("generate_series(-5.0, 5.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.0
                        -4.0
                        -3.0
                        -2.0
                        -1.0
                        0.0
                        1.0
                        2.0
                        3.0
                        4.0
                        5.0
                        """);
    }

    @Test
    public void testDoubleGenerationNulls() throws Exception {
        assertQuery("generate_series(null, 5.0, 3.0);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2.0, null, 3.0);")
                .fails(21, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2.0, 5.0, null);")
                .fails(26, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, null, 3.0);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2.0, null, null);")
                .fails(21, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, 5.0, null);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, null, null);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
    }

    @Test
    public void testDoubleNegativeGeneration() throws Exception {
        assertQuery("generate_series(-5.0, 5.0, -2.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        5.0
                        3.0
                        1.0
                        -1.0
                        -3.0
                        -5.0
                        """);
    }

    @Test
    public void testDoubleNegativeGenerationReverse() throws Exception {
        assertQuery("generate_series(-5.0, 5.0, -2.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        5.0
                        3.0
                        1.0
                        -1.0
                        -3.0
                        -5.0
                        """);
    }

    @Test
    public void testDoubleNegativeGenerationUneven() throws Exception {
        assertQuery("generate_series(-5, 5, -2.4);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        5.0
                        2.6
                        0.20000000000000018
                        -2.1999999999999997
                        -4.6
                        """);
    }

    @Test
    public void testDoubleNoRange() throws Exception {
        assertQuery("generate_series(2.0, 2.0, 3.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2.0
                        """);
    }

    @Test
    public void testDoublePositiveGeneration() throws Exception {
        assertQuery("generate_series(-5.0, 5.0, 2.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.0
                        -3.0
                        -1.0
                        1.0
                        3.0
                        5.0
                        """);
    }

    @Test
    public void testDoublePositiveGenerationReverse() throws Exception {
        assertQuery("generate_series(5.0, -5.0, 2.0);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.0
                        -3.0
                        -1.0
                        1.0
                        3.0
                        5.0
                        """);
    }

    @Test
    public void testDoublePositiveGenerationUneven() throws Exception {
        assertQuery("generate_series(-5.0, 5.0, 2.4);")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -5.0
                        -2.6
                        -0.20000000000000018
                        2.1999999999999997
                        4.6
                        """);
    }

    @Test
    public void testDoubleWithLimit() throws Exception {
        assertQuery("generate_series(1d, 10000000d) LIMIT 1")
                .noRandomAccess()
                .returns("""
                        generate_series
                        1.0
                        """);
        assertQuery("generate_series(1d, 10000000d) LIMIT -1")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        generate_series
                        1.0E7
                        """);
    }

    @Test
    public void testDoubleWithOrdering() throws Exception {
        assertQuery("generate_series(-5.0d, 5.0d, 1.0d) ORDER BY generate_series DESC;")
                .returns("""
                        generate_series
                        5.0
                        4.0
                        3.0
                        2.0
                        1.0
                        0.0
                        -1.0
                        -2.0
                        -3.0
                        -4.0
                        -5.0
                        """);
        assertQuery("generate_series(-5.0d, 5.0d, -1.0d)")
                .noRandomAccess()
                .returns("""
                        generate_series
                        5.0
                        4.0
                        3.0
                        2.0
                        1.0
                        0.0
                        -1.0
                        -2.0
                        -3.0
                        -4.0
                        -5.0
                        """);
    }

    @Test
    public void testIntegerStartWithStringArgumentsGeneratesLongs() throws Exception {
        assertQuery("generate_series(1::byte, '30', '10');")
                .expectSize()
                .returns("""
                        generate_series
                        1
                        11
                        21
                        """);
        assertQuery("generate_series(1L, 30L, '10');")
                .expectSize()
                .returns("""
                        generate_series
                        1
                        11
                        21
                        """);
    }

    @Test
    public void testLongBindVariables() throws Exception {
        bindVariableService.setLong("l1", -5);
        bindVariableService.setLong("l2", 5);
        bindVariableService.setLong("l3", 1);

        assertQuery("generate_series(:l1, :l2, :l3);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -4
                        -3
                        -2
                        -1
                        0
                        1
                        2
                        3
                        4
                        5
                        """);

        bindVariableService.setLong("l3", 3);

        assertQuery("generate_series(:l1, :l2, :l3);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -2
                        1
                        4
                        """);
    }

    @Test
    public void testLongDefaultGeneration() throws Exception {
        assertQuery("generate_series(-5, 5);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -4
                        -3
                        -2
                        -1
                        0
                        1
                        2
                        3
                        4
                        5
                        """);
    }

    @Test
    public void testLongGenerationNulls() throws Exception {
        assertQuery("generate_series(null, 5, 3);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2, null, 3);")
                .fails(19, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2, 5, null);")
                .fails(22, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, null, 3);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2, null, null);")
                .fails(19, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, 5, null);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null, null, null);")
                .fails(16, "start argument must be a non-null constant or bind variable constant");
    }

    @Test
    public void testLongNegativeGeneration() throws Exception {
        assertQuery("generate_series(-5, 5, -2);")
                .expectSize()
                .returns("""
                        generate_series
                        5
                        3
                        1
                        -1
                        -3
                        -5
                        """);
    }

    @Test
    public void testLongNegativeGenerationReverse() throws Exception {
        assertQuery("generate_series(5, -5, -2);")
                .expectSize()
                .returns("""
                        generate_series
                        5
                        3
                        1
                        -1
                        -3
                        -5
                        """);
    }

    @Test
    public void testLongNegativeGenerationUneven() throws Exception {
        assertQuery("generate_series(-5, 5, -3);")
                .expectSize()
                .returns("""
                        generate_series
                        5
                        2
                        -1
                        -4
                        """);
    }

    @Test
    public void testLongNestedLimit() throws Exception {
        assertQuery("SELECT * FROM (SELECT * FROM generate_series(1, 100, 1) LIMIT 5, 55) LIMIT 3")
                .expectSize()
                .returns("""
                        generate_series
                        6
                        7
                        8
                        """);
        assertQuery("SELECT * FROM (SELECT * FROM generate_series(1, 100, 1) LIMIT 5, 55) LIMIT 2, 5")
                .expectSize()
                .returns("""
                        generate_series
                        8
                        9
                        10
                        """);
        assertQuery("SELECT * FROM (SELECT * FROM generate_series(100, 1, -1) LIMIT 5, 55) LIMIT 3")
                .expectSize()
                .returns("""
                        generate_series
                        95
                        94
                        93
                        """);
    }

    @Test
    public void testLongNoRange() throws Exception {
        assertQuery("generate_series(2, 2, 3);")
                .expectSize()
                .returns("""
                        generate_series
                        2
                        """);
    }

    @Test
    public void testLongPositiveGeneration() throws Exception {
        assertQuery("generate_series(-5, 5, 2);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -3
                        -1
                        1
                        3
                        5
                        """);
    }

    @Test
    public void testLongPositiveGenerationReverse() throws Exception {
        assertQuery("generate_series(5, -5, 2);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -3
                        -1
                        1
                        3
                        5
                        """);
    }

    @Test
    public void testLongPositiveGenerationUneven() throws Exception {
        assertQuery("generate_series(-5, 5, 3);")
                .expectSize()
                .returns("""
                        generate_series
                        -5
                        -2
                        1
                        4
                        """);
    }

    /**
     * The LONG series carries the same arithmetic as the TIMESTAMP one and reaches it from
     * ordinary SQL the same way, so every shape that breaks one breaks the other.
     */
    @Test
    public void testLongSeriesAtTheEdgesOfTheLongRange() throws Exception {
        assertQuery("generate_series(9_223_372_036_854_775_805L, 9_223_372_036_854_775_801L, -3L)")
                .expectSize()
                .returns("""
                        generate_series
                        9223372036854775805
                        9223372036854775802
                        """);

        // Both ends inside the range and the span between them outside it, so end - start
        // wraps. Its magnitude read signed is the wrong number rather than a negative one
        // here - the count comes back as 1 against six rows - and only an unsigned divide
        // recovers it.
        assertQuery("generate_series((-9_000_000_000_000_000_000L), 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L)")
                .expectSize()
                .returns("""
                        generate_series
                        -9000000000000000000
                        -6000000000000000000
                        -3000000000000000000
                        0
                        3000000000000000000
                        6000000000000000000
                        """);
    }

    @Test
    public void testLongSubQueryArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y (c LONG)");
            execute("INSERT INTO y VALUES (5), (7)");
            // The series owns its arguments. Only a BOOLEAN sub-query cast to a number compiles as one, and the largest
            // c is 7, so the series ends at 2.
            assertQuery("generate_series(1, (SELECT max(c) > 5 FROM y)::long + 1, 1);")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            generate_series
                            1
                            2
                            """);
        });
    }

    @Test
    public void testLongWithLimit() throws Exception {
        assertQuery("generate_series(1L, 10000000L) LIMIT 1")
                .expectSize()
                .returns("""
                        generate_series
                        1
                        """);
        assertQuery("generate_series(1L, 10000000L) LIMIT -1")
                .expectSize()
                .returns("""
                        generate_series
                        10000000
                        """);
    }

    @Test
    public void testLongWithOrdering() throws Exception {
        assertQuery("generate_series(-5, 5, 1) ORDER BY generate_series DESC;")
                .expectSize()
                .returns("""
                        generate_series
                        5
                        4
                        3
                        2
                        1
                        0
                        -1
                        -2
                        -3
                        -4
                        -5
                        """);
        assertQuery("generate_series(-5, 5, -1)")
                .expectSize()
                .returns("""
                        generate_series
                        5
                        4
                        3
                        2
                        1
                        0
                        -1
                        -2
                        -3
                        -4
                        -5
                        """);
    }

    @Test
    public void testOrderBySeriesAgainstStepOrderWithLimit() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("generate_series('2025-01-01', '2025-01-05', '-1d') ORDER BY generate_series LIMIT 2")
                    .noLeakCheck()
                    .timestamp("generate_series")
                    .expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation       | Table           | Workers |
                            ----------------------------------------------------
                            |  0 | Top K           |                 |       1 |
                            |  1 | └─Function Scan | generate_series |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [generate_series]
                                  limit: 2
                              1 - start: '2025-01-01'
                                  end: '2025-01-05'
                                  step: '-1d'
                            
                            Note
                              - output ordered by generate_series
                            """)
                    .withPlan("""
                            Encode sort lo: 2 partiallySorted: true
                              keys: [generate_series]
                                generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-05T00:00:00.000000Z step: '-1d'
                            """)
                    .returns("""
                            generate_series
                            2025-01-01T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT generate_series ts, 0 x FROM generate_series('2025-01-01', '2025-01-05', '1d') ORDER BY ts, x LIMIT 2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation         | Table           | Workers |
                            ------------------------------------------------------
                            |  0 | Top K             |                 |       1 |
                            |  1 | └─Projection      |                 |       1 |
                            |  2 |   └─Function Scan | generate_series |       1 |
                            ------------------------------------------------------
                            
                              0 - keys: [ts, x]
                                  limit: 2
                              1 - columns: [generate_series AS ts, 0 AS x]
                              2 - start: '2025-01-01'
                                  end: '2025-01-05'
                                  step: '1d'
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            Encode sort lo: 2 partiallySorted: true
                              keys: [ts, x]
                                VirtualRecord
                                  functions: [generate_series,0]
                                    generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-05T00:00:00.000000Z step: '1d'
                            """)
                    .returns("""
                            ts\tx
                            2025-01-01T00:00:00.000000Z\t0
                            2025-01-02T00:00:00.000000Z\t0
                            """);
        });
    }

    @Test
    public void testOrderBySeriesInStepOrderSkipsSort() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("generate_series(1, 5, 2) ORDER BY generate_series")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: 1
                                  end: 5
                                  step: 2
                            """)
                    .withPlan("generate_series start: 1 end: 5 step: 2\n")
                    .returns("""
                            generate_series
                            1
                            3
                            5
                            """);
            assertQuery("generate_series(1, 5, -2) ORDER BY generate_series DESC")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: 1
                                  end: 5
                                  step: -2
                            """)
                    .withPlan("generate_series start: 1 end: 5 step: -2\n")
                    .returns("""
                            generate_series
                            5
                            3
                            1
                            """);
            assertQuery("generate_series(1, 5, -2) ORDER BY generate_series")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation       | Table           | Workers |
                            ----------------------------------------------------
                            |  0 | Sort            |                 |       1 |
                            |  1 | └─Function Scan | generate_series |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [generate_series]
                              1 - start: 1
                                  end: 5
                                  step: -2
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [generate_series]
                                generate_series start: 1 end: 5 step: -2
                            """)
                    .returns("""
                            generate_series
                            1
                            3
                            5
                            """);
            assertQuery("generate_series(1.0, 2.0, 0.5) ORDER BY generate_series")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: 1.0
                                  end: 2.0
                                  step: 0.5
                            """)
                    .withPlan("generate_series start: 1.0 end: 2.0 step: 0.5\n")
                    .returns("""
                            generate_series
                            1.0
                            1.5
                            2.0
                            """);
            assertQuery("generate_series(1.0, 2.0, -0.5) ORDER BY generate_series DESC")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: 1.0
                                  end: 2.0
                                  step: -0.5
                            """)
                    .withPlan("generate_series start: 1.0 end: 2.0 step: -0.5\n")
                    .returns("""
                            generate_series
                            2.0
                            1.5
                            1.0
                            """);
            assertQuery("generate_series('2025-01-01'::timestamp, '2025-01-03'::timestamp, 86_400_000_000) ORDER BY generate_series")
                    .noLeakCheck()
                    .timestamp("generate_series")
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: '2025-01-01'::timestamp
                                  end: '2025-01-03'::timestamp
                                  step: 86_400_000_000
                            
                            Note
                              - output ordered by generate_series
                            """)
                    .withPlan("generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-03T00:00:00.000000Z step: 86400000000L\n")
                    .returns("""
                            generate_series
                            2025-01-01T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            2025-01-03T00:00:00.000000Z
                            """);
            assertQuery("generate_series('2025-01-01'::timestamp, '2025-01-03'::timestamp, -86_400_000_000) ORDER BY generate_series DESC")
                    .noLeakCheck()
                    .timestampDesc("generate_series")
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: '2025-01-01'::timestamp
                                  end: '2025-01-03'::timestamp
                                  step: -86_400_000_000
                            
                            Note
                              - output ordered by generate_series desc
                            """)
                    .withPlan("generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-03T00:00:00.000000Z step: -86400000000L\n")
                    .returns("""
                            generate_series
                            2025-01-03T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            2025-01-01T00:00:00.000000Z
                            """);
            assertQuery("generate_series('2025-01-01', '2025-01-03', '1d') ORDER BY generate_series")
                    .noLeakCheck()
                    .timestamp("generate_series")
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: '2025-01-01'
                                  end: '2025-01-03'
                                  step: '1d'
                            
                            Note
                              - output ordered by generate_series
                            """)
                    .withPlan("generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-03T00:00:00.000000Z step: '1d'\n")
                    .returns("""
                            generate_series
                            2025-01-01T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            2025-01-03T00:00:00.000000Z
                            """);
            assertQuery("generate_series('2025-01-01', '2025-01-03', '-1d') ORDER BY generate_series DESC")
                    .noLeakCheck()
                    .timestampDesc("generate_series")
                    .expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation     | Table           | Workers |
                            --------------------------------------------------
                            |  0 | Function Scan | generate_series |       1 |
                            --------------------------------------------------
                            
                              0 - start: '2025-01-01'
                                  end: '2025-01-03'
                                  step: '-1d'
                            
                            Note
                              - output ordered by generate_series desc
                            """)
                    .withPlan("generate_series start: 2025-01-01T00:00:00.000000Z end: 2025-01-03T00:00:00.000000Z step: '-1d'\n")
                    .returns("""
                            generate_series
                            2025-01-03T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            2025-01-01T00:00:00.000000Z
                            """);
            bindVariableService.setLong("step", 2);
            assertQuery("generate_series(1, 5, :step) ORDER BY generate_series")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation       | Table           | Workers |
                            ----------------------------------------------------
                            |  0 | Sort            |                 |       1 |
                            |  1 | └─Function Scan | generate_series |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [generate_series]
                              1 - start: 1
                                  end: 5
                                  step: :step
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [generate_series]
                                generate_series start: 1 end: 5 step: :step::long
                            """)
                    .returns("""
                            generate_series
                            1
                            3
                            5
                            """);
        });
    }

    @Test
    public void testPeriodErrorPosition() throws Exception {
        assertQuery("generate_series(1, 100, '11');")
                .fails(24, "invalid period [period=11]");
    }

    @Test
    public void testPeriodWithoutStride() throws Exception {
        // this test is just checking for compilation errors, nothing more
        printSql("generate_series(-5, 5, 'y');");
        printSql("generate_series(-5, 5, 'M');");
        printSql("generate_series(-5, 5, 'w');");
        printSql("generate_series(-5, 5, 'd');");
        printSql("generate_series(-5, 5, 'h');");
        printSql("generate_series(-5, 5, 'm');");
        printSql("generate_series(-5, 5, 's');");
        printSql("generate_series(-5, 5, 'T');");
        printSql("generate_series(-5, 5, 'U');");
        printSql("generate_series(-5::timestamp_ns, 5::timestamp_ns, 'n');");
        printSql("generate_series(-5, 5, '-y');");
        printSql("generate_series(-5, 5, '-M');");
        printSql("generate_series(-5, 5, '-w');");
        printSql("generate_series(-5, 5, '-d');");
        printSql("generate_series(-5, 5, '-H');");
        printSql("generate_series(-5, 5, '-m');");
        printSql("generate_series(-5, 5, '-s');");
        printSql("generate_series(-5, 5, '-T');");
        printSql("generate_series(-5, 5, '-U');");
        printSql("generate_series(-5::timestamp_ns, 5::timestamp_ns, '-n');");
    }

    @Test
    public void testScanDirectionReflectsConstantOrBindVariableStep() throws Exception {
        assertMemoryLeak(() -> {
            // A constant step lets the factory report the scan order at plan time.
            // String (period) step -> GenerateSeriesTimestampStringRecordCursorFactory.
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD,
                    "generate_series('2025-01-01', '2025-02-01', '1d')");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_BACKWARD,
                    "generate_series('2025-02-01', '2025-01-01', '-1d')");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_BACKWARD,
                    "generate_series('2025-02-01', '2025-01-01', '-12h')");
            // The factory reads the stride as the cursor parses the step, so a zero stride, which the cursor
            // rejects, and a step it cannot parse promise no order.
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER,
                    "generate_series('2025-02-01', '2025-01-01', '-0d')");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER,
                    "generate_series('2025-02-01', '2025-01-01', '-d1')");
            // Long (micros) step -> GenerateSeriesTimestampRecordCursorFactory.
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD,
                    "generate_series('2025-01-01'::timestamp, '2025-02-01'::timestamp, 86_400_000_000)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_BACKWARD,
                    "generate_series('2025-01-01'::timestamp, '2025-02-01'::timestamp, -86_400_000_000)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD, "generate_series(1, 5, 2)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, "generate_series(1, 5, -2)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD, "generate_series(1, 5)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD, "generate_series(1.0, 2.0, 0.5)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, "generate_series(1.0, 2.0, -0.5)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_FORWARD, "generate_series(1.0, 2.0)");

            // A bind-variable step is only known at runtime, so the scan order cannot be
            // guaranteed at plan time: the factory must report SCAN_DIRECTION_OTHER instead of
            // reading the unbound step function and guessing a direction from it.
            bindVariableService.setStr("stepStr", "1d");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER,
                    "generate_series('2025-01-01', '2025-02-01', :stepStr)");

            bindVariableService.setLong("stepLong", 86_400_000_000L);
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER,
                    "generate_series('2025-01-01'::timestamp, '2025-02-01'::timestamp, :stepLong)");
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER, "generate_series(1, 5, :stepLong)");

            bindVariableService.setDouble("stepDouble", 0.5);
            assertScanDirection(RecordCursorFactory.SCAN_DIRECTION_OTHER, "generate_series(1.0, 2.0, :stepDouble)");

            // once opened, the string-step cursor reports the direction of the step it opened with
            try (RecordCursorFactory factory = engine.select("generate_series('2025-01-01', '2025-02-01', :stepStr)", sqlExecutionContext)) {
                bindVariableService.setStr("stepStr", "-1d");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, BatchRecordCursorFactory.getScanDirection(factory, cursor));
                }
                bindVariableService.setStr("stepStr", "1M");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, BatchRecordCursorFactory.getScanDirection(factory, cursor));
                }
                // a step that failed to open leaves the direction to the step function
                bindVariableService.setStr("stepStr", "0d");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a zero step");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "step cannot be zero");
                }
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
            }
        });
    }

    /**
     * A light sort is what exercises the row-id round trip on the two factories that
     * declare random access at plan time: it keeps each row's id and reads the value back
     * through recordAt on recordB. The string-step factory answers that question from a
     * cursor it has not opened yet, so it always takes the copying sort - its own round
     * trip is covered by the LIMIT case above instead, and the arm here only holds the
     * answer. The series is chosen so a wrong id does not happen to round-trip to the
     * right row: reading the offset as a signed magnitude answers 2 for the last row, and
     * start + step * 1 is a different row rather than the same one modulo 2^64.
     */
    @Test
    public void testSeriesAtTheEdgesOfTheLongRangeAddressesRowsById() throws Exception {
        assertQuery("generate_series((-9_000_000_000_000_000_000)::timestamp, 8_000_000_000_000_000_000::timestamp, 3_000_000_000_000_000_000L) ORDER BY generate_series DESC")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        192102-06-07T10:40:00.000000Z
                        97036-03-20T05:20:00.000000Z
                        1970-01-01T00:00:00.000000Z
                        -93097-10-14T18:40:00.000000Z
                        -188163-07-27T13:20:00.000000Z
                        -283229-05-10T08:00:00.000000Z
                        """);

        assertQuery("generate_series((-9_000_000_000_000_000_000L), 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L) ORDER BY generate_series DESC")
                .expectSize()
                .returns("""
                        generate_series
                        6000000000000000000
                        3000000000000000000
                        0
                        -3000000000000000000
                        -6000000000000000000
                        -9000000000000000000
                        """);

        assertQuery("generate_series((-9_000_000_000_000_000_000)::timestamp_ns, 8_000_000_000_000_000_000::timestamp_ns, '50_000_000m') ORDER BY generate_series DESC")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2160-02-18T10:40:00.000000000Z
                        2065-01-24T05:20:00.000000000Z
                        1970-01-01T00:00:00.000000000Z
                        1874-12-07T18:40:00.000000000Z
                        1779-11-13T13:20:00.000000000Z
                        1684-10-19T08:00:00.000000000Z
                        """);
    }

    /**
     * LIMIT with an offset is what reaches skipRows, and a span that wraps is what makes
     * the skip's own arithmetic observable: the skip is clamped against the row count, so
     * a count read as a signed magnitude - 1 against six rows here - stops the skip short
     * and the answer starts at the wrong row.
     */
    @Test
    public void testSeriesAtTheEdgesOfTheLongRangeSkipsRows() throws Exception {
        assertQuery("generate_series((-9_000_000_000_000_000_000)::timestamp, 8_000_000_000_000_000_000::timestamp, 3_000_000_000_000_000_000L) LIMIT 2, 4")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        -93097-10-14T18:40:00.000000Z
                        1970-01-01T00:00:00.000000Z
                        """);

        assertQuery("generate_series((-9_000_000_000_000_000_000L), 8_000_000_000_000_000_000L, 3_000_000_000_000_000_000L) LIMIT 2, 4")
                .expectSize()
                .returns("""
                        generate_series
                        -3000000000000000000
                        0
                        """);

        assertQuery("generate_series((-9_000_000_000_000_000_000)::timestamp_ns, 8_000_000_000_000_000_000::timestamp_ns, '50_000_000m') LIMIT 2, 4")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1874-12-07T18:40:00.000000000Z
                        1970-01-01T00:00:00.000000000Z
                        """);
    }

    /**
     * A series whose last row is the top of the long range, so one more step wraps to the
     * bottom - which is still inside the series by any comparison. A walk that advances
     * first and asks afterwards never terminates and emits the whole negative half of the
     * range on the way, NULL sentinel included.
     * <p>
     * Its own method rather than the first case of the one below, because a walk that does
     * not terminate takes the whole class down with it and nothing after it would run.
     */
    @Test
    public void testSeriesAtTheTopOfTheLongRangeTerminates() throws Exception {
        assertQuery("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, 1L)")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        294247-01-10T04:00:54.775806Z
                        294247-01-10T04:00:54.775807Z
                        """);

        assertQuery("generate_series(9_223_372_036_854_775_806L, 9_223_372_036_854_775_807L, 1L)")
                .expectSize()
                .returns("""
                        generate_series
                        9223372036854775806
                        9223372036854775807
                        """);

        assertQuery("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1U')")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        294247-01-10T04:00:54.775806Z
                        294247-01-10T04:00:54.775807Z
                        """);

        // A calendar step cannot be counted off in advance, so this arm keeps the
        // comparison walk - and the calendar addition wraps rather than clamping, which
        // left the comparison carrying it through the whole far half of the range one
        // month at a time.
        assertQuery("generate_series(9_223_372_036_854_775_806::timestamp, 9_223_372_036_854_775_807::timestamp, '1M')")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        294247-01-10T04:00:54.775806Z
                        """);
    }

    @Test
    public void testSubqueryArgumentsAreReleased() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT)");
            execute("INSERT INTO t VALUES (1), (2), (3)");
            final String predicate = "NOT (SELECT max(k) > 2 FROM t)";
            final String[] series = {
                    "generate_series(1, CASE WHEN " + predicate + " THEN 3 ELSE 4 END, 1)",
                    "generate_series(1, CASE WHEN " + predicate + " THEN 3 ELSE 4 END)",
                    "generate_series(1.0, CASE WHEN " + predicate + " THEN 3.0 ELSE 4.0 END, 1.0)",
                    "generate_series(1.0, CASE WHEN " + predicate + " THEN 3.0 ELSE 4.0 END)",
                    "generate_series('2024-01-01'::timestamp, CASE WHEN " + predicate
                            + " THEN '2024-01-03'::timestamp ELSE '2024-01-04'::timestamp END, 86_400_000_000)",
                    "generate_series('2024-01-01'::timestamp, CASE WHEN " + predicate
                            + " THEN '2024-01-03'::timestamp ELSE '2024-01-04'::timestamp END, '1d')",
            };
            for (String call : series) {
                assertQuery("SELECT count() FROM " + call)
                        .noLeakCheck().noRandomAccess().expectSize()
                        .returns("count\n4\n");
            }
        });
    }

    @Test
    public void testTimestampLongBindVariables() throws Exception {
        bindVariableService.setTimestamp("t1", -5);
        bindVariableService.setTimestamp("t2", 5);
        bindVariableService.setTimestamp("t3", 1);

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        1969-12-31T23:59:59.999995Z
                        1969-12-31T23:59:59.999996Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999998Z
                        1969-12-31T23:59:59.999999Z
                        1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000004Z
                        1970-01-01T00:00:00.000005Z
                        """);

        bindVariableService.setLong("t3", 3);

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        1969-12-31T23:59:59.999995Z
                        1969-12-31T23:59:59.999998Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000004Z
                        """);
    }

    @Test
    public void testTimestampLongGenerationNulls() throws Exception {
        assertQuery("generate_series(null::timestamp, 5::timestamp, 3::timestamp);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, null::timestamp, 3::timestamp);")
                .fails(34, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, 5::timestamp, null::timestamp);")
                .fails(48, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, null::timestamp, 3::timestamp);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, null::timestamp, null::timestamp);")
                .fails(34, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, 5::timestamp, null::timestamp);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, null::timestamp, null::timestamp);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");

        assertQuery("generate_series(null::timestamp_ns, 5::timestamp_ns, 3::timestamp_ns);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, null::timestamp_ns, 3::timestamp_ns);")
                .fails(37, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, 5::timestamp_ns, null::timestamp_ns);")
                .fails(54, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, null::timestamp_ns, 3::timestamp_ns);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, null::timestamp_ns, null::timestamp_ns);")
                .fails(37, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, 5::timestamp_ns, null::timestamp_ns);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, null::timestamp_ns, null::timestamp_ns);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
    }

    @Test
    public void testTimestampLongNegativeGeneration() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, (-2)::timestamp);")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000001Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999995Z
                        """);

        assertQuery("generate_series((-5000)::timestamp_ns, 5::timestamp, (-2000)::timestamp_ns);")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000001000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999995000Z
                        """);
    }

    @Test
    public void testTimestampLongNegativeGenerationReverse() throws Exception {
        assertQuery("generate_series(5::timestamp, (-5)::timestamp, (-2)::timestamp);")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000001Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999995Z
                        """);

        assertQuery("generate_series(5000::timestamp_ns, (-5)::timestamp, (-2000)::timestamp_ns);")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000001000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999995000Z
                        """);
    }

    @Test
    public void testTimestampLongNegativeGenerationUneven() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, (-3)::timestamp);")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000002Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999996Z
                        """);
    }

    @Test
    public void testTimestampLongNestedLimit() throws Exception {
        assertQuery("SELECT * FROM (SELECT * FROM generate_series(1::timestamp, 100::timestamp, 1) LIMIT 5, 55) LIMIT 3")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000006Z
                        1970-01-01T00:00:00.000007Z
                        1970-01-01T00:00:00.000008Z
                        """);
    }

    @Test
    public void testTimestampLongNoRange() throws Exception {
        assertQuery("generate_series(2::timestamp, 2::timestamp, 3::timestamp);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000002Z
                        """);

        assertQuery("generate_series(2000::timestamp_ns, 2::timestamp, 3::timestamp);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000002000Z
                        """);
    }

    @Test
    public void testTimestampLongPositiveGeneration() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, 2::timestamp);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999995Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999999Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000005Z
                        """);

        assertQuery("generate_series((-5)::timestamp_ns, 5::timestamp_ns, 2::timestamp_ns);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999999995Z
                        1969-12-31T23:59:59.999999997Z
                        1969-12-31T23:59:59.999999999Z
                        1970-01-01T00:00:00.000000001Z
                        1970-01-01T00:00:00.000000003Z
                        1970-01-01T00:00:00.000000005Z
                        """);
    }

    @Test
    public void testTimestampLongPositiveGenerationReverse() throws Exception {
        assertQuery("generate_series(5::timestamp, (-5)::timestamp, 2::timestamp);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999995Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999999Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000005Z
                        """);

        assertQuery("generate_series(5000::timestamp_ns, (-5)::timestamp, 2000::timestamp_ns);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999995000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999999000Z
                        1970-01-01T00:00:00.000001000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000005000Z
                        """);
    }

    @Test
    public void testTimestampLongPositiveGenerationUneven() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, 3);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999995Z
                        1969-12-31T23:59:59.999998Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000004Z
                        """);

        assertQuery("generate_series((-5)::timestamp, 5000::timestamp_ns, 3000);")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1969-12-31T23:59:59.999995000Z
                        1969-12-31T23:59:59.999998000Z
                        1970-01-01T00:00:00.000001000Z
                        1970-01-01T00:00:00.000004000Z
                        """);
    }

    @Test
    public void testTimestampNanoLongBindVariables() throws Exception {
        bindVariableService.setTimestampNano("t1", -5);
        bindVariableService.setTimestampNano("t2", 5);
        bindVariableService.setTimestampNano("t3", 1);

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        1969-12-31T23:59:59.999999995Z
                        1969-12-31T23:59:59.999999996Z
                        1969-12-31T23:59:59.999999997Z
                        1969-12-31T23:59:59.999999998Z
                        1969-12-31T23:59:59.999999999Z
                        1970-01-01T00:00:00.000000000Z
                        1970-01-01T00:00:00.000000001Z
                        1970-01-01T00:00:00.000000002Z
                        1970-01-01T00:00:00.000000003Z
                        1970-01-01T00:00:00.000000004Z
                        1970-01-01T00:00:00.000000005Z
                        """);

        bindVariableService.setLong("t3", 3);

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        1969-12-31T23:59:59.999999995Z
                        1969-12-31T23:59:59.999999998Z
                        1970-01-01T00:00:00.000000001Z
                        1970-01-01T00:00:00.000000004Z
                        """);
    }

    @Test
    public void testTimestampSeriesAtTheEdgesOfTheLongRange() throws Exception {
        // toTop() parks the record one step before the first row, which for a descending
        // series anchored at the top of the range is itself off the end of it. The wrap in
        // toTop() and the wrap in the first advance cancel, so advancing first happens to
        // land right here - but reading that sentinel as a position does not, and this is
        // the shape that catches a walk which compares before it advances.
        assertQuery("generate_series(9_223_372_036_854_775_805::timestamp, 9_223_372_036_854_775_801::timestamp, -3L)")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        294247-01-10T04:00:54.775805Z
                        294247-01-10T04:00:54.775802Z
                        """);

        // A span wider than a signed long can hold: the row count has to divide it as
        // unsigned - Math.abs(end - start) is negative here - and the walk has to stop
        // rather than wrap round and run forever.
        assertQuery("generate_series((-4_611_686_018_427_387_904)::timestamp, 4_611_686_018_427_387_904::timestamp, 2_305_843_009_213_693_952L)")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        -144169-06-28T09:59:32.612096Z
                        -71100-09-29T04:59:46.306048Z
                        1970-01-01T00:00:00.000000Z
                        75039-04-04T19:00:13.693952Z
                        148108-07-06T14:00:27.387904Z
                        """);
    }

    @Test
    public void testTimestampStringBindVariables() throws Exception {
        bindVariableService.setStr("t1", "2025-01-01");
        bindVariableService.setStr("t2", "2025-02-01");
        bindVariableService.setStr("t3", "5d");

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z
                        2025-01-06T00:00:00.000000000Z
                        2025-01-11T00:00:00.000000000Z
                        2025-01-16T00:00:00.000000000Z
                        2025-01-21T00:00:00.000000000Z
                        2025-01-26T00:00:00.000000000Z
                        2025-01-31T00:00:00.000000000Z
                        """);

        bindVariableService.setStr("t3", "1w");

        assertQuery("generate_series(:t1, :t2, :t3);")
                .noLeakCheck()
                .returnsOnce("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z
                        2025-01-08T00:00:00.000000000Z
                        2025-01-15T00:00:00.000000000Z
                        2025-01-22T00:00:00.000000000Z
                        2025-01-29T00:00:00.000000000Z
                        """);
    }

    @Test
    public void testTimestampStringGenerationNulls() throws Exception {
        assertQuery("generate_series(null::timestamp, 5::timestamp, '3U');")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, null::timestamp, '3U');")
                .fails(34, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, 5::timestamp, null);")
                .fails(44, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, null::timestamp, '3U');")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp, null::timestamp, null);")
                .fails(34, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, 5::timestamp, null);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp, null::timestamp, null);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");

        assertQuery("generate_series(null::timestamp_ns, 5::timestamp_ns, '3U');")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, null::timestamp_ns, '3U');")
                .fails(37, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, 5::timestamp_ns, null);")
                .fails(50, "step argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, null::timestamp_ns, '3U');")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(2::timestamp_ns, null::timestamp_ns, null);")
                .fails(37, "end argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, 5::timestamp_ns, null);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
        assertQuery("generate_series(null::timestamp_ns, null::timestamp_ns, null);")
                .fails(20, "start argument must be a non-null constant or bind variable constant");
    }

    @Test
    public void testTimestampStringNegativeGeneration() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, '-2U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000001Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999995Z
                        """);
        assertQuery("generate_series((-5000)::timestamp_ns, 5::timestamp, '-2U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000001000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999995000Z
                        """);
    }

    @Test
    public void testTimestampStringNegativeGenerationReverse() throws Exception {
        assertQuery("generate_series(5::timestamp, (-5)::timestamp, '-2U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000001Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999995Z
                        """);

        assertQuery("generate_series(5000::timestamp_ns, (-5)::timestamp, '-2U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000001000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999995000Z
                        """);
    }

    @Test
    public void testTimestampStringNegativeGenerationUneven() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, '-3U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000002Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999996Z
                        """);

        assertQuery("generate_series((-5000)::timestamp_ns, 5000::timestamp_ns, '-3U');")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000002000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999996000Z
                        """);
    }

    @Test
    public void testTimestampStringNestedLimit() throws Exception {
        assertQuery("SELECT * FROM (SELECT * FROM generate_series(1::timestamp, 100::timestamp, '1U') LIMIT 5, 55) LIMIT 3")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000006Z
                        1970-01-01T00:00:00.000007Z
                        1970-01-01T00:00:00.000008Z
                        """);
    }

    @Test
    public void testTimestampStringNoRange() throws Exception {
        assertQuery("generate_series(2::timestamp, 2::timestamp, '1U');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000002Z
                        """);

        assertQuery("generate_series(2::timestamp_ns, 2::timestamp_ns, '1n');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000000002Z
                        """);
    }

    @Test
    public void testTimestampStringPositiveGeneration() throws Exception {
        assertQuery("generate_series('2025-01-01', '2025-02-01', '1d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000Z
                        2025-01-02T00:00:00.000000Z
                        2025-01-03T00:00:00.000000Z
                        2025-01-04T00:00:00.000000Z
                        2025-01-05T00:00:00.000000Z
                        2025-01-06T00:00:00.000000Z
                        2025-01-07T00:00:00.000000Z
                        2025-01-08T00:00:00.000000Z
                        2025-01-09T00:00:00.000000Z
                        2025-01-10T00:00:00.000000Z
                        2025-01-11T00:00:00.000000Z
                        2025-01-12T00:00:00.000000Z
                        2025-01-13T00:00:00.000000Z
                        2025-01-14T00:00:00.000000Z
                        2025-01-15T00:00:00.000000Z
                        2025-01-16T00:00:00.000000Z
                        2025-01-17T00:00:00.000000Z
                        2025-01-18T00:00:00.000000Z
                        2025-01-19T00:00:00.000000Z
                        2025-01-20T00:00:00.000000Z
                        2025-01-21T00:00:00.000000Z
                        2025-01-22T00:00:00.000000Z
                        2025-01-23T00:00:00.000000Z
                        2025-01-24T00:00:00.000000Z
                        2025-01-25T00:00:00.000000Z
                        2025-01-26T00:00:00.000000Z
                        2025-01-27T00:00:00.000000Z
                        2025-01-28T00:00:00.000000Z
                        2025-01-29T00:00:00.000000Z
                        2025-01-30T00:00:00.000000Z
                        2025-01-31T00:00:00.000000Z
                        2025-02-01T00:00:00.000000Z
                        """);

        assertQuery("generate_series('2025-01-01'::timestamp_ns, '2025-02-01', '1d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z
                        2025-01-02T00:00:00.000000000Z
                        2025-01-03T00:00:00.000000000Z
                        2025-01-04T00:00:00.000000000Z
                        2025-01-05T00:00:00.000000000Z
                        2025-01-06T00:00:00.000000000Z
                        2025-01-07T00:00:00.000000000Z
                        2025-01-08T00:00:00.000000000Z
                        2025-01-09T00:00:00.000000000Z
                        2025-01-10T00:00:00.000000000Z
                        2025-01-11T00:00:00.000000000Z
                        2025-01-12T00:00:00.000000000Z
                        2025-01-13T00:00:00.000000000Z
                        2025-01-14T00:00:00.000000000Z
                        2025-01-15T00:00:00.000000000Z
                        2025-01-16T00:00:00.000000000Z
                        2025-01-17T00:00:00.000000000Z
                        2025-01-18T00:00:00.000000000Z
                        2025-01-19T00:00:00.000000000Z
                        2025-01-20T00:00:00.000000000Z
                        2025-01-21T00:00:00.000000000Z
                        2025-01-22T00:00:00.000000000Z
                        2025-01-23T00:00:00.000000000Z
                        2025-01-24T00:00:00.000000000Z
                        2025-01-25T00:00:00.000000000Z
                        2025-01-26T00:00:00.000000000Z
                        2025-01-27T00:00:00.000000000Z
                        2025-01-28T00:00:00.000000000Z
                        2025-01-29T00:00:00.000000000Z
                        2025-01-30T00:00:00.000000000Z
                        2025-01-31T00:00:00.000000000Z
                        2025-02-01T00:00:00.000000000Z
                        """);
    }

    @Test
    public void testTimestampStringPositiveGenerationReverse() throws Exception {
        assertQuery("generate_series('2025-02-01', '2025-01-01', '5d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000Z
                        2025-01-06T00:00:00.000000Z
                        2025-01-11T00:00:00.000000Z
                        2025-01-16T00:00:00.000000Z
                        2025-01-21T00:00:00.000000Z
                        2025-01-26T00:00:00.000000Z
                        2025-01-31T00:00:00.000000Z
                        """);
        assertQuery("generate_series('2025-02-01', '2025-01-01'::timestamp_ns, '5d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z
                        2025-01-06T00:00:00.000000000Z
                        2025-01-11T00:00:00.000000000Z
                        2025-01-16T00:00:00.000000000Z
                        2025-01-21T00:00:00.000000000Z
                        2025-01-26T00:00:00.000000000Z
                        2025-01-31T00:00:00.000000000Z
                        """);
    }

    @Test
    public void testTimestampStringPositiveGenerationUneven() throws Exception {
        assertQuery("generate_series('2025-01-01', '2025-02-01', '5d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000Z
                        2025-01-06T00:00:00.000000Z
                        2025-01-11T00:00:00.000000Z
                        2025-01-16T00:00:00.000000Z
                        2025-01-21T00:00:00.000000Z
                        2025-01-26T00:00:00.000000Z
                        2025-01-31T00:00:00.000000Z
                        """);

        assertQuery("generate_series('2025-01-01'::timestamp_ns, '2025-02-01', '5d');")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z
                        2025-01-06T00:00:00.000000000Z
                        2025-01-11T00:00:00.000000000Z
                        2025-01-16T00:00:00.000000000Z
                        2025-01-21T00:00:00.000000000Z
                        2025-01-26T00:00:00.000000000Z
                        2025-01-31T00:00:00.000000000Z
                        """);
    }

    /**
     * The string-step series over the same shapes. Its step carries a unit rather than a
     * tick count, so the walk it shares with the other two is the one it takes for every
     * unit of constant width; a calendar step keeps the comparison, having no closed form
     * to count with.
     */
    @Test
    public void testTimestampStringSeriesAtTheEdgesOfTheLongRange() throws Exception {
        assertQuery("generate_series(9_223_372_036_854_775_805::timestamp, 9_223_372_036_854_775_801::timestamp, '-3U')")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        294247-01-10T04:00:54.775805Z
                        294247-01-10T04:00:54.775802Z
                        """);

        // The calendar arm over the same too-wide span, whose walk stays within the range.
        assertQuery("generate_series((-4_611_686_018_427_387_904)::timestamp, 4_611_686_018_427_387_904::timestamp, '1_000_000M')")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        -144169-06-28T09:59:32.612096Z
                        -60836-10-28T09:59:32.612096Z
                        22498-02-28T09:59:32.612096Z
                        105831-06-28T09:59:32.612096Z
                        """);

        // Nanosecond ticks, so a step a signed int can name still spans more of the range
        // than a long can hold end to end.
        assertQuery("generate_series((-9_000_000_000_000_000_000)::timestamp_ns, 8_000_000_000_000_000_000::timestamp_ns, '50_000_000m')")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1684-10-19T08:00:00.000000000Z
                        1779-11-13T13:20:00.000000000Z
                        1874-12-07T18:40:00.000000000Z
                        1970-01-01T00:00:00.000000000Z
                        2065-01-24T05:20:00.000000000Z
                        2160-02-18T10:40:00.000000000Z
                        """);
    }

    /**
     * SAMPLE BY spells hours with a capital, the step parser takes both spellings and so does
     * the driver's add method - but the tick width behind them is read from a switch of its
     * own, and that one named only the lower-case form. Every path that addresses a row
     * rather than walking to it raised on the other.
     */
    @Test
    public void testTimestampStringSeriesWithACapitalHourStepAddressesRows() throws Exception {
        assertQuery("generate_series('2025-01-01'::timestamp, '2025-01-02'::timestamp, '6H') ORDER BY generate_series DESC")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-02T00:00:00.000000Z
                        2025-01-01T18:00:00.000000Z
                        2025-01-01T12:00:00.000000Z
                        2025-01-01T06:00:00.000000Z
                        2025-01-01T00:00:00.000000Z
                        """);

        assertQuery("generate_series('2025-01-01'::timestamp, '2025-01-02'::timestamp, '6H') LIMIT 2, 4")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        2025-01-01T12:00:00.000000Z
                        2025-01-01T18:00:00.000000Z
                        """);
    }

    /**
     * A calendar step has no constant width, so the series reports no size: repeated addition clamps the day of month,
     * and a count derived from the span between the ends misses rows, as it did here with 12 for 13 rows, and LIMIT -2
     * skipped to the wrong rows.
     */
    @Test
    public void testTimestampStringSizeOfCalendarStep() throws Exception {
        assertQuery("generate_series('2020-01-01', '2025-02-01', '2y');")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2020-01-01T00:00:00.000000Z
                        2022-01-01T00:00:00.000000Z
                        2024-01-01T00:00:00.000000Z
                        """);
        assertQuery("generate_series('2020-01-01', '2025-02-01', '8M');")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2020-01-01T00:00:00.000000Z
                        2020-09-01T00:00:00.000000Z
                        2021-05-01T00:00:00.000000Z
                        2022-01-01T00:00:00.000000Z
                        2022-09-01T00:00:00.000000Z
                        2023-05-01T00:00:00.000000Z
                        2024-01-01T00:00:00.000000Z
                        2024-09-01T00:00:00.000000Z
                        """);

        assertQuery("generate_series('2020-01-01'::timestamp_ns, '2025-02-01', '2y');")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2020-01-01T00:00:00.000000000Z
                        2022-01-01T00:00:00.000000000Z
                        2024-01-01T00:00:00.000000000Z
                        """);
        assertQuery("generate_series('2020-01-01', '2025-02-01'::timestamp_ns, '8M');")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2020-01-01T00:00:00.000000000Z
                        2020-09-01T00:00:00.000000000Z
                        2021-05-01T00:00:00.000000000Z
                        2022-01-01T00:00:00.000000000Z
                        2022-09-01T00:00:00.000000000Z
                        2023-05-01T00:00:00.000000000Z
                        2024-01-01T00:00:00.000000000Z
                        2024-09-01T00:00:00.000000000Z
                        """);

        assertQuery("SELECT count() FROM generate_series('2024-01-31', '2025-01-31', '1M')")
                .noRandomAccess()
                .expectSize()
                .returns("count\n13\n");
        assertQuery("SELECT count() FROM generate_series('2024-01-01', '2224-01-01', '1M')")
                .noRandomAccess()
                .expectSize()
                .returns("count\n2401\n");
        assertQuery("generate_series('2024-01-31', '2025-01-31', '1M') LIMIT -2")
                .timestamp("generate_series")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        generate_series
                        2024-12-29T00:00:00.000000Z
                        2025-01-29T00:00:00.000000Z
                        """);
        // the series starts at its start, whose day of month a step clamps
        assertQuery("generate_series('2024-03-31', '2024-06-30', '1M')")
                .timestamp("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2024-03-31T00:00:00.000000Z
                        2024-04-30T00:00:00.000000Z
                        2024-05-30T00:00:00.000000Z
                        2024-06-30T00:00:00.000000Z
                        """);
        assertQuery("generate_series('2025-01-31', '2024-01-31', '-1M') LIMIT 2")
                .timestampDesc("generate_series")
                .noRandomAccess()
                .returns("""
                        generate_series
                        2025-01-31T00:00:00.000000Z
                        2024-12-31T00:00:00.000000Z
                        """);
        // 2024-02-29 less a month is 2024-01-29, before the end
        assertQuery("generate_series('2025-01-31', '2024-01-31', '-1M') LIMIT -1")
                .timestampDesc("generate_series")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        generate_series
                        2024-02-29T00:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampStringWithLimit() throws Exception {
        assertQuery("generate_series(1::timestamp, 10000000::timestamp, '1U') LIMIT 1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000001Z
                        """);
        assertQuery("generate_series(1::timestamp, 10000000::timestamp, '1U') LIMIT -1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:10.000000Z
                        """);

        assertQuery("generate_series(1::timestamp_ns, 10000000::timestamp_ns, '1n') LIMIT 1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000000001Z
                        """);
        assertQuery("generate_series(1000::timestamp_ns, 10000000000::timestamp_ns, '1U') LIMIT -1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:10.000000000Z
                        """);
    }

    @Test
    public void testTimestampStringWithOrdering() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, '1U') ORDER BY generate_series DESC;")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000004Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000000Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999998Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999996Z
                        1969-12-31T23:59:59.999995Z
                        """);

        assertQuery("generate_series((-5000)::timestamp_ns, 5::timestamp, '1U') ORDER BY generate_series DESC;")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005000Z
                        1970-01-01T00:00:00.000004000Z
                        1970-01-01T00:00:00.000003000Z
                        1970-01-01T00:00:00.000002000Z
                        1970-01-01T00:00:00.000001000Z
                        1970-01-01T00:00:00.000000000Z
                        1969-12-31T23:59:59.999999000Z
                        1969-12-31T23:59:59.999998000Z
                        1969-12-31T23:59:59.999997000Z
                        1969-12-31T23:59:59.999996000Z
                        1969-12-31T23:59:59.999995000Z
                        """);
    }

    @Test
    public void testTimestampWithLimit() throws Exception {
        assertQuery("generate_series(1::timestamp, 10000000::timestamp, 1) LIMIT 1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000001Z
                        """);
        assertQuery("generate_series(1::timestamp, 10000000::timestamp, 1) LIMIT -1")
                .timestamp("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:10.000000Z
                        """);
    }

    @Test
    public void testTimestampWithOrdering() throws Exception {
        assertQuery("generate_series((-5)::timestamp, 5::timestamp, 1::timestamp) ORDER BY generate_series DESC;")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000004Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000000Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999998Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999996Z
                        1969-12-31T23:59:59.999995Z
                        """);
        assertQuery("generate_series((-5)::timestamp, (5)::timestamp, -1::timestamp)")
                .timestampDesc("generate_series")
                .expectSize()
                .returns("""
                        generate_series
                        1970-01-01T00:00:00.000005Z
                        1970-01-01T00:00:00.000004Z
                        1970-01-01T00:00:00.000003Z
                        1970-01-01T00:00:00.000002Z
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T00:00:00.000000Z
                        1969-12-31T23:59:59.999999Z
                        1969-12-31T23:59:59.999998Z
                        1969-12-31T23:59:59.999997Z
                        1969-12-31T23:59:59.999996Z
                        1969-12-31T23:59:59.999995Z
                        """);
    }

    @Test
    public void testVariationsOfPeriods() throws Exception {
        assertSqlWithTypes("""
                        generate_series
                        2025-01-01T00:00:00.000000Z:TIMESTAMP
                        2025-01-12T00:00:00.000000Z:TIMESTAMP
                        2025-01-23T00:00:00.000000Z:TIMESTAMP
                        """,
                "generate_series(('2025-01-01')::timestamp, ('2025-02-01')::timestamp, '11d');");
        assertSqlWithTypes("""
                        generate_series
                        2025-02-01T00:00:00.000000Z:TIMESTAMP
                        2025-01-21T00:00:00.000000Z:TIMESTAMP
                        2025-01-10T00:00:00.000000Z:TIMESTAMP
                        """,
                "generate_series(('2025-01-01')::timestamp, ('2025-02-01')::timestamp, '-11d');");

        assertSqlWithTypes("""
                        generate_series
                        2025-01-01T00:00:00.000000000Z:TIMESTAMP_NS
                        2025-01-12T00:00:00.000000000Z:TIMESTAMP_NS
                        2025-01-23T00:00:00.000000000Z:TIMESTAMP_NS
                        """,
                "generate_series(('2025-01-01')::timestamp_ns, ('2025-02-01')::timestamp_ns, '11d');");
        assertSqlWithTypes("""
                        generate_series
                        2025-02-01T00:00:00.000000000Z:TIMESTAMP_NS
                        2025-01-21T00:00:00.000000000Z:TIMESTAMP_NS
                        2025-01-10T00:00:00.000000000Z:TIMESTAMP_NS
                        """,
                "generate_series(('2025-01-01')::timestamp_ns, ('2025-02-01')::timestamp_ns, '-11d');");
    }

    private void assertScanDirection(int expectedScanDirection, CharSequence query) throws SqlException {
        // getScanDirection() is plan-time metadata, so it must be read before the cursor is
        // opened: once opened, the string-step factory derives the direction from the cursor's
        // stride rather than from the (constant or bind-variable) step function.
        try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
            Assert.assertEquals(expectedScanDirection, factory.getScanDirection());
        }
    }
}
