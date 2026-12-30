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

package io.questdb.test.griffin.engine.functions.cast;

import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class CastStrToDecimalFunctionFactoryTest extends AbstractCairoTest {

    // one type per decimal storage width
    private static final String[] ALL_WIDTHS = {
            "DECIMAL(2,1)", "DECIMAL(4,2)", "DECIMAL(9,2)", "DECIMAL(18,2)", "DECIMAL(38,2)", "DECIMAL(40,2)"
    };

    @Test
    public void testCastCharColumn() throws Exception {
        // a CHAR column widens to STRING to reach this factory, so the error names CHAR
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ch (c CHAR)");
            execute("INSERT INTO ch VALUES ('7'), (null), ('0')");

            // DECIMAL16 -> Func64
            assertQuery("SELECT c, cast(c AS DECIMAL(4,2)) d FROM ch")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c\td
                            7\t7.00
                            \t
                            0\t0.00
                            """);

            // DECIMAL128 -> Func128
            assertQuery("SELECT c, cast(c AS DECIMAL(38,2)) d FROM ch")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c\td
                            7\t7.00
                            \t
                            0\t0.00
                            """);

            // DECIMAL256 -> Func256
            assertQuery("SELECT c, cast(c AS DECIMAL(40,2)) d FROM ch")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            c\td
                            7\t7.00
                            \t
                            0\t0.00
                            """);

            execute("CREATE TABLE ch_bad (c CHAR)");
            execute("INSERT INTO ch_bad VALUES ('a')");

            assertQuery("SELECT cast(c AS DECIMAL(4,2)) FROM ch_bad")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(4,2)]");

            assertQuery("SELECT cast(c AS DECIMAL(38,2)) FROM ch_bad")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(38,2)]");

            assertQuery("SELECT cast(c AS DECIMAL(40,2)) FROM ch_bad")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(40,2)]");

            // a digit that does not fit the target
            assertQuery("SELECT cast(c AS DECIMAL(1,1)) FROM ch")
                    .fails(12, "inconvertible value: `7` [CHAR -> DECIMAL(1,1)]");
        });
    }

    @Test
    public void testCastCharConstant() throws Exception {
        // a one-character quoted literal types as CHAR, so the constant folder names CHAR
        assertMemoryLeak(() -> {
            assertQuery("SELECT cast('7' AS DECIMAL(4,2)) d16, cast('7' AS DECIMAL(38,2)) d128, cast('7' AS DECIMAL(40,2)) d256")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d16\td128\td256
                            7.00\t7.00\t7.00
                            """);

            assertQuery("SELECT cast(cast(null AS CHAR) AS DECIMAL(4,2)) d16, cast(cast(null AS CHAR) AS DECIMAL(40,2)) d256")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d16\td256
                            \t
                            """);

            assertQuery("SELECT cast('a' AS DECIMAL(4,2))")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(4,2)]");

            assertQuery("SELECT cast('a' AS DECIMAL(38,2))")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(38,2)]");

            assertQuery("SELECT cast('a' AS DECIMAL(40,2))")
                    .fails(12, "inconvertible value: `a` [CHAR -> DECIMAL(40,2)]");

            // a digit that does not fit the target
            assertQuery("SELECT cast('7' AS DECIMAL(1,1))")
                    .fails(12, "inconvertible value: `7` [CHAR -> DECIMAL(1,1)]");
        });
    }

    @Test
    public void testCastExplains() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Runtime value needs parsing
                    assertQuery("WITH data AS (SELECT '123.45' AS value) SELECT cast(value as DECIMAL(5, 2)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(5,2)]
                                      1 - columns: ['123.45' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(5,2)]
                                        VirtualRecord
                                          functions: ['123.45']
                                            long_sequence count: 1
                                    """);

                    // Runtime value without scale
                    assertQuery("WITH data AS (SELECT '123' AS value) SELECT cast(value as DECIMAL(5, 0)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(5,0)]
                                      1 - columns: ['123' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(5,0)]
                                        VirtualRecord
                                          functions: ['123']
                                            long_sequence count: 1
                                    """);

                    // Expression should be constant folded
                    assertQuery("SELECT cast('1' as DECIMAL(5, 2))")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------
                                    | Id | Operation       | Table         | Workers |
                                    --------------------------------------------------
                                    |  0 | Projection      |               |       1 |
                                    |  1 | └─Function Scan | long_sequence |       1 |
                                    --------------------------------------------------
                                    
                                      0 - columns: [DECIMAL(5,2) constant AS cast]
                                      1 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [1.00]
                                        long_sequence count: 1
                                    """);
                }
        );
    }

    @Test
    public void testCastExplainsForDifferentDecimalTypes() throws Exception {
        assertMemoryLeak(
                () -> {
                    // DECIMAL8 (uses CastStrToDecimalFunctionFactory)
                    assertQuery("WITH data AS (SELECT '99' AS value) SELECT cast(value as DECIMAL(2)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(2,0)]
                                      1 - columns: ['99' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(2,0)]
                                        VirtualRecord
                                          functions: ['99']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL16
                    assertQuery("WITH data AS (SELECT '9999' AS value) SELECT cast(value as DECIMAL(4)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(4,0)]
                                      1 - columns: ['9999' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(4,0)]
                                        VirtualRecord
                                          functions: ['9999']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL32
                    assertQuery("WITH data AS (SELECT '999999999' AS value) SELECT cast(value as DECIMAL(9)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(9,0)]
                                      1 - columns: ['999999999' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(9,0)]
                                        VirtualRecord
                                          functions: ['999999999']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL64
                    assertQuery("WITH data AS (SELECT '999999999999999999' AS value) SELECT cast(value as DECIMAL(18)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(18,0)]
                                      1 - columns: ['999999999999999999' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(18,0)]
                                        VirtualRecord
                                          functions: ['999999999999999999']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL128
                    assertQuery("WITH data AS (SELECT '9223372036854775807' AS value) SELECT cast(value as DECIMAL(19)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(19,0)]
                                      1 - columns: ['9223372036854775807' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(19,0)]
                                        VirtualRecord
                                          functions: ['9223372036854775807']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL256
                    assertQuery("WITH data AS (SELECT '9223372036854775807' AS value) SELECT cast(value as DECIMAL(40)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(40,0)]
                                      1 - columns: ['9223372036854775807' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(40,0)]
                                        VirtualRecord
                                          functions: ['9223372036854775807']
                                            long_sequence count: 1
                                    """);

                    // DECIMAL8 with scale
                    assertQuery("WITH data AS (SELECT '9' AS value) SELECT cast(value as DECIMAL(2,1)) FROM data")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ----------------------------------------------------
                                    | Id | Operation         | Table         | Workers |
                                    ----------------------------------------------------
                                    |  0 | Projection        |               |       1 |
                                    |  1 | └─Projection      |               |       1 |
                                    |  2 |   └─Function Scan | long_sequence |       1 |
                                    ----------------------------------------------------
                                    
                                      0 - columns: [value::DECIMAL(2,1)]
                                      1 - columns: ['9' AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(2,1)]
                                        VirtualRecord
                                          functions: ['9']
                                            long_sequence count: 1
                                    """);

                    // Constant folding for all decimal types
                    assertQuery("SELECT cast('99' as DECIMAL(2))")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------
                                    | Id | Operation       | Table         | Workers |
                                    --------------------------------------------------
                                    |  0 | Projection      |               |       1 |
                                    |  1 | └─Function Scan | long_sequence |       1 |
                                    --------------------------------------------------
                                    
                                      0 - columns: [DECIMAL(2,0) constant AS cast]
                                      1 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [99]
                                        long_sequence count: 1
                                    """);

                    assertQuery("SELECT cast('9999' as DECIMAL(4))")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------
                                    | Id | Operation       | Table         | Workers |
                                    --------------------------------------------------
                                    |  0 | Projection      |               |       1 |
                                    |  1 | └─Function Scan | long_sequence |       1 |
                                    --------------------------------------------------
                                    
                                      0 - columns: [DECIMAL(4,0) constant AS cast]
                                      1 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [9999]
                                        long_sequence count: 1
                                    """);

                    // Constant folding with scale
                    assertQuery("SELECT cast('9' as DECIMAL(2,1))")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------
                                    | Id | Operation       | Table         | Workers |
                                    --------------------------------------------------
                                    |  0 | Projection      |               |       1 |
                                    |  1 | └─Function Scan | long_sequence |       1 |
                                    --------------------------------------------------
                                    
                                      0 - columns: [DECIMAL(2,1) constant AS cast]
                                      1 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [9.0]
                                        long_sequence count: 1
                                    """);

                    assertQuery("SELECT cast('99' as DECIMAL(4,2))")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    --------------------------------------------------
                                    | Id | Operation       | Table         | Workers |
                                    --------------------------------------------------
                                    |  0 | Projection      |               |       1 |
                                    |  1 | └─Function Scan | long_sequence |       1 |
                                    --------------------------------------------------
                                    
                                      0 - columns: [DECIMAL(4,2) constant AS cast]
                                      1 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [99.00]
                                        long_sequence count: 1
                                    """);
                }
        );
    }

    @Test
    public void testCastExponentAtIntLimits() throws Exception {
        // an exponent near the int limits puts the value out of range of every width, as a constant and at
        // runtime, a zero with more decimal places than the scale included; a zero with a huge positive
        // exponent is zero
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING)");
            execute("INSERT INTO t VALUES ('1e2147483647'), ('-1e2147483647'), ('1e-2147483648'), ('1.5e-2147483647'), ('0e-2147483648')");
            for (String value : new String[]{"1e2147483647", "-1e2147483647", "1e-2147483648", "1.5e-2147483647", "0e-2147483648"}) {
                for (String type : ALL_WIDTHS) {
                    final String error = "inconvertible value: `" + value + "` [STRING -> " + type + "]";
                    assertQuery("select cast('" + value + "' as " + type + ")").fails(12, error);
                    assertQuery("SELECT cast(s AS " + type + ") FROM t WHERE s = '" + value + "'").fails(12, error);
                }
            }
            assertQuery("select cast('0e2147483647' as DECIMAL(10,2)) v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("v\n0.00\n");
        });
    }

    @Test
    public void testCastHighScaleLowPrecision() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('0' as DECIMAL(3,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.00
                                    """);

                    // Any non-zero value should overflow; a one-character literal types as CHAR
                    assertQuery("select cast('1' as DECIMAL(2,2))")
                            .fails(12, "inconvertible value: `1` [CHAR -> DECIMAL(2,2)]");

                    assertQuery("select cast('-1' as DECIMAL(2,2))")
                            .fails(12, "inconvertible value: `-1` [STRING -> DECIMAL(2,2)]");
                }
        );
    }

    @Test
    public void testCastInfinityAndNaN() throws Exception {
        assertMemoryLeak(
                () -> {
                    for (String value : new String[]{"NaN", "Infinity", "-Infinity", "+Infinity"}) {
                        for (String type : ALL_WIDTHS) {
                            assertQuery("select cast('" + value + "' as " + type + ") v, cast('" + value + "' as " + type + ") is null n")
                                    .noLeakCheck()
                                    .expectSize()
                                    .returns("v\tn\n\ttrue\n");

                            assertQuery("WITH data AS (SELECT '" + value + "' value) " +
                                    "SELECT cast(value as " + type + ") v, cast(value as " + type + ") is null n FROM data")
                                    .noLeakCheck()
                                    .expectSize()
                                    .returns("v\tn\n\ttrue\n");
                        }
                    }

                    // only the canonical spellings are recognised
                    assertQuery("select cast('nan' as DECIMAL(10,2))")
                            .fails(12, "inconvertible value: `nan` [STRING -> DECIMAL(10,2)]");

                    assertQuery("select cast('INFINITY' as DECIMAL(10,2))")
                            .fails(12, "inconvertible value: `INFINITY` [STRING -> DECIMAL(10,2)]");
                }
        );
    }

    @Test
    public void testCastInvalidFormat() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('abc' as DECIMAL(5,2))")
                            .fails(12, "inconvertible value: `abc` [STRING -> DECIMAL(5,2)]");

                    assertQuery("select cast('12.34.56' as DECIMAL(5,2))")
                            .fails(12, "inconvertible value: `12.34.56` [STRING -> DECIMAL(5,2)]");

                    assertQuery("select cast('not_a_number' as DECIMAL(10))")
                            .fails(12, "inconvertible value: `not_a_number` [STRING -> DECIMAL(10,0)]");

                    assertQuery("select cast('abc' as DECIMAL(35,2))")
                            .fails(12, "inconvertible value: `abc` [STRING -> DECIMAL(35,2)]");

                    assertQuery("select cast('12.34.56' as DECIMAL(35,2))")
                            .fails(12, "inconvertible value: `12.34.56` [STRING -> DECIMAL(35,2)]");

                    assertQuery("select cast('not_a_number' as DECIMAL(37))")
                            .fails(12, "inconvertible value: `not_a_number` [STRING -> DECIMAL(37,0)]");

                    assertQuery("select cast('abc' as DECIMAL(55,2))")
                            .fails(12, "inconvertible value: `abc` [STRING -> DECIMAL(55,2)]");

                    assertQuery("select cast('12.34.56' as DECIMAL(55,2))")
                            .fails(12, "inconvertible value: `12.34.56` [STRING -> DECIMAL(55,2)]");

                    assertQuery("select cast('not_a_number' as DECIMAL(70))")
                            .fails(12, "inconvertible value: `not_a_number` [STRING -> DECIMAL(70,0)]");
                }
        );
    }

    @Test
    public void testImplicitCastOfColumnFailsOnTextThatSpellsNoDecimal() throws Exception {
        // an UPDATE converts the text of a column it assigns to a DECIMAL column, and fails on text that spells none
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, d DECIMAL(10,2), d128 DECIMAL(30,2), d256 DECIMAL(60,2))");
            execute("INSERT INTO t VALUES ('1.5', NULL, NULL, NULL)");
            execute("UPDATE t SET d = s, d128 = s, d256 = s");
            assertQuery("SELECT d, d128, d256 FROM t").noLeakCheck().expectSize().returns("d\td128\td256\n1.50\t1.50\t1.50\n");
            execute("INSERT INTO t VALUES ('abc', NULL, NULL, NULL)");
            for (String column : new String[]{"d", "d128", "d256"}) {
                assertExceptionNoLeakCheck("UPDATE t SET " + column + " = s", -1, "inconvertible value: `abc` [STRING -> DECIMAL(");
            }
        });
    }

    @Test
    public void testCastLargeScaleValues() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Test with large scale values
                    assertQuery("select cast('1' as DECIMAL(20,10))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    1.0000000000
                                    """);

                    assertQuery("select cast('123' as DECIMAL(21,18))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    123.000000000000000000
                                    """);
                }
        );
    }

    @Test
    public void testCastMaxStringValues() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Max long value to decimal with sufficient precision
                    assertQuery("select cast('9223372036854775807' as DECIMAL(19))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    9223372036854775807
                                    """);

                    // Min long value to decimal with sufficient precision
                    assertQuery("select cast('-9223372036854775807' as DECIMAL(19))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -9223372036854775807
                                    """);

                    // Max long with scale requires higher precision
                    assertQuery("select cast('9223372036854775807' as DECIMAL(21,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    9223372036854775807.00
                                    """);
                }
        );
    }

    @Test
    public void testCastNegativeValues() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('-1' as DECIMAL(2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -1
                                    """);

                    assertQuery("select cast('-123' as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -123.00
                                    """);
                }
        );
    }

    @Test
    public void testCastOverflowDecimal16() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('10000' as DECIMAL(4))")
                            .fails(12, "inconvertible value: `10000` [STRING -> DECIMAL(4,0)]");

                    assertQuery("select cast('-10000' as DECIMAL(4))")
                            .fails(12, "inconvertible value: `-10000` [STRING -> DECIMAL(4,0)]");
                }
        );
    }

    @Test
    public void testCastOverflowDecimal32() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('10000000000' as DECIMAL(9))")
                            .fails(12, "inconvertible value: `10000000000` [STRING -> DECIMAL(9,0)]");

                    assertQuery("select cast('-10000000000' as DECIMAL(9))")
                            .fails(12, "inconvertible value: `-10000000000` [STRING -> DECIMAL(9,0)]");
                }
        );
    }

    @Test
    public void testCastOverflowDecimal8() throws Exception {
        testConstantCastOverflow("128", "inconvertible value: `128` [STRING -> DECIMAL(2,0)]");
        testConstantCastOverflow("-129", "inconvertible value: `-129` [STRING -> DECIMAL(2,0)]");
    }

    @Test
    public void testCastOverflowWithScale() throws Exception {
        assertMemoryLeak(
                () -> {
                    // 100 with scale 2 requires precision of at least 5 (100.00)
                    assertQuery("select cast('100' as DECIMAL(4,2))")
                            .fails(12, "inconvertible value: `100` [STRING -> DECIMAL(4,2)]");

                    // 1000 with scale 3 requires precision of at least 7 (1000.000)
                    assertQuery("select cast('1000' as DECIMAL(5,3))")
                            .fails(12, "inconvertible value: `1000` [STRING -> DECIMAL(5,3)]");
                }
        );
    }

    @Test
    public void testCastSignedStrings() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('+123' as DECIMAL(3))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    123
                                    """);

                    assertQuery("select cast('-456' as DECIMAL(3))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -456
                                    """);

                    assertQuery("select cast('+78.90' as DECIMAL(4,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    78.90
                                    """);

                    assertQuery("select cast('-12.34' as DECIMAL(4,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -12.34
                                    """);
                }
        );
    }

    @Test
    public void testCastStringWithDecimals() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('123.45' as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    123.45
                                    """);

                    assertQuery("select cast('-123.45' as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -123.45
                                    """);

                    assertQuery("select cast('0.00' as DECIMAL(3,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.00
                                    """);

                    assertQuery("select cast('999.999' as DECIMAL(6,3))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    999.999
                                    """);
                }
        );
    }

    @Test
    public void testCastSymbolColumn() throws Exception {
        // a SYMBOL column widens to STRING to reach this factory, so the error names SYMBOL
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym (s SYMBOL)");
            execute("INSERT INTO sym VALUES ('12.34'), (null)");

            assertQuery("SELECT s, cast(s AS DECIMAL(4,2)) d FROM sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\td
                            12.34\t12.34
                            \t
                            """);

            execute("CREATE TABLE sym_bad (s SYMBOL)");
            execute("INSERT INTO sym_bad VALUES ('abc')");

            assertQuery("SELECT cast(s AS DECIMAL(4,2)) FROM sym_bad")
                    .fails(12, "inconvertible value: `abc` [SYMBOL -> DECIMAL(4,2)]");
        });
    }

    @Test
    public void testCastToDecimal128() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('9223372036854775807' as DECIMAL(19))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    9223372036854775807
                                    """);

                    assertQuery("select cast('-9223372036854775807' as DECIMAL(19))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -9223372036854775807
                                    """);

                    assertQuery("select cast(cast(null as string) as DECIMAL(19))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);
                }
        );
    }

    @Test
    public void testCastToDecimal16() throws Exception {
        testConstantCastWithNull("9999", "9999", "DECIMAL(4)");
        testConstantCast("-9999", "-9999", "DECIMAL(4)");
    }

    @Test
    public void testCastToDecimal256() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('9223372036854775807' as DECIMAL(40))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    9223372036854775807
                                    """);

                    assertQuery("select cast('-9223372036854775807' as DECIMAL(40))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -9223372036854775807
                                    """);

                    assertQuery("select cast(cast(null as string) as DECIMAL(40))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);
                }
        );
    }

    @Test
    public void testCastToDecimal32() throws Exception {
        testConstantCastWithNull("999999999", "999999999", "DECIMAL(9)");
        testConstantCast("-999999999", "-999999999", "DECIMAL(9)");
    }

    @Test
    public void testCastToDecimal64() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('999999999999999999' as DECIMAL(18))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    999999999999999999
                                    """);

                    assertQuery("select cast('-999999999999999999' as DECIMAL(18))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -999999999999999999
                                    """);

                    assertQuery("select cast(cast(null as string) as DECIMAL(18))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);
                }
        );
    }

    @Test
    public void testCastToDecimal8() throws Exception {
        testConstantCastWithNull("99", "99", "DECIMAL(2)");
        testConstantCast("-99", "-99", "DECIMAL(2)");
    }

    @Test
    public void testCastWithScale() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Cast '123' to DECIMAL(5,2) should result in 123.00
                    assertQuery("select cast('123' as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    123.00
                                    """);

                    // Cast '99' to DECIMAL(4,2) should result in 99.00
                    assertQuery("select cast('99' as DECIMAL(4,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    99.00
                                    """);

                    // Cast '-99' to DECIMAL(4,2) should result in -99.00
                    assertQuery("select cast('-99' as DECIMAL(4,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -99.00
                                    """);

                    // Cast '0' to DECIMAL(5,3) should result in 0.000
                    assertQuery("select cast('0' as DECIMAL(5,3))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.000
                                    """);
                }
        );
    }

    @Test
    public void testCastZeroWithDifferentScales() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('0' as DECIMAL(5,0))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0
                                    """);

                    assertQuery("select cast('0' as DECIMAL(5,1))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.0
                                    """);

                    assertQuery("select cast('0' as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.00
                                    """);

                    assertQuery("select cast('0' as DECIMAL(5,3))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.000
                                    """);
                }
        );
    }

    @Test
    public void testRuntimeCastOverflowScaled() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Runtime overflow for DECIMAL(4,2) - max value is 99.99
                    assertQuery("WITH data AS (SELECT '100' AS value) SELECT cast(value as DECIMAL(4,2)) FROM data")
                            .fails(49, "inconvertible value: `100` [STRING -> DECIMAL(4,2)]");

                    // Runtime overflow for DECIMAL(5,3) - max value is 99.999
                    assertQuery("WITH data AS (SELECT '100' AS value) SELECT cast(value as DECIMAL(5,3)) FROM data")
                            .fails(49, "inconvertible value: `100` [STRING -> DECIMAL(5,3)]");

                    // Runtime overflow for DECIMAL(32,2)
                    assertQuery("WITH data AS (SELECT '1000000000000000000000000000000' AS value) SELECT cast(value as DECIMAL(32,2)) FROM data")
                            .fails(77, "inconvertible value: `1000000000000000000000000000000` [STRING -> DECIMAL(32,2)]");

                    // Runtime overflow for DECIMAL(62,2)
                    assertQuery("WITH data AS (SELECT '1000000000000000000000000000000000000000000000000000000000000' AS value) SELECT cast(value as DECIMAL(62,2)) FROM data")
                            .fails(107, "inconvertible value: `1000000000000000000000000000000000000000000000000000000000000` [STRING -> DECIMAL(62,2)]");
                }
        );
    }

    @Test
    public void testRuntimeCastOverflowUnscaled() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Runtime overflow for DECIMAL(2)
                    assertQuery("WITH data AS (SELECT '128' AS value) SELECT cast(value as DECIMAL(2)) FROM data")
                            .fails(49, "inconvertible value: `128` [STRING -> DECIMAL(2,0)]");

                    // Runtime overflow for DECIMAL(4)
                    assertQuery("WITH data AS (SELECT '10000' AS value) SELECT cast(value as DECIMAL(4)) FROM data")
                            .fails(51, "inconvertible value: `10000` [STRING -> DECIMAL(4,0)]");
                }
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal128() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '92233720368547758' value UNION ALL SELECT '-92233720368547758' UNION ALL SELECT '12345678901234567' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(19,2)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                92233720368547758\t92233720368547758.00
                                -92233720368547758\t-92233720368547758.00
                                12345678901234567\t12345678901234567.00
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal16() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '99' value UNION ALL SELECT '-99' UNION ALL SELECT '12' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(4,2)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                99\t99.00
                                -99\t-99.00
                                12\t12.00
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal256() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '92233720368547758' value UNION ALL SELECT '-92233720368547758' UNION ALL SELECT '12345678901234567' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(40,10)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                92233720368547758\t92233720368547758.0000000000
                                -92233720368547758\t-92233720368547758.0000000000
                                12345678901234567\t12345678901234567.0000000000
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal32() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '999999' value UNION ALL SELECT '-999999' UNION ALL SELECT '123456' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(9,3)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                999999\t999999.000
                                -999999\t-999999.000
                                123456\t123456.000
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal64() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '999999999999' value UNION ALL SELECT '-999999999999' UNION ALL SELECT '123456789012' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(18,6)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                999999999999\t999999999999.000000
                                -999999999999\t-999999999999.000000
                                123456789012\t123456789012.000000
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastScaledDecimal8() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '9' value UNION ALL SELECT '-9' UNION ALL SELECT '0' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(2,1)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                9\t9.0
                                -9\t-9.0
                                0\t0.0
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal128() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '9223372036854775807' value UNION ALL SELECT '-9223372036854775807' UNION ALL SELECT '1234567890123456789' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(19)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                9223372036854775807\t9223372036854775807
                                -9223372036854775807\t-9223372036854775807
                                1234567890123456789\t1234567890123456789
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal16() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '9999' value UNION ALL SELECT '-9999' UNION ALL SELECT '1234' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(4)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                9999\t9999
                                -9999\t-9999
                                1234\t1234
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal256() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '9223372036854775807' value UNION ALL SELECT '-9223372036854775807' UNION ALL SELECT '1234567890123456789' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(40)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                9223372036854775807\t9223372036854775807
                                -9223372036854775807\t-9223372036854775807
                                1234567890123456789\t1234567890123456789
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal32() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '999999999' value UNION ALL SELECT '-999999999' UNION ALL SELECT '123456789' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(9)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                999999999\t999999999
                                -999999999\t-999999999
                                123456789\t123456789
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal64() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("WITH data AS (SELECT '999999999999999999' value UNION ALL SELECT '-999999999999999999' UNION ALL SELECT '123456789012345678' UNION ALL SELECT null) " +
                        "SELECT value, cast(value as DECIMAL(18)) as decimal_value FROM data")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                value\tdecimal_value
                                999999999999999999\t999999999999999999
                                -999999999999999999\t-999999999999999999
                                123456789012345678\t123456789012345678
                                \t
                                """)
        );
    }

    @Test
    public void testRuntimeCastUnscaledDecimal8() throws Exception {
        testRuntimeCast(
                new String[]{"99", "-99", "0", null},
                new String[]{"99", "-99", "0", null}
        );
    }

    private void testConstantCast(String inputString, String expectedOutput, String targetType) throws Exception {
        assertMemoryLeak(
                () -> assertQuery("select cast('" + inputString + "' as " + targetType + ")")
                        .noLeakCheck()
                        .expectSize()
                        .returns("cast\n" + expectedOutput + "\n")
        );
    }

    private void testConstantCastOverflow(String inputString, String expectedErrorFragment) throws Exception {
        assertMemoryLeak(
                () -> assertQuery("select cast('" + inputString + "' as " + "DECIMAL(2)" + ")")
                        .fails(12, expectedErrorFragment)
        );
    }

    private void testConstantCastWithNull(String inputString, String expectedOutput, String targetType) throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("select cast('" + inputString + "' as " + targetType + ")")
                            .noLeakCheck()
                            .expectSize()
                            .returns("cast\n" + expectedOutput + "\n");
                    assertQuery("select cast(cast(null as string) as " + targetType + ")")
                            .noLeakCheck()
                            .expectSize()
                            .returns("cast\n\n");
                }
        );
    }

    private void testRuntimeCast(String[] inputValues, String[] expectedOutputs) throws Exception {
        assertMemoryLeak(
                () -> {
                    StringBuilder query = new StringBuilder("WITH data AS (");
                    for (int i = 0; i < inputValues.length; i++) {
                        if (i > 0) query.append(" UNION ALL ");
                        if (inputValues[i] == null) {
                            query.append("SELECT null");
                        } else {
                            query.append("SELECT '").append(inputValues[i]).append("'");
                        }
                        query.append(" value");
                    }
                    query.append(") SELECT value, cast(value as ").append("DECIMAL(2)").append(") as decimal_value FROM data");

                    StringBuilder expected = new StringBuilder("value\tdecimal_value\n");
                    for (int i = 0; i < inputValues.length; i++) {
                        expected.append(inputValues[i] == null ? "" : inputValues[i])
                                .append("\t")
                                .append(expectedOutputs[i] == null ? "" : expectedOutputs[i])
                                .append("\n");
                    }

                    assertQuery(query.toString())
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns(expected.toString());
                }
        );
    }
}