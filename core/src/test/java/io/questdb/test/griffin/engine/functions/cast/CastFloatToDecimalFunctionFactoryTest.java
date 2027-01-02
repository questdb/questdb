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

public class CastFloatToDecimalFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testCastExplains() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Runtime cast
                    assertQuery("WITH data AS (SELECT 123.45f AS value) SELECT cast(value as DECIMAL(5, 2)) FROM data")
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
                                      1 - columns: [123.45 AS value]
                                      2 - count: 1
                                    """)
                            .assertsPlan("""
                                    VirtualRecord
                                      functions: [value::DECIMAL(5,2)]
                                        VirtualRecord
                                          functions: [123.44999694824219f]
                                            long_sequence count: 1
                                    """);

                    // Constant folding
                    assertQuery("SELECT cast(123.45f as DECIMAL(5, 2))")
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
                                      functions: [123.45]
                                        long_sequence count: 1
                                    """);
                }
        );
    }

    @Test
    public void testCastInfinityAndNaN() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Cast positive infinity should return NULL
                    assertQuery("select cast(cast('Infinity' as float) as DECIMAL(10,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);

                    // Cast negative infinity should return NULL
                    assertQuery("select cast(cast('-Infinity' as float) as DECIMAL(10,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);

                    // Cast NaN should return NULL
                    assertQuery("select cast(cast('NaN' as float) as DECIMAL(10,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    
                                    """);
                }
        );
    }

    @Test
    public void testCastNull() throws Exception {
        assertMemoryLeak(
                () -> assertQuery("select cast(cast(null as float) as DECIMAL(10,2))")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                cast
                                
                                """)
        );
    }

    @Test
    public void testCastPrecisionValidation() throws Exception {
        assertMemoryLeak(
                () -> {
                    // 1000.0 requires precision 5 (4 digits + 1 for scale) but only precision 4 allowed
                    assertQuery("select cast(1000.0f as DECIMAL(4,2))")
                            .fails(12, "decimal '1000.0f' requires precision of 6 but is limited to 4");

                    // 99999.0 should overflow DECIMAL(4)
                    assertQuery("select cast(99999.0f" +
                            " as DECIMAL(4,0))")
                            .fails(12, "decimal '99999.0f' requires precision of 5 but is limited to 4");
                }
        );
    }

    @Test
    public void testCastScaleValidation() throws Exception {
        assertMemoryLeak(
                () -> {
                    // This should fail because 123.456 has 3 decimal places but target scale is 2
                    assertQuery("select cast(123.456f as DECIMAL(5,2))")
                            .fails(12, "decimal '123.456f' has 3 decimal places but scale is limited to 2");

                    // This should fail because 0.001 has 3 decimal places but target scale is 2
                    assertQuery("select cast(0.001f as DECIMAL(4,2))")
                            .fails(12, "decimal '0.001f' has 3 decimal places but scale is limited to 2");
                }
        );
    }

    @Test
    public void testCastSimpleValues() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Simple positive double
                    assertQuery("select cast(123.45f as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    123.45
                                    """);

                    // Simple negative double
                    assertQuery("select cast(-123.45f as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    -123.45
                                    """);

                    // Zero
                    assertQuery("select cast(0.0f as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    0.00
                                    """);

                    // Integer value with scale
                    assertQuery("select cast(100.0f as DECIMAL(5,2))")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    cast
                                    100.00
                                    """);
                }
        );
    }

    @Test
    public void testLossy() throws Exception {
        assertMemoryLeak(() -> {
            // We allow lossy casts from double to decimal when it is explicit
            assertQuery("WITH data AS (SELECT 123.456f AS value) SELECT cast(value as DECIMAL(5,2)) FROM data")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            cast
                            123.45
                            """);
        });
    }

    @Test
    public void testRuntimeCast() throws Exception {
        assertMemoryLeak(
                () -> {
                    // Runtime cast from float column
                    assertQuery("""
                            WITH data AS (
                             SELECT 123.45f value UNION ALL
                             SELECT -67.89f UNION ALL
                             SELECT 0.0f UNION ALL
                             SELECT cast('NaN' as float)
                            )
                            SELECT value, cast(value as DECIMAL(5,2)) as decimal_value FROM data
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    value\tdecimal_value
                                    123.45\t123.45
                                    -67.89\t-67.89
                                    0.0\t0.00
                                    null\t
                                    """);

                    // Runtime cast from float column
                    assertQuery("""
                            WITH data AS (
                             SELECT 123.45f value UNION ALL
                             SELECT -67.89f UNION ALL
                             SELECT 0.0f UNION ALL
                             SELECT cast('NaN' as float)
                            )
                            SELECT value, cast(value as DECIMAL(25,2)) as decimal_value FROM data
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    value\tdecimal_value
                                    123.45\t123.45
                                    -67.89\t-67.89
                                    0.0\t0.00
                                    null\t
                                    """);

                    // Runtime cast from float column
                    assertQuery("""
                            WITH data AS (
                             SELECT 123.45f value UNION ALL
                             SELECT -67.89f UNION ALL
                             SELECT 0.0f UNION ALL
                             SELECT cast('NaN' as float)
                            )
                            SELECT value, cast(value as DECIMAL(55,2)) as decimal_value FROM data
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    value\tdecimal_value
                                    123.45\t123.45
                                    -67.89\t-67.89
                                    0.0\t0.00
                                    null\t
                                    """);
                }
        );
    }

    @Test
    public void testRuntimeOverflows() throws Exception {
        assertMemoryLeak(
                () -> {
                    assertQuery("with data as (select 1e30f v) select cast(v as decimal(10,2)) from data")
                            .fails(42, "inconvertible value: `1.0E30` [FLOAT -> DECIMAL(10,2)]");

                    assertQuery("with data as (select -1e30f v) select cast(v as decimal(24,2)) from data")
                            .fails(43, "inconvertible value: `-1.0E30` [FLOAT -> DECIMAL(24,2)]");

                    assertQuery("with data as (select 1e36f v) select cast(v as decimal(42,12)) from data")
                            .fails(42, "inconvertible value: `1.0E36` [FLOAT -> DECIMAL(42,12)]");
                }
        );

    }
}