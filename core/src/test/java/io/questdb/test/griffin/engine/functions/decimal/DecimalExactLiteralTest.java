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

package io.questdb.test.griffin.engine.functions.decimal;

import io.questdb.PropertyKey;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * A literal spelled as a plain decimal number, such as {@code 0.05}, reads as the DECIMAL it spells where it meets a
 * DECIMAL, as SQL reads an exact numeric literal, and as a DOUBLE everywhere else. BETWEEN compares DECIMAL values
 * with bounds in either order, as it compares timestamps.
 */
public class DecimalExactLiteralTest extends AbstractCairoTest {
    // x is a DECIMAL64, w a DECIMAL128, z a DECIMAL256 and b a DECIMAL8
    private static final String DDL = """
            CREATE TABLE d AS (
                SELECT 0.05m::DECIMAL(15,2) x, 1.2345m::DECIMAL(30,4) w, 0.0000000001m::DECIMAL(60,10) z, 0.5m::DECIMAL(2,1) b, 5 i, 0.05 f
                UNION ALL SELECT 0.06m::DECIMAL(15,2), -2.5m::DECIMAL(30,4), 3.1415926535m::DECIMAL(60,10), -0.5m::DECIMAL(2,1), 6, 0.06
                UNION ALL SELECT 0.08m::DECIMAL(15,2), 100m::DECIMAL(30,4), -1m::DECIMAL(60,10), 9.9m::DECIMAL(2,1), 8, 0.08
                UNION ALL SELECT NULL::DECIMAL(15,2), NULL::DECIMAL(30,4), NULL::DECIMAL(60,10), NULL::DECIMAL(2,1), NULL::INT, NULL::DOUBLE
            )""";

    @Test
    public void testApproximateLiteralStaysDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            assertException("SELECT x FROM d WHERE x > 1e-2", 24, "there is no matching operator `>` with the argument types: DECIMAL(15,2) > DOUBLE");
            // more digits than a DECIMAL holds
            assertException("SELECT x FROM d WHERE x > 0." + "1".repeat(77), 24, "there is no matching operator `>` with the argument types: DECIMAL(15,2) > DOUBLE");
            // a DOUBLE column never converts to DECIMAL
            assertException("SELECT x FROM d WHERE x > f", 24, "there is no matching operator `>` with the argument types: DECIMAL(15,2) > DOUBLE");
        });
    }

    @Test
    public void testArithmeticOfExactNumbersStaysExact() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            // as doubles 0.06 - 0.01 is 0.049999999999999996 and 0.01 + 0.02 * 2 is 0.05000000000000001
            assertBetween("x = 0.06 - 0.01", "x\n0.05\n");
            assertBetween("x = 0.01 + 0.02 * 2", "x\n0.05\n");
            assertBetween("x = 0.025 * 2", "x\n0.05\n");
            assertBetween("x = 1 - 0.95", "x\n0.05\n");
            assertBetween("x = 0.98 - 1 + 0.1", "x\n0.08\n");
            assertBetween("x = -(-0.05)", "x\n0.05\n");
            assertBetween("x BETWEEN 0.06 - 0.01 AND 0.06 + 0.01", "x\n0.05\n0.06\n");
            // a quotient is approximate
            assertException("SELECT x FROM d WHERE x = 0.1 / 2", 24, "there is no matching operator `=` with the argument types: DECIMAL(15,2) = DOUBLE");
            // integer operands of every width
            assertBetween("x = 0.01 * 5::BYTE", "x\n0.05\n");
            assertBetween("x = 0.01 * 5::SHORT", "x\n0.05\n");
            assertBetween("x = 0.00000000001 * 5_000_000_000", "x\n0.05\n");
            // folds that are not exact arithmetic of exact numbers
            final String mismatch = "there is no matching operator `=` with the argument types: DECIMAL(15,2) = DOUBLE";
            assertException("SELECT x FROM d WHERE x = abs(-0.05)", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 0.05::DOUBLE", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = -(5e-2)", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 0.04 + 1e-2", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 1e-2 + 0.04", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 0.04 + '0.01'", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 0.05 + NULL::INT", 24, mismatch);
            // NULL propagation folds an operation that reads a column, which is no exact number either
            assertException("SELECT x FROM d WHERE x = i - NULL::DOUBLE", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = NULL::DOUBLE * i", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = 0.05 * 1::FLOAT", 24, mismatch);
            assertException("SELECT x FROM d WHERE x = least(0.05, 0.06, 0.07)", 24, mismatch);
            // 2e36 * 1e40 = 2e76 fits the 256 bits of a decimal but not its 76 digits
            final String twoE76 = "SELECT x FROM d WHERE x < " + "2" + "0".repeat(36) + ".0 * 1" + "0".repeat(40) + ".0";
            assertException(twoE76, twoE76.lastIndexOf('*'), "decimal overflow: the exact value of the constant needs more than 76 digits");
            final String big = "9".repeat(38) + ".0";
            // the product of the first two fits, the second product overflows
            final String overflow = "SELECT x FROM d WHERE x < " + big + " * " + big + " * " + big;
            assertException(overflow, overflow.lastIndexOf('*'), "decimal overflow: the exact value of the constant needs more than 76 digits");
            // the first product overflows, and the error points at it rather than at the outer operation
            final String wide = "9".repeat(40) + ".0";
            final String first = "SELECT x FROM d WHERE x < " + wide + " * " + wide + " * 1";
            assertException(first, first.indexOf('*'), "decimal overflow: the exact value of the constant needs more than 76 digits");
        });
    }

    @Test
    public void testNullPropagationFoldOfAColumnStaysDouble() throws Exception {
        // i - NULL::DOUBLE folds to a DOUBLE NULL that reads the column i, which no overload reads as exact; QuestDB
        // compares NULL as false, where DuckDB gives NULL
        assertQuery("SELECT i, 5 > (i - NULL::DOUBLE) a, f < (-(i * NULL::DOUBLE)) b FROM d")
                .ddl(DDL)
                .expectSize()
                .returns("""
                        i\ta\tb
                        5\tfalse\tfalse
                        6\tfalse\tfalse
                        8\tfalse\tfalse
                        null\tfalse\tfalse
                        """);
    }

    @Test
    public void testBetweenDecimalBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            assertBetween("x BETWEEN 0.05 AND 0.07", "x\n0.05\n0.06\n");
            assertBetween("x BETWEEN 0.07 AND 0.05", "x\n0.05\n0.06\n");
            assertBetween("x BETWEEN 0.06 AND 0.06", "x\n0.06\n");
            assertBetween("x BETWEEN 0.051 AND 0.059", "x\n");
            assertBetween("x BETWEEN -0.1 AND 0.06", "x\n0.05\n0.06\n");
            assertBetween("x BETWEEN 0.05m AND 0.0600m", "x\n0.05\n0.06\n");
            assertBetween("x BETWEEN NULL AND 0.06", "x\n");
            assertBetween("x BETWEEN 0.05 AND NULL", "x\n");
            assertBetween("x BETWEEN x AND x", "x\n0.05\n0.06\n0.08\n");
            assertBetween("w BETWEEN -2.5 AND 1.2345", "x\n0.05\n0.06\n");
            assertBetween("z BETWEEN 3.1415926535 AND 0.0000000001", "x\n0.05\n0.06\n");
            assertBetween("b BETWEEN 9.9 AND 0.5", "x\n0.05\n0.08\n");
        });
    }

    @Test
    public void testBetweenRowBounds() throws Exception {
        // the bounds of each row in either order: 1e-10 and 0.5, 3.14... and -0.5, -1 and 9.9
        assertQuery("SELECT x, x BETWEEN z AND b inside, x BETWEEN w AND b outside FROM d")
                .ddl(DDL)
                .expectSize()
                .onBothEngines()
                .returns("""
                        x\tinside\toutside
                        0.05\ttrue\tfalse
                        0.06\ttrue\tfalse
                        0.08\ttrue\tfalse
                        \tfalse\tfalse
                        """);
    }

    @Test
    public void testBetweenNullRowBounds() throws Exception {
        assertQuery("SELECT x BETWEEN lo AND hi r FROM n")
                .ddl("""
                        CREATE TABLE n AS (
                            SELECT 1m::DECIMAL(5,2) x, NULL::DECIMAL(5,2) lo, 2m::DECIMAL(5,2) hi
                            UNION ALL SELECT 1m::DECIMAL(5,2), 0m::DECIMAL(5,2), NULL::DECIMAL(5,2)
                            UNION ALL SELECT 1m::DECIMAL(5,2), 0m::DECIMAL(5,2), 2m::DECIMAL(5,2)
                            UNION ALL SELECT NULL::DECIMAL(5,2), 0m::DECIMAL(5,2), 2m::DECIMAL(5,2)
                        )""")
                .expectSize()
                .onBothEngines()
                .returns("r\nfalse\nfalse\ntrue\nfalse\n");
    }

    @Test
    public void testBetweenPlans() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            assertQuery("SELECT x FROM d WHERE x BETWEEN 0.07 AND 0.05")
                    .noLeakCheck()
                    .assertsPlanContaining("filter: x between 0.05 and 0.07");
            assertQuery("SELECT x FROM d WHERE x BETWEEN z AND b")
                    .noLeakCheck()
                    .assertsPlanContaining("filter: x between z and b");
            assertBetween("x BETWEEN 0.05 AND w", "x\n0.05\n0.08\n");
        });
    }

    @Test
    public void testLegacyPlannerBetweenNullBound() throws Exception {
        // the legacy planner builds the function without binding the call first
        assertMemoryLeak(() -> {
            execute(DDL);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            assertQuery("SELECT x FROM d WHERE x BETWEEN NULL::DECIMAL(5,2) AND 0.06m")
                    .noLeakCheck()
                    .returns("x\n");
            assertQuery("SELECT x FROM d WHERE x BETWEEN 0.06m AND NULL::DECIMAL(5,2)")
                    .noLeakCheck()
                    .returns("x\n");
            assertQuery("SELECT x FROM d WHERE x BETWEEN 0.06m AND 0.05m")
                    .noLeakCheck()
                    .returns("x\n0.05\n0.06\n");
        });
    }

    @Test
    public void testDeclaredLiteralStaysExact() throws Exception {
        assertQuery("DECLARE @lo := 0.06 - 0.01, @hi := 0.07 SELECT x FROM d WHERE x BETWEEN @lo AND @hi AND x <> @hi")
                .ddl(DDL)
                .onBothEngines()
                .returns("x\n0.05\n0.06\n");
    }

    @Test
    public void testDoubleOverloadsKeepTheirLiterals() throws Exception {
        assertQuery("SELECT i * 0.05 a, f * 0.5 b, 0.05 * 0.07 c, typeof(i * 0.05) t FROM d")
                .ddl(DDL)
                .expectSize()
                .onBothEngines()
                .returns("""
                        a\tb\tc\tt
                        0.25\t0.025\t0.0035000000000000005\tDOUBLE
                        0.30000000000000004\t0.03\t0.0035000000000000005\tDOUBLE
                        0.4\t0.04\t0.0035000000000000005\tDOUBLE
                        null\tnull\t0.0035000000000000005\tDOUBLE
                        """);
    }

    @Test
    public void testIntegerBetweenIsUnchanged() throws Exception {
        assertQuery("SELECT i FROM d WHERE i BETWEEN 6 AND 5")
                .ddl(DDL)
                .onBothEngines()
                .returns("i\n5\n6\n");
    }

    @Test
    public void testLiteralArithmeticStaysExact() throws Exception {
        assertQuery("SELECT x * 2.5 a, 100.00 * x b, x + 0.5 c, x - 0.005 d, x * -2.5 e FROM d")
                .ddl(DDL)
                .expectSize()
                .onBothEngines()
                .returns("""
                        a\tb\tc\td\te
                        0.125\t5.00\t0.55\t0.045\t-0.125
                        0.150\t6.00\t0.56\t0.055\t-0.150
                        0.200\t8.00\t0.58\t0.075\t-0.200
                        \t\t\t\t
                        """);
    }

    @Test
    public void testLiteralComparesExactly() throws Exception {
        assertMemoryLeak(() -> {
            execute(DDL);
            assertBetween("x >= 0.05 AND x < 0.08", "x\n0.05\n0.06\n");
            assertBetween("x = 0.050", "x\n0.05\n");
            assertBetween("x > -0.05", "x\n0.05\n0.06\n0.08\n");
            assertBetween("w < -2.4999", "x\n0.06\n");
            assertBetween("z = 0.0000000001", "x\n0.05\n");
            // NULL differs from every value
            assertBetween("b <> 0.5", "x\n0.06\n0.08\n\n");
            assertBetween("0.06 <= x", "x\n0.06\n0.08\n");
        });
    }

    @Test
    public void testLiteralKeepsDigitsADoubleLoses() throws Exception {
        // 0.10000000000000001 and 0.1 are the same double, but different decimals
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e AS (SELECT 0.10000000000000001m::DECIMAL(20,17) v UNION ALL SELECT 0.1m::DECIMAL(20,17))");
            assertQuery("SELECT v FROM e WHERE v = 0.10000000000000001")
                    .onBothEngines()
                    .returns("v\n0.10000000000000001\n");
            assertQuery("SELECT v FROM e WHERE v = 0.1")
                    .onBothEngines()
                    .returns("v\n0.10000000000000000\n");
        });
    }

    private void assertBetween(String predicate, String expected) throws Exception {
        assertQuery("SELECT x FROM d WHERE " + predicate)
                .noLeakCheck()
                .onBothEngines()
                .returns(expected);
    }
}
