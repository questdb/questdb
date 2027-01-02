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

package io.questdb.test.griffin.engine.functions.rnd;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.rnd.RndSymbolZipfNFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RndSymbolZipfNFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testBasicFunction() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(5, 1.5) as testCol
                  from long_sequence(100)
                )
                """);

        // Should return all 5 symbols, but with different frequencies (sym0 most common)
        assertQuery("""
                select testCol, count() as cnt from abc order by 1
                """)
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol	cnt
                        sym0	53
                        sym1	20
                        sym2	12
                        sym3	9
                        sym4	6
                        """);
    }

    @Test
    public void testCountsSkewedToFirstSymbol() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(5, 2.0) as testCol
                  from long_sequence(1000)
                )
                """);

        // The first symbol should have significantly more occurrences
        assertQuery("select testCol, count() as cnt from abc order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol\tcnt
                        sym0\t666
                        sym1\t185
                        sym2\t76
                        sym3\t49
                        sym4\t24
                        """);
    }

    @Test
    public void testExplainPlan() throws Exception {
        assertQuery("select rnd_symbol_zipf(10, 1.5) from long_sequence(100)")
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation       | Table         | Workers |
                        --------------------------------------------------
                        |  0 | Projection      |               |       1 |
                        |  1 | └─Function Scan | long_sequence |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rnd_symbol_zipf(10, 1.5)]
                          1 - count: 100
                        """)
                .assertsPlan("""
                        VirtualRecord
                          functions: [rnd_symbol_zipf(10,1.5)]
                            long_sequence count: 100
                        """);
    }

    @Test
    public void testExplainPlanLowAlpha() throws Exception {
        assertQuery("select rnd_symbol_zipf(3, 0.5) from long_sequence(10)")
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation       | Table         | Workers |
                        --------------------------------------------------
                        |  0 | Projection      |               |       1 |
                        |  1 | └─Function Scan | long_sequence |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rnd_symbol_zipf(3, 0.5)]
                          1 - count: 10
                        """)
                .assertsPlan("""
                        VirtualRecord
                          functions: [rnd_symbol_zipf(3,0.5)]
                            long_sequence count: 10
                        """);
    }

    @Test
    public void testExplainPlanTwoSymbols() throws Exception {
        assertQuery("select rnd_symbol_zipf(2, 2.0) from long_sequence(5)")
                .withBatchPlan("""
                        --------------------------------------------------
                        | Id | Operation       | Table         | Workers |
                        --------------------------------------------------
                        |  0 | Projection      |               |       1 |
                        |  1 | └─Function Scan | long_sequence |       1 |
                        --------------------------------------------------
                        
                          0 - columns: [rnd_symbol_zipf(2, 2.0)]
                          1 - count: 5
                        """)
                .assertsPlan("""
                        VirtualRecord
                          functions: [rnd_symbol_zipf(2,2.0)]
                            long_sequence count: 5
                        """);
    }

    @Test
    public void testHighAlphaConcentration() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(5, 5.0) as testCol
                  from long_sequence(100)
                )
                """);

        // With alpha=5.0, sym0 should dominate
        assertQuery("select testCol, count() as cnt from abc order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol\tcnt
                        sym0\t98
                        sym1\t2
                        """);
    }

    @Test
    public void testInsufficientArgs() throws Exception {
        // Need exactly 2 arguments: symbol count and alpha
        assertQuery("select rnd_symbol_zipf(10) as testCol from long_sequence(10)")
                .fails(7, "expected at least 2 arguments: symbol list and alpha parameter");
    }

    @Test
    public void testLargeSymbolCount() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(1000, 2.0) as testCol
                  from long_sequence(10000)
                )
                """);

        // Verify we get multiple distinct symbols and first symbol is most common
        assertQuery("""
                select testCol, count() as cnt from abc order by 2 desc limit 1
                """)
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol	cnt
                        sym0	6078
                        """);
    }

    @Test
    public void testLowAlphaModerateDist() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(5, 0.5) as testCol
                  from long_sequence(100)
                )
                """);

        // With alpha=0.5, distribution should be more even
        assertQuery("select testCol, count() as cnt from abc order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol\tcnt
                        sym0\t26
                        sym1\t22
                        sym2\t20
                        sym3\t14
                        sym4\t18
                        """);
    }

    @Test
    public void testNanAlpha() throws Exception {
        assertQuery("select rnd_symbol_zipf(1_000_000, nan)")
                .fails(23, "non-null value expected");
    }

    @Test
    public void testNegativeAlpha() throws Exception {
        assertQuery("select rnd_symbol_zipf(5, -1.0) as testCol from long_sequence(10)")
                .fails(26, "alpha must be positive");
    }

    @Test
    public void testNegativeSymbolCount() throws Exception {
        assertQuery("select rnd_symbol_zipf(-5, 1.5) as testCol from long_sequence(10)")
                .fails(23, "symbol count must be positive");
    }

    @Test
    public void testTwoSymbols() throws Exception {
        execute("""
                create table abc as (
                  select rnd_symbol_zipf(2, 1.0) as testCol
                  from long_sequence(100)
                )
                """);

        assertQuery("select testCol, count() as cnt from abc order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        testCol\tcnt
                        sym0\t63
                        sym1\t37
                        """);
    }

    @Test
    public void testValueAndValueBAreIndependent() throws Exception {
        // A consumer that resolves two keys through one dictionary holds the A and B views at
        // once, e.g. lag() over the argument's own table; valueBOf() must not reuse the A view.
        final ObjList<Function> args = new ObjList<>();
        args.add(IntConstant.newInstance(4));
        args.add(DoubleConstant.newInstance(1.5));
        final IntList argPositions = new IntList();
        argPositions.add(0);
        argPositions.add(0);
        try (Function func = new RndSymbolZipfNFunctionFactory().newInstance(0, args, argPositions, configuration, sqlExecutionContext)) {
            final SymbolTable table = (SymbolFunction) func;
            final CharSequence a = table.valueOf(0);
            final CharSequence b = table.valueBOf(1);
            TestUtils.assertEquals("sym0", a);
            TestUtils.assertEquals("sym1", b);
            Assert.assertNull(table.valueBOf(SymbolTable.VALUE_IS_NULL));
        }
    }

    @Test
    public void testZeroAlpha() throws Exception {
        assertQuery("select rnd_symbol_zipf(5, 0.0) as testCol from long_sequence(10)")
                .fails(26, "alpha must be positive");
    }

    @Test
    public void testZeroSymbolCount() throws Exception {
        assertQuery("select rnd_symbol_zipf(0, 1.5) as testCol from long_sequence(10)")
                .fails(23, "symbol count must be positive");
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new RndSymbolZipfNFunctionFactory();
    }
}
