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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class FunctionComplexityTest extends AbstractCairoTest {

    @Test
    public void testAddComplexityOverflowCap() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(Function.COMPLEXITY_MAX, 100);
            Assert.assertEquals(Function.COMPLEXITY_MAX, result);
        });
    }

    @Test
    public void testAddComplexitySum() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(3, 5);
            Assert.assertEquals(8, result);
        });
    }

    @Test
    public void testCastAddsComplexity() throws Exception {
        assertMemoryLeak(() -> {
            // a::DOUBLE on a column has complexity COMPLEXITY_CAST + COMPLEXITY_COLUMN = 4,
            // which exceeds default threshold (3) and triggers materialization
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts)");
            assertQuery("SELECT a::DOUBLE AS x FROM t ORDER BY x")
                    .noLeakCheck()
                    .assertsPlan("""
                            Encode sort light
                              keys: [x]
                                VirtualRecord
                                  functions: [a::double]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testColumnComplexity() throws Exception {
        assertMemoryLeak(() -> {
            try (Function col = IntColumn.newInstance(0)) {
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, col.getComplexity());
            }
        });
    }

    @Test
    public void testComplexityConstants() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertEquals(0, Function.COMPLEXITY_NONE);
            Assert.assertEquals(1, Function.COMPLEXITY_COLUMN);
            Assert.assertEquals(2, Function.COMPLEXITY_ARITHMETIC);
            Assert.assertEquals(3, Function.COMPLEXITY_CAST);
            Assert.assertEquals(10, Function.COMPLEXITY_STRING_OP);
            Assert.assertEquals(30, Function.COMPLEXITY_GEO);
            Assert.assertEquals(50, Function.COMPLEXITY_REGEX);
            Assert.assertEquals(80, Function.COMPLEXITY_JSON);
            Assert.assertEquals(1000, Function.COMPLEXITY_SUBQUERY);
            Assert.assertEquals(10_000, Function.COMPLEXITY_MAX);
        });
    }

    @Test
    public void testConstantComplexity() throws Exception {
        assertMemoryLeak(() -> {
            try (Function constant = IntConstant.newInstance(42)) {
                Assert.assertEquals(Function.COMPLEXITY_NONE, constant.getComplexity());
            }
        });
    }

    @Test
    public void testLargeAddComplexityDoesNotOverflow() throws Exception {
        assertMemoryLeak(() -> {
            int result = Function.addComplexity(Integer.MAX_VALUE, Integer.MAX_VALUE);
            Assert.assertEquals(Function.COMPLEXITY_MAX, result);
        });
    }

    @Test
    public void testRuntimeConstAndVarLenComplexityDefaults() throws Exception {
        assertMemoryLeak(() -> {
            // Leaf variable-length columns and constants stay at COMPLEXITY_COLUMN / COMPLEXITY_NONE
            try (
                    Function strCol = new StrColumn(0);
                    Function vcCol = new VarcharColumn(1);
                    Function strConst = StrConstant.newInstance("abc");
                    Function vcConst = new VarcharConstant("abc")
            ) {
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, strCol.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_COLUMN, vcCol.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_NONE, strConst.getComplexity());
                Assert.assertEquals(Function.COMPLEXITY_NONE, vcConst.getComplexity());
            }

            // RuntimeConstFunction caches its argument once in init() -> per-row complexity is COMPLEXITY_NONE
            final RuntimeConstFunction folded = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getComplexity() {
                    return Function.COMPLEXITY_GEO;
                }

                @Override
                public int getInt(Record rec) {
                    return 42;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try (folded) {
                Assert.assertEquals(Function.COMPLEXITY_NONE, folded.getComplexity());
            }

            // Composite variable-length producers default to COMPLEXITY_STRING_OP, while zero-copy passthroughs
            // (coalesce, nullif, case) and SYMBOL->STRING casts do not incur COMPLEXITY_STRING_OP
            execute("CREATE TABLE t (a INT, s VARCHAR, str STRING, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT trim(s) FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT concat(s, '_x') FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT a::STRING FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_STRING_OP + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT s::DOUBLE FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_CAST + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT sym::STRING FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT coalesce(s, 'z') FROM t")
            );
            Assert.assertEquals(
                    Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT nullif(s, 'z') FROM t")
            );
            Assert.assertEquals(
                    5 + Function.COMPLEXITY_COLUMN + Function.COMPLEXITY_COLUMN,
                    columnComplexity("SELECT CASE WHEN a > 0 THEN s ELSE 'z' END FROM t")
            );
        });
    }

    private int columnComplexity(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            RecordCursorFactory current = factory;
            while (current != null && !(current instanceof VirtualRecordCursorFactory)) {
                current = current.getBaseFactory();
            }
            Assert.assertNotNull(current);
            return ((VirtualRecordCursorFactory) current).getColumnComplexity(0);
        }
    }
}
