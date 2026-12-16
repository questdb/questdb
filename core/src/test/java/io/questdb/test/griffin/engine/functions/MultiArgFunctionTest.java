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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.std.ObjList;
import org.junit.Assert;
import org.junit.Test;

public class MultiArgFunctionTest {
    private static final Function COLUMN = LongColumn.newInstance(0);
    private static final Function CONST = LongConstant.newInstance(42);
    private static final Function RUNTIME_CONST = new IndexedParameterLinkFunction(0, ColumnType.LONG, 0);
    // returns another value when evaluated out of sequence, as timestamp_sequence() does
    private static final Function SEQUENTIAL = new LongFunction() {
        @Override
        public long getLong(Record rec) {
            return 0;
        }

        @Override
        public boolean supportsRandomAccess() {
            return false;
        }
    };

    @Test
    public void testConstantAndRuntimeConstantFlags() {
        // Function#isRuntimeConstant(): never both constant and runtime constant. Factories
        // count the two flags separately and miscount a function that reports both.
        assertFlags("no args", true, false);
        assertFlags("constant, constant", true, false, CONST, CONST);
        assertFlags("runtime constant", false, true, RUNTIME_CONST);
        assertFlags("constant, runtime constant", false, true, CONST, RUNTIME_CONST);
        assertFlags("constant, column", false, false, CONST, COLUMN);
        assertFlags("runtime constant, column", false, false, RUNTIME_CONST, COLUMN);
        assertFlags("column, runtime constant", false, false, COLUMN, RUNTIME_CONST);
    }

    @Test
    public void testSupportsRandomAccessCombinesArgs() {
        // A function evaluates an argument whenever it is evaluated, so it can be evaluated out of sequence only when
        // each of its arguments can.
        assertSupportsRandomAccess("no args", true);
        assertSupportsRandomAccess("constant, column, runtime constant", true, CONST, COLUMN, RUNTIME_CONST);
        assertSupportsRandomAccess("sequential", false, SEQUENTIAL);
        assertSupportsRandomAccess("sequential, constant", false, SEQUENTIAL, CONST);
        assertSupportsRandomAccess("constant, column, sequential", false, CONST, COLUMN, SEQUENTIAL);
    }

    private static void assertFlags(String description, boolean isConstant, boolean isRuntimeConstant, Function... args) {
        final Function function = new TestMultiArgFunction(new ObjList<>(args));
        Assert.assertEquals(description + ": isConstant", isConstant, function.isConstant());
        Assert.assertEquals(description + ": isRuntimeConstant", isRuntimeConstant, function.isRuntimeConstant());
    }

    private static void assertSupportsRandomAccess(String description, boolean supportsRandomAccess, Function... args) {
        Assert.assertEquals(description, supportsRandomAccess, new TestMultiArgFunction(new ObjList<>(args)).supportsRandomAccess());
    }

    private static class TestMultiArgFunction extends LongFunction implements MultiArgFunction {
        private final ObjList<Function> args;

        private TestMultiArgFunction(ObjList<Function> args) {
            this.args = args;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getLong(Record rec) {
            return 0;
        }
    }
}
