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

package io.questdb.test.griffin.engine.functions.eq;

import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.eq.EqDateFunctionFactory;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import org.junit.Assert;
import org.junit.Test;

public class EqDateFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testCeilingReadOnlyOfOperandThatHasOne() throws Exception {
        // an operand is a column, a constant, a runtime constant, or text a column holds that spells its value or an
        // instant between its value and the next one, which equals no value; the right one is no constant
        final long value = MillisTimestampDriver.floor("2020-01-01T00:00:00.001Z");
        final String[] kinds = {"column", "constant", "runtime constant", "text", "text between values"};
        for (int leftKind = 0; leftKind < kinds.length; leftKind++) {
            for (int rightKind : new int[]{0, 3, 4}) {
                final CountingDateFunction left = operand(leftKind, value);
                final CountingDateFunction right = operand(rightKind, value);
                final ObjList<Function> args = new ObjList<>();
                args.add(left);
                args.add(right);
                final String operands = kinds[leftKind] + " = " + kinds[rightKind];
                try (Function function = getFunctionFactory().newInstance(0, args, null, configuration, sqlExecutionContext)) {
                    function.init(null, sqlExecutionContext);
                    final int leftCeilCalls = left.getDateCeilCalls;
                    Assert.assertTrue(operands, leftCeilCalls <= (leftKind == 2 ? 1 : 0));
                    for (int i = 0; i < 1_000; i++) {
                        Assert.assertEquals(operands, leftKind != 4 && rightKind != 4, function.getBool(null));
                    }
                    Assert.assertEquals(operands, leftKind >= 3 ? 1_000 : leftCeilCalls, left.getDateCeilCalls);
                    Assert.assertEquals(operands, rightKind >= 3 ? 1_000 : 0, right.getDateCeilCalls);
                }
            }
        }
    }

    @Test
    public void testEquals() throws SqlException, NumericException {
        long t1 = MillisTimestampDriver.floor("2020-12-31T23:59:59.000Z");
        long t2 = MillisTimestampDriver.floor("2020-12-31T23:59:59.001Z");
        callBySignature("=(MM)", t1, t1).andAssert(true);
        callBySignature("=(MM)", t1, t2).andAssert(false);
    }

    @Test
    public void testNotEquals() throws SqlException, NumericException {
        long t1 = MillisTimestampDriver.floor("2020-12-31T23:59:59.000Z");
        long t2 = MillisTimestampDriver.floor("2020-12-31T23:59:59.001Z");
        callBySignature("<>(MM)", t1, t1).andAssert(false);
        callBySignature("<>(MM)", t1, t2).andAssert(true);
    }

    @Test
    public void testNullComparedWithDate() throws Exception {
        // NULL = x holds exactly when x is NULL and != negates it, whichever side the untyped NULL stands on
        assertMemoryLeak(() -> {
            final String ops = "null != %1$s a, %1$s != null b, null <> %1$s c, %1$s <> null d,"
                    + " null = %1$s e, %1$s = null f, typeOf(null != %1$s) t";
            final String header = "a\tb\tc\td\te\tf\tt\n";
            final String value = "true\ttrue\ttrue\ttrue\tfalse\tfalse\tBOOLEAN\n";
            final String nullValue = "false\tfalse\tfalse\tfalse\ttrue\ttrue\tBOOLEAN\n";
            execute("CREATE TABLE x (d DATE)");
            execute("INSERT INTO x VALUES ('2020-01-01'), (null)");
            assertQuery("SELECT " + String.format(ops, "d") + " FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + value + nullValue);
            assertQuery("x WHERE null != d")
                    .noLeakCheck()
                    .returns("d\n2020-01-01T00:00:00.000Z\n");
            assertQuery("x WHERE NOT (null <> d)")
                    .noLeakCheck()
                    .returns("d\n\n");
            assertQuery("SELECT " + String.format(ops, "'2020-01-01'::DATE"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + value);
            assertQuery("SELECT " + String.format(ops, "null::DATE"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + nullValue);
            bindVariableService.clear();
            bindVariableService.setDate(0, MillisTimestampDriver.floor("2020-01-01"));
            assertQuery("SELECT " + String.format(ops, "$1"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + value);
            bindVariableService.clear();
            bindVariableService.setDate(0);
            assertQuery("SELECT " + String.format(ops, "$1"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + nullValue);
        });
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new EqDateFunctionFactory();
    }

    // an operand of the kind testCeilingReadOnlyOfOperandThatHasOne() names
    private static CountingDateFunction operand(int kind, long value) {
        return new CountingDateFunction(value, kind < 3 ? -1 : kind == 3 ? value : value + 1, kind == 1, kind == 2);
    }

    private static class CountingDateFunction extends DateFunction {
        private final long ceil;
        private final boolean isConstant;
        private final boolean isRuntimeConstant;
        private final long value;
        private int getDateCeilCalls;

        // a ceiling of -1 is none; any other is the ceiling of text a comparison reads exactly
        private CountingDateFunction(long value, long ceil, boolean isConstant, boolean isRuntimeConstant) {
            this.value = value;
            this.ceil = ceil;
            this.isConstant = isConstant;
            this.isRuntimeConstant = isRuntimeConstant;
        }

        @Override
        public long getDate(Record rec) {
            return value;
        }

        @Override
        public long getDateCeil(long date) {
            getDateCeilCalls++;
            return ceil == -1 ? date : ceil;
        }

        @Override
        public boolean hasCeil() {
            return ceil != -1;
        }

        @Override
        public boolean isConstant() {
            return isConstant;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }
    }
}
