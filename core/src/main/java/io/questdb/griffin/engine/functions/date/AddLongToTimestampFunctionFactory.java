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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ArithmeticFunctionFactory;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

public class AddLongToTimestampFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory, ArithmeticFunctionFactory {

    @Override
    public Operation getArithmeticOperation() {
        return Operation.ADD;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getTimestampType(argTypes.getQuick(0));
    }

    @Override
    public String getSignature() {
        return "+(NL)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 0;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        return call.argumentAt(1) instanceof ConstantExpression ? invert(io, MonotonicTimestampFunction.constantShift(arguments.constant(call.argumentAt(1))),
                MonotonicTimestampFunction.shiftInputCeiling(isTimestampArgMonotonic, call.getDataType())) : MonotonicTimestampFunction.NONE;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        Function arg = args.getQuick(0);
        return new AddLongFunc(arg, args.getQuick(1), ColumnType.getTimestampType(arg.getType()));
    }

    @Override
    public boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) {
        final long shift = MonotonicTimestampFunction.constantShift(arguments.constant(call.argumentAt(1)));
        return shift != Numbers.LONG_NULL && MonotonicTimestampFunctionFactory.mapShiftRange(range, shift, shift);
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) {
        return call.argumentAt(1) instanceof ConstantExpression
                && preservesOrder(call.argumentAt(0).getDataType(), call.getDataType(),
                MonotonicTimestampFunction.constantShift(arguments.constant(call.argumentAt(1))));
    }

    private static int invert(Interval io, long k, long shiftInputCeiling) {
        if (k == Numbers.LONG_NULL) {
            return MonotonicTimestampFunction.NONE;
        }
        return MonotonicTimestampFunction.invertConstantShift(io, k, shiftInputCeiling);
    }

    /**
     * The {@code preservesTimestampOrder()} of adding the constant {@code shift} to an argument of
     * {@code argumentType}, returning {@code type}: no designated timestamp overflows.
     */
    private static boolean preservesOrder(int argumentType, int type, long shift) {
        return argumentType == type && shift != Numbers.LONG_NULL
                && shift <= Long.MAX_VALUE - ColumnType.getTimestampDriver(type).getMaxDesignatedTimestamp();
    }

    private static class AddLongFunc extends TimestampFunction implements BinaryFunction, MonotonicTimestampFunction {
        final Function left;
        final Function right;

        public AddLongFunc(Function left, Function right, int type) {
            super(type);
            this.left = left;
            this.right = right;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public String getName() {
            return "+";
        }

        @Override
        public Function getRight() {
            return right;
        }

        @Override
        public long getTimestamp(Record rec) {
            final long l = left.getTimestamp(rec);
            final long r = right.getLong(rec);
            if (l == Numbers.LONG_NULL || r == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            return l + r;
        }

        @Override
        public Function getTimestampArg() {
            return left;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return right.isConstant() && preservesOrder(left.getType(), getType(), MonotonicTimestampFunction.constantShift(right));
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return right.isConstant() ? invert(io, MonotonicTimestampFunction.constantShift(right), shiftInputCeiling(getType())) : NONE;
        }

        @Override
        public boolean isOperator() {
            return true;
        }
    }
}
