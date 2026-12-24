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

package io.questdb.griffin.engine.functions.math;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

public class SubTimestampFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {
    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getTimestampType(argTypes.getQuick(0));
    }

    @Override
    public String getSignature() {
        return "-(Nl)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 0;
    }

    @Override
    public long getTimestampShift(FunctionExpression call, ConstantArguments arguments) {
        final long shift = MonotonicTimestampFunction.constantShift(arguments.constant(call.argumentAt(1)));
        return shift != Numbers.LONG_NULL ? -shift : Numbers.LONG_NULL;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        return call.argumentAt(1) instanceof ConstantExpression ? invert(io, MonotonicTimestampFunction.constantShift(arguments.constant(call.argumentAt(1))),
                MonotonicTimestampFunction.shiftInputCeiling(isTimestampArgMonotonic, call.getDataType())) : MonotonicTimestampFunction.NONE;
    }

    @Override
    public boolean isNullPropagating() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        return new Func(args.getQuick(0), args.getQuick(1), ColumnType.getTimestampType(args.getQuick(0).getType()));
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
        // g(ts) = ts - k, so the constant shift is -k
        return MonotonicTimestampFunction.invertConstantShift(io, -k, shiftInputCeiling);
    }

    /**
     * The {@code preservesTimestampOrder()} of subtracting the constant {@code shift} from an argument of
     * {@code argumentType}, returning {@code type}: no designated timestamp overflows.
     */
    private static boolean preservesOrder(int argumentType, int type, long shift) {
        return argumentType == type && shift != Numbers.LONG_NULL
                && -shift <= Long.MAX_VALUE - ColumnType.getTimestampDriver(type).getMaxValidDesignatedTimestamp();
    }

    public static class Func extends TimestampFunction implements ArithmeticBinaryFunction, MonotonicTimestampFunction {
        private final Function left;
        private final Function right;

        public Func(Function left, Function right, int timestampType) {
            super(timestampType);
            this.left = left;
            this.right = right;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public String getName() {
            return "-";
        }

        @Override
        public Function getRight() {
            return right;
        }

        @Override
        public long getTimestamp(Record rec) {
            // The right operand is a LONG (signature "-(Nl)"), so read it with getLong().
            // Calling getTimestamp() here breaks for operands whose getTimestamp() is unsupported,
            // e.g. a CHAR constant implicitly cast to LONG ("now() - '1'"), which threw
            // UnsupportedOperationException. This mirrors AddLongToTimestampFunctionFactory.
            long l = left.getTimestamp(rec);
            long r = right.getLong(rec);

            if (l != Numbers.LONG_NULL && r != Numbers.LONG_NULL) {
                return l - r;
            }

            return Numbers.LONG_NULL;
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
