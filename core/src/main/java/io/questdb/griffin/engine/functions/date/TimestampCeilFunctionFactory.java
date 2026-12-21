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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

public class TimestampCeilFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final ConstantExpression kindConst = (ConstantExpression) args.getQuick(0);
        final char c = ColumnType.isChar(kindConst.getDataType())
                ? kindConst.getChar()
                : SqlUtil.implicitCastStrAsChar(kindConst.getStr());
        return switch (c) {
            case 'd', 'M', 'y', 'w', 'h', 'm', 's', 'T', 'U', 'n' -> null;
            default -> throw invalidUnit(c, argPositions.getQuick(0));
        };
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(1));
    }

    @Override
    public String getSignature() {
        return "timestamp_ceil(sN)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 1;
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        final CharSequence unit = firstArgument instanceof ConstantExpression constant ? constant.getChars() : null;
        return unit != null && unit.length() == 1 ? TimestampPrecisionUse.ofCeil(unit.charAt(0)) : TimestampPrecisionUse.DEPENDENT;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        return TimestampCeilFunction.invert(io, TimestampCeilFunction.fixedSize(ColumnType.getTimestampDriver(call.getDataType()), arguments.constant(call.argumentAt(0)).getChar(null)));
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final Function kind = args.getQuick(0);

        final char c = kind.getChar(null);
        switch (c) {
            case 'd':
            case 'M':
            case 'y':
            case 'w':
            case 'h':
            case 'm':
            case 's':
            case 'T':
            case 'U':
            case 'n':
                final Function result = new TimestampCeilFunction(args.getQuick(1), c, ColumnType.getImplicitTimestampType(args.getQuick(1).getType()));
                Misc.free(kind);
                return result;
            default:
                throw invalidUnit(c, argPositions.getQuick(0));
        }
    }

    @Override
    public boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) {
        // the ceiling never decreases and saturates at the largest value, so it maps the bounds to the bounds
        final TimestampDriver.TimestampCeilMethod ceil = ColumnType.getTimestampDriver(call.getDataType())
                .getTimestampCeilMethod(arguments.constant(call.argumentAt(0)).getChar(null));
        range.of(ceil.ceil(range.getLo()), ceil.ceil(range.getHi()));
        return true;
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) {
        return call.argumentAt(0) instanceof ConstantExpression
                && preservesOrder(call.argumentAt(1).getDataType(), call.getDataType());
    }

    private static SqlException invalidUnit(char unit, int position) {
        return unit == 0
                ? SqlException.position(position).put("invalid unit 'null'")
                : SqlException.position(position).put("invalid unit '").put(unit).put('\'');
    }

    /**
     * The {@code preservesTimestampOrder()} of the ceiling of an argument of {@code argumentType}, returning
     * {@code type}: the ceiling saturates at the largest value instead of wrapping, so it keeps the order of any
     * argument of its own type.
     */
    private static boolean preservesOrder(int argumentType, int type) {
        return argumentType == type;
    }

    static class TimestampCeilFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final Function arg;
        private final TimestampDriver.TimestampCeilMethod ceil;
        private final long fixedSize;
        private final char symbol;

        public TimestampCeilFunction(Function arg, char symbol, int timestampType) {
            super(timestampType);
            this.ceil = timestampDriver.getTimestampCeilMethod(symbol);
            this.arg = arg;
            this.symbol = symbol;
            // Only fixed-size, epoch-aligned units have boundaries at integer
            // multiples of the bucket size, which the arithmetic inverse needs.
            this.fixedSize = fixedSize(timestampDriver, symbol);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public final long getTimestamp(Record rec) {
            long ts = arg.getTimestamp(rec);
            return ts == Numbers.LONG_NULL ? Numbers.LONG_NULL : ceil.ceil(ts);
        }

        @Override
        public Function getTimestampArg() {
            return arg;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return preservesOrder(arg.getType(), getType());
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invert(io, fixedSize);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("timestamp_ceil('").val(symbol).val("',").val(arg).val(')');
        }

        private static boolean mulOverflows(long a, long b) {
            if (a == 0) {
                return false;
            }
            final long r = a * b;
            return r / b != a;
        }

        static long fixedSize(TimestampDriver timestampDriver, char symbol) {
            return CommonUtils.isFixedAlignedUnit(symbol) ? timestampDriver.getTimestampCeilMethod(symbol).ceil(0) : 0;
        }

        static int invert(Interval io, long fixedSize) {
            if (fixedSize <= 0) {
                return NONE;
            }
            final long lo = io.getLo();
            final long hi = io.getHi();
            long invertedLo = Numbers.LONG_NULL;
            if (lo != Numbers.LONG_NULL) {
                // a bucket start below the long range lets every value through
                final long ql = Numbers.ceilDiv(lo, fixedSize) - 1;
                if (!mulOverflows(ql, fixedSize)) {
                    invertedLo = ql * fixedSize;
                }
            }
            if (hi == Long.MAX_VALUE) {
                // the ceiling of the top bucket saturates at Long.MAX_VALUE, which only an unbounded hi holds
                io.of(invertedLo, Long.MAX_VALUE);
                return EXACT;
            }
            final long qh = Math.floorDiv(hi, fixedSize);
            if (mulOverflows(qh, fixedSize) || qh * fixedSize == Long.MIN_VALUE) {
                // every ceiling exceeds hi
                io.of(Long.MAX_VALUE, Numbers.LONG_NULL);
                return EXACT;
            }
            io.of(invertedLo, qh * fixedSize - 1);
            return EXACT;
        }
    }
}
