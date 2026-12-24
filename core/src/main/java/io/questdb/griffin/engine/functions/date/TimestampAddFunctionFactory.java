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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

/**
 * Factory for the dateadd function: dateadd(char period, int stride, timestamp).
 *
 * <p>The factory declares its calls timestamp offsets, see {@link TimestampOffsetFunctionFactory}, so the planner
 * pushes timestamp predicates through a projected call over the timestamp column. For example:</p>
 * <pre>
 *   SELECT * FROM (SELECT dateadd('h', -1, timestamp) as ts FROM t) WHERE ts > '2022-01-01'
 * </pre>
 * <p>The optimizer pushes the predicate down with an offset adjustment, enabling efficient interval scans on the
 * underlying table.</p>
 */
public class TimestampAddFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory, TimestampOffsetFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(0) instanceof ConstantExpression periodConst) {
            final int timestampType = ColumnType.getImplicitTimestampType(args.getQuick(2).getDataType());
            addMethod(periodConst.getChar(), timestampType, argPositions.getQuick(0));
            if (args.getQuick(1) instanceof ConstantExpression strideConst && strideConst.getInt() == Numbers.INT_NULL) {
                throw SqlException.$(argPositions.getQuick(1), "`null` is not a valid stride");
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(2));
    }

    @Override
    public String getSignature() {
        return "dateadd(AIN)";
    }

    /**
     * NULL when the stride or the timestamp of a constant unit is. A unit that is not constant fails for a NULL stride.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return args.getQuick(0) instanceof ConstantExpression && NullValue.isAnyNull(argValues) ? NullValue.NULL : NullValue.UNKNOWN;
    }

    @Override
    public int getOffsetStrideIndex() {
        return 1;
    }

    @Override
    public int getOffsetTimestampIndex() {
        return 2;
    }

    @Override
    public int getOffsetUnitIndex() {
        return 0;
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return call.argumentAt(0) instanceof ConstantExpression && call.argumentAt(1) instanceof ConstantExpression ? 2 : -1;
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        return periodPrecisionUse(firstArgument);
    }

    @Override
    public long getTimestampShift(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        return constantShift(
                addMethod(arguments.constant(call.argumentAt(0)).getChar(null), call.getDataType(), call.argumentAt(0).getPosition()),
                constantStride(arguments.constant(call.argumentAt(1)), call.argumentAt(1).getPosition())
        );
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        final char period = arguments.constant(call.argumentAt(0)).getChar(null);
        final int timestampType = call.getDataType();
        return TimestampAddConstConstVar.invert(io, period, ColumnType.getTimestampDriver(timestampType).getAddMethod(period),
                arguments.constant(call.argumentAt(1)).getInt(null), MonotonicTimestampFunction.shiftInputCeiling(isTimestampArgMonotonic, timestampType));
    }

    /**
     * Adding months fails when the month index overflows, see {@link #mayOverflowMonths}, and a unit that is not
     * constant may be months.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !(args.getQuick(0) instanceof ConstantExpression unit)
                || unit.getChar() == 'M' && mayOverflowMonths(args.getQuick(1));
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        Function periodFunc = args.getQuick(0);
        Function strideFunc = args.getQuick(1);
        Function timestampFunc = args.getQuick(2);
        int timestampType = ColumnType.getImplicitTimestampType(timestampFunc.getType());

        if (periodFunc.isConstant()) {
            char period = periodFunc.getChar(null);
            TimestampDriver.TimestampAddMethod periodAddFunc = addMethod(period, timestampType, argPositions.getQuick(0));
            if (strideFunc.isConstant()) {
                final int stride = constantStride(strideFunc, argPositions.getQuick(1));
                return new TimestampAddConstConstVar(period, periodAddFunc, stride, timestampFunc, timestampType);
            }
            return new TimestampAddConstVarVar(period, periodAddFunc, strideFunc, timestampFunc, timestampType);
        }
        return new TimestampAddFunc(periodFunc, strideFunc, argPositions.getQuick(1), timestampFunc, timestampType);
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        if (getTimestampArgumentIndex(call, arguments) < 0) {
            return false;
        }
        final int type = call.getDataType();
        final char period = arguments.constant(call.argumentAt(0)).getChar(null);
        return preservesOrder(call.argumentAt(2).getDataType(), type, period, addMethod(period, type, call.argumentAt(0).getPosition()),
                constantStride(arguments.constant(call.argumentAt(1)), call.argumentAt(1).getPosition()));
    }

    private static TimestampDriver.TimestampAddMethod addMethod(char period, int timestampType, int position) throws SqlException {
        final TimestampDriver.TimestampAddMethod periodAddFunc = ColumnType.getTimestampDriver(timestampType).getAddMethod(period);
        if (periodAddFunc == null) {
            throw SqlException.$(position, "invalid time period [unit=").put(period).put(']');
        }
        return periodAddFunc;
    }

    private static int constantStride(Function strideFunc, int position) throws SqlException {
        final int stride = strideFunc.getInt(null);
        if (stride == Numbers.INT_NULL) {
            throw SqlException.$(position, "`null` is not a valid stride");
        }
        return stride;
    }

    /**
     * What adding {@code stride} periods of a fixed duration adds to every timestamp; throws an
     * {@link ArithmeticException} when that exceeds a LONG.
     */
    static long constantShift(TimestampDriver.TimestampAddMethod periodAddFunction, int stride) {
        final long width = periodAddFunction.add(0, 1);
        // one nanosecond adds nothing to a microsecond timestamp, while many of them do
        return width == 0 ? periodAddFunction.add(0, stride) : Math.multiplyExact(width, stride);
    }

    /**
     * Whether adding the stride in months may overflow the month index, see
     * {@link io.questdb.std.datetime.microtime.Micros#addMonths}: a stride within eleven of the INT maximum overflows
     * it for one month of the year.
     */
    static boolean mayOverflowMonths(BoundExpression stride) {
        return !(stride instanceof ConstantExpression strideConst) || strideConst.getInt() >= Integer.MAX_VALUE - 10;
    }

    /**
     * The {@code preservesTimestampOrder()} of adding {@code stride} {@code period}s to an argument of
     * {@code argumentType}, returning {@code type}: a period of fixed duration shifts every timestamp by the same
     * amount, which overflows no designated timestamp.
     */
    static boolean preservesOrder(int argumentType, int type, char period, TimestampDriver.TimestampAddMethod periodAddFunction, int stride) {
        return argumentType == type && (stride == 0 || period == 'u' || period == 'H' || CommonUtils.isFixedDurationUnit(period))
                && periodAddFunction.add(0, stride) <= Long.MAX_VALUE - ColumnType.getTimestampDriver(type).getMaxValidDesignatedTimestamp();
    }

    /**
     * The use of the bound call by the constant period it adds, see {@link TimestampPrecisionUse#ofShift}, and
     * {@link TimestampPrecisionUse#DEPENDENT} when the period is not a text or CHAR constant of one character.
     */
    static TimestampPrecisionUse periodPrecisionUse(BoundExpression period) {
        final CharSequence letter = period instanceof ConstantExpression constant ? constant.getChars() : null;
        return letter != null && letter.length() == 1 ? TimestampPrecisionUse.ofShift(letter.charAt(0)) : TimestampPrecisionUse.DEPENDENT;
    }

    private static class TimestampAddConstConstVar extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final char period;
        private final TimestampDriver.TimestampAddMethod periodAddFunction;
        private final int stride;
        private final Function timestampFunc;

        public TimestampAddConstConstVar(char period, TimestampDriver.TimestampAddMethod periodAddFunction, int stride, Function timestampFunc, int timestampType) {
            super(timestampType);
            this.period = period;
            this.periodAddFunction = periodAddFunction;
            this.stride = stride;
            this.timestampFunc = timestampFunc;
        }

        @Override
        public Function getArg() {
            return timestampFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final long timestamp = timestampFunc.getTimestamp(rec);
            if (timestamp == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            return periodAddFunction.add(timestamp, stride);
        }

        @Override
        public Function getTimestampArg() {
            return timestampFunc;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return preservesOrder(timestampFunc.getType(), getType(), period, periodAddFunction, stride);
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invert(io, period, periodAddFunction, stride, shiftInputCeiling(getType()));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(period).val("',").val(stride).val(',').val(timestampFunc).val(')');
        }

        private static boolean addOverflows(long base, long result, int units) {
            return units > 0 ? result <= base : units < 0 && result >= base;
        }

        static int invert(Interval io, char period, TimestampDriver.TimestampAddMethod periodAddFunction, int stride, long shiftInputCeiling) {
            if (stride == Integer.MIN_VALUE) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (period == 'M' || period == 'y') {
                // Calendar add clamps day-of-month, so it is non-monotonic by up to
                // one unit; widen the naive inverse and keep the residual filter.
                if (MonotonicTimestampFunction.calendarShiftWrapsIntoRange(stride, lo, hi)) {
                    return NONE;
                }
                if (lo != Numbers.LONG_NULL) {
                    final long m = periodAddFunction.add(lo, -stride);
                    final long w = periodAddFunction.add(m, -1);
                    if (addOverflows(lo, m, -stride) || w >= m) {
                        return NONE;
                    }
                    lo = w;
                }
                if (hi != Long.MAX_VALUE) {
                    final long m = periodAddFunction.add(hi, -stride);
                    final long w = periodAddFunction.add(m, 1);
                    if (addOverflows(hi, m, -stride) || w <= m) {
                        return NONE;
                    }
                    hi = w;
                }
                io.of(lo, hi);
                return SUPERSET;
            }
            if (CommonUtils.isFixedDurationUnit(period)) {
                // a fixed unit adds the same constant to every timestamp
                return MonotonicTimestampFunction.invertConstantShift(io, periodAddFunction.add(0, stride), shiftInputCeiling);
            }
            return NONE;
        }
    }

    private static class TimestampAddConstVarVar extends TimestampFunction implements BinaryFunction {
        private final char period;
        private final TimestampDriver.TimestampAddMethod periodAddFunc;
        private final Function strideFunc;
        private final Function timestampFunc;

        public TimestampAddConstVarVar(char period, TimestampDriver.TimestampAddMethod periodAddFunc, Function strideFunc, Function timestampFunc, int timestampType) {
            super(timestampType);
            this.period = period;
            this.periodAddFunc = periodAddFunc;
            this.strideFunc = strideFunc;
            this.timestampFunc = timestampFunc;
        }

        @Override
        public Function getLeft() {
            return timestampFunc;
        }

        @Override
        public Function getRight() {
            return strideFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final int stride = strideFunc.getInt(rec);
            final long timestamp = timestampFunc.getTimestamp(rec);
            if (timestamp == Numbers.LONG_NULL || stride == Numbers.INT_NULL) {
                return Numbers.LONG_NULL;
            }
            return periodAddFunc.add(timestamp, stride);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(period).val("',").val(strideFunc).val(',').val(timestampFunc).val(')');
        }
    }

    private static class TimestampAddFunc extends TimestampFunction implements TernaryFunction {
        private final Function periodFunc;
        private final Function strideFunc;
        private final int stridePosition;
        private final Function timestampFunc;

        public TimestampAddFunc(Function periodFunc, Function strideFunc, int stridePosition, Function timestampFunc, int timestampType) {
            super(timestampType);
            this.periodFunc = periodFunc;
            this.strideFunc = strideFunc;
            this.stridePosition = stridePosition;
            this.timestampFunc = timestampFunc;
        }

        @Override
        public Function getCenter() {
            return strideFunc;
        }

        @Override
        public Function getLeft() {
            return periodFunc;
        }

        @Override
        public String getName() {
            return "dateadd";
        }

        @Override
        public Function getRight() {
            return timestampFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final char period = periodFunc.getChar(rec);
            final int stride = strideFunc.getInt(rec);
            final long timestamp = timestampFunc.getTimestamp(rec);

            if (stride == Numbers.INT_NULL) {
                throw CairoException.nonCritical().position(stridePosition).put("`null` is not a valid stride");
            }

            if (timestamp == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            // the units binding accepts for a constant unit, which TimestampDriver.add() lacks 'H' and 'U' of
            final TimestampDriver.TimestampAddMethod addMethod = timestampDriver.getAddMethod(period);
            return addMethod != null ? addMethod.add(timestamp, stride) : Numbers.LONG_NULL;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(periodFunc).val("',").val(strideFunc).val(',').val(timestampFunc).val(')');
        }
    }
}
