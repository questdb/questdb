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
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import org.jetbrains.annotations.Nullable;

public class TimestampAddWithTimezoneFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(0) instanceof ConstantExpression periodConst && args.getQuick(3) instanceof ConstantExpression tzConst) {
            final int timestampType = ColumnType.getImplicitTimestampType(args.getQuick(2).getDataType());
            final CharSequence timezone = tzConst.getStr();
            if (timezone == null) {
                throw SqlException.$(argPositions.getQuick(3), "NULL timezone");
            }
            try {
                ColumnType.getTimestampDriver(timestampType).getTimezoneRules(DateLocaleFactory.EN_LOCALE, timezone);
            } catch (CairoException e) {
                throw SqlException.position(argPositions.getQuick(3)).put(e.getFlyweightMessage());
            }
            final char period = periodConst.getChar();
            if (ColumnType.getTimestampDriver(timestampType).getAddMethod(period) == null) {
                throw SqlException.$(argPositions.getQuick(0), "invalid time period [unit=").put(period).put(']');
            }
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
        return "dateadd(AINS)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return call.argumentAt(0) instanceof ConstantExpression && call.argumentAt(1) instanceof ConstantExpression
                && call.argumentAt(3) instanceof ConstantExpression ? 2 : -1;
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        return TimestampAddFunctionFactory.periodPrecisionUse(firstArgument);
    }

    @Override
    public long getTimestampShift(FunctionExpression call, ConstantArguments arguments) {
        return TimestampAddFunctionFactory.constantShift(
                ColumnType.getTimestampDriver(call.getDataType()).getAddMethod(arguments.constant(call.argumentAt(0)).getChar(null)),
                arguments.constant(call.argumentAt(1)).getInt(null)
        );
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final char period = arguments.constant(call.argumentAt(0)).getChar(null);
        return TimestampAddConstConstVarConst.invert(io, period, driver.getAddMethod(period), arguments.constant(call.argumentAt(1)).getInt(null),
                arguments.getTimezoneRules(driver, arguments.constant(call.argumentAt(3)).getStrA(null)), driver);
    }

    /**
     * The call fails on a NULL stride and on an invalid unit or time zone that are not constant, and adding months
     * fails when the month index overflows, see {@link TimestampAddFunctionFactory#mayOverflowMonths}.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !(args.getQuick(0) instanceof ConstantExpression unit) || !(args.getQuick(1) instanceof ConstantExpression)
                || !(args.getQuick(3) instanceof ConstantExpression)
                || unit.getChar() == 'M' && TimestampAddFunctionFactory.mayOverflowMonths(args.getQuick(1));
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        Function periodFunc = args.getQuick(0);
        Function strideFunc = args.getQuick(1);
        Function timestampFunc = args.getQuick(2);
        Function tzFunc = args.getQuick(3);
        int stride;
        final int timestampType = ColumnType.getImplicitTimestampType(timestampFunc.getType());
        if (periodFunc.isConstant() && tzFunc.isConstant()) {
            final TimeZoneRules timeZoneRules = constantZone(tzFunc.getStrA(null), timestampType, argPositions.getQuick(3));
            final char period = periodFunc.getChar(null);
            final TimestampDriver.TimestampAddMethod periodAddFunc = TimestampAddFunctionFactory.addMethod(period, timestampType, argPositions.getQuick(0));

            if (strideFunc.isConstant()) {
                if ((stride = strideFunc.getInt(null)) != Numbers.INT_NULL) {
                    return new TimestampAddConstConstVarConst(period, periodAddFunc, stride, timestampFunc, timeZoneRules, tzFunc, timestampType);
                } else {
                    throw SqlException.$(argPositions.getQuick(1), "`null` is not a valid stride");
                }
            }

            return new TimestampAddConstVarVarConst(
                    period,
                    periodAddFunc,
                    strideFunc,
                    argPositions.getQuick(1),
                    timestampFunc,
                    timeZoneRules,
                    tzFunc,
                    timestampType
            );
        }

        return new TimestampAddFunc(
                periodFunc,
                argPositions.getQuick(0),
                strideFunc,
                argPositions.getQuick(1),
                timestampFunc,
                tzFunc,
                argPositions.getQuick(3),
                timestampType
        );
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) {
        if (getTimestampArgumentIndex(call, arguments) < 0) {
            return false;
        }
        final CharSequence timezone = arguments.constant(call.argumentAt(3)).getStrA(null);
        final int type = call.getDataType();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(type);
        final char period = arguments.constant(call.argumentAt(0)).getChar(null);
        final TimestampDriver.TimestampAddMethod periodAddFunction = timestampDriver.getAddMethod(period);
        final int stride = arguments.constant(call.argumentAt(1)).getInt(null);
        assert timezone != null && periodAddFunction != null && stride != Numbers.INT_NULL;
        return arguments.getTimezoneRules(timestampDriver, timezone).hasFixedOffset()
                && TimestampAddFunctionFactory.preservesOrder(call.argumentAt(2).getDataType(), type, period, periodAddFunction, stride);
    }

    public static long add(
            TimestampDriver timestampDriver,
            long timestamp,
            int stride,
            char period,
            CharSequence tz,
            int stridePosition,
            int periodPosition,
            int timezonePosition
    ) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }

        if (stride == Numbers.INT_NULL) {
            throw CairoException.nonCritical().position(stridePosition).put("`null` is not a valid stride");
        }

        if (tz == null) {
            throw CairoException.nonCritical().position(timezonePosition).put("NULL timezone");
        }
        final TimeZoneRules timeZoneRules;
        try {
            timeZoneRules = timestampDriver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, tz);
        } catch (CairoException e) {
            throw e.position(timezonePosition);
        }
        final TimestampDriver.TimestampAddMethod periodAddFunc = timestampDriver.getAddMethod(period);
        if (periodAddFunc == null) {
            throw CairoException.nonCritical().position(periodPosition).put("invalid period [period=").put(period).put(']');
        }
        return compute(timestamp, timeZoneRules, stride, periodAddFunc);
    }

    public static TimeZoneRules constantZone(CharSequence timezone, int timestampType, int position) throws SqlException {
        if (timezone == null) {
            throw SqlException.$(position, "NULL timezone");
        }
        try {
            return ColumnType.getTimestampDriver(timestampType).getTimezoneRules(DateLocaleFactory.EN_LOCALE, timezone);
        } catch (CairoException e) {
            throw SqlException.position(position).put(e.getFlyweightMessage());
        }
    }

    public static long compute(long timestamp, TimeZoneRules timeZoneRules, int stride, TimestampDriver.TimestampAddMethod periodAddFunction) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        long offset = timeZoneRules.getOffset(timestamp);
        long localTimestamp = periodAddFunction.add(timestamp + offset, stride);
        return localTimestamp - timeZoneRules.getLocalOffset(localTimestamp);
    }

    private static class TimestampAddConstConstVarConst extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final char period;
        private final TimestampDriver.TimestampAddMethod periodAddFunction;
        private final int stride;
        private final TimeZoneRules timeZoneRules;
        private final Function timestampFunc;
        private final Function tzFunc;

        public TimestampAddConstConstVarConst(
                char period,
                TimestampDriver.TimestampAddMethod periodAddFunction,
                int stride,
                Function timestampFunc,
                TimeZoneRules timeZoneRules,
                Function tzFunc,
                int timestampType
        ) {
            super(timestampType);
            this.period = period;
            this.periodAddFunction = periodAddFunction;
            this.stride = stride;
            this.timestampFunc = timestampFunc;
            this.timeZoneRules = timeZoneRules;
            this.tzFunc = tzFunc;
        }

        @Override
        public Function getArg() {
            return timestampFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            return compute(timestampFunc.getTimestamp(rec), timeZoneRules, stride, periodAddFunction);
        }

        @Override
        public Function getTimestampArg() {
            return timestampFunc;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return timeZoneRules.hasFixedOffset()
                    && TimestampAddFunctionFactory.preservesOrder(timestampFunc.getType(), getType(), period, periodAddFunction, stride);
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invert(io, period, periodAddFunction, stride, timeZoneRules, timestampDriver);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(period).val("',").val(stride).val(',').val(timestampFunc).val(',').val(tzFunc).val(')');
        }

        private static boolean addOverflows(long base, long result, int units) {
            return units > 0 ? result <= base : units < 0 && result >= base;
        }

        private static boolean tryExactShift(Interval io, TimestampDriver.TimestampAddMethod periodAddFunction, int stride, TimeZoneRules timeZoneRules, long margin) {
            final long k = periodAddFunction.add(0, stride);
            if (addOverflows(0, k, stride)) {
                return false;
            }
            final long lo = io.getLo();
            final long hi = io.getHi();
            final boolean isLoFinite = lo != Numbers.LONG_NULL;
            final boolean isHiFinite = hi != Long.MAX_VALUE;
            long newLo = k < 0 ? Long.MIN_VALUE - k : Numbers.LONG_NULL;
            long newHi = k > 0 ? Long.MAX_VALUE - k : Long.MAX_VALUE;
            long spanLo = Long.MAX_VALUE;
            long spanHi = Long.MIN_VALUE;
            if (isLoFinite) {
                if ((k > 0 && lo < Long.MIN_VALUE + k) || (k < 0 && lo > Long.MAX_VALUE + k)) {
                    return false;
                }
                newLo = lo - k;
                spanLo = Math.min(lo, newLo);
                spanHi = Math.max(lo, newLo);
            }
            if (isHiFinite) {
                if ((k > 0 && hi < Long.MIN_VALUE + k) || (k < 0 && hi > Long.MAX_VALUE + k)) {
                    return false;
                }
                newHi = hi - k;
                spanLo = Math.min(spanLo, Math.min(hi, newHi));
                spanHi = Math.max(spanHi, Math.max(hi, newHi));
            }
            if (spanLo > spanHi || spanLo < Long.MIN_VALUE + margin || spanHi > Long.MAX_VALUE - margin) {
                return false;
            }
            if (timeZoneRules.getNextDST(spanLo - margin) <= spanHi + margin) {
                return false;
            }
            io.of(newLo, newHi);
            return true;
        }

        static int invert(
                Interval io,
                char period,
                TimestampDriver.TimestampAddMethod periodAddFunction,
                int stride,
                TimeZoneRules timeZoneRules,
                TimestampDriver timestampDriver
        ) {
            if (stride == Numbers.INT_NULL) {
                return NONE;
            }
            // a positive local add near the domain max overflows the long boundary and wraps to a
            // low value; with an open lower but finite upper bound that wrapped value matches and
            // splits the preimage. The designated timestamp is non-negative, so a negative add
            // cannot underflow.
            if (stride > 0 && io.getLo() == Numbers.LONG_NULL && io.getHi() != Long.MAX_VALUE) {
                return NONE;
            }
            // 48h bounds any zone offset difference (e.g. Samoa's 2011 date-line shift);
            // calendar units add a further +/-1 unit of day-clamping slack.
            final long margin = timestampDriver.fromDays(2);
            final boolean isCalendar = period == 'M' || period == 'y';
            // a fixed unit is a constant local shift, exact when no transition splits source and target
            if (!isCalendar && tryExactShift(io, periodAddFunction, stride, timeZoneRules, margin)) {
                return EXACT;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo != Numbers.LONG_NULL) {
                long w = periodAddFunction.add(lo, -stride);
                if (addOverflows(lo, w, -stride)) {
                    return NONE;
                }
                if (isCalendar) {
                    final long c = periodAddFunction.add(w, -1);
                    if (c >= w) {
                        return NONE;
                    }
                    w = c;
                }
                lo = w < Long.MIN_VALUE + margin ? Numbers.LONG_NULL : w - margin;
            }
            if (hi != Long.MAX_VALUE) {
                long w = periodAddFunction.add(hi, -stride);
                if (addOverflows(hi, w, -stride)) {
                    return NONE;
                }
                if (isCalendar) {
                    final long c = periodAddFunction.add(w, 1);
                    if (c <= w) {
                        return NONE;
                    }
                    w = c;
                }
                hi = w > Long.MAX_VALUE - margin ? Long.MAX_VALUE : w + margin;
            }
            io.of(lo, hi);
            return SUPERSET;
        }
    }

    private static class TimestampAddConstVarVarConst extends TimestampFunction implements TernaryFunction {
        private final char period;
        private final TimestampDriver.TimestampAddMethod periodAddFunc;
        private final Function strideFunc;
        private final int stridePosition;
        private final TimeZoneRules timeZoneRules;
        private final Function timestampFunc;
        private final Function tzFunc;

        public TimestampAddConstVarVarConst(
                char period,
                TimestampDriver.TimestampAddMethod periodAddFunc,
                Function strideFunc,
                int stridePosition,
                Function timestampFunc,
                TimeZoneRules timeZoneRules,
                Function tzFunc,
                int timestampType
        ) {
            super(timestampType);
            this.period = period;
            this.periodAddFunc = periodAddFunc;
            this.strideFunc = strideFunc;
            this.stridePosition = stridePosition;
            this.timestampFunc = timestampFunc;
            this.timeZoneRules = timeZoneRules;
            this.tzFunc = tzFunc;
        }

        @Override
        public Function getCenter() {
            return tzFunc;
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
            final long timestamp = timestampFunc.getTimestamp(rec);
            final int stride = strideFunc.getInt(rec);

            if (stride == Numbers.INT_NULL) {
                throw CairoException.nonCritical().position(stridePosition).put("`null` is not a valid stride");
            }
            return compute(timestamp, timeZoneRules, stride, periodAddFunc);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(period).val("',").val(timestampFunc).val(',').val(strideFunc).val(',').val(tzFunc).val(')');
        }
    }

    private static class TimestampAddFunc extends TimestampFunction implements QuaternaryFunction {
        private final Function periodFunc;
        private final int periodPosition;
        private final Function strideFunc;
        private final int stridePosition;
        private final Function timestampFunc;
        private final int timezonePosition;
        private final Function tzFunc;

        public TimestampAddFunc(
                Function periodFunc,
                int periodPosition,
                Function strideFunc,
                int stridePosition,
                Function timestampFunc,
                Function tzFunc,
                int timezonePosition,
                int timestampType
        ) {
            super(timestampType);
            this.periodFunc = periodFunc;
            this.periodPosition = periodPosition;
            this.strideFunc = strideFunc;
            this.stridePosition = stridePosition;
            this.timestampFunc = timestampFunc;
            this.tzFunc = tzFunc;
            this.timezonePosition = timezonePosition;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public Function getFunc0() {
            return timestampFunc;
        }

        @Override
        public Function getFunc1() {
            return strideFunc;
        }

        @Override
        public Function getFunc2() {
            return periodFunc;
        }

        @Override
        public Function getFunc3() {
            return tzFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final long timestamp = timestampFunc.getTimestamp(rec);
            final int stride = strideFunc.getInt(rec);
            final char period = periodFunc.getChar(rec);
            final CharSequence tz = tzFunc.getStrA(rec);

            return add(timestampDriver, timestamp, stride, period, tz, stridePosition, periodPosition, timezonePosition);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(periodFunc).val("',").val(strideFunc).val(',').val(timestampFunc).val(',').val(tzFunc).val(')');
        }
    }
}
