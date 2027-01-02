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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.BinaryFunction;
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
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class ToTimezoneTimestampFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(1) instanceof ConstantExpression tzConst) {
            constantZoneRules(tzConst.getStr(), argPositions.getQuick(1), ColumnType.getImplicitTimestampType(args.getQuick(0).getDataType()));
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(0));
    }

    @Override
    public String getSignature() {
        return "to_timezone(NS)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return call.argumentAt(1) instanceof ConstantExpression ? 0 : -1;
    }

    @Override
    public long getTimestampShift(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        return constantZoneOffset(arguments.constant(call.argumentAt(1)).getStrA(null), call.argumentAt(1).getPosition(), call.getDataType());
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        return TimestampPrecisionUse.PRESERVING;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        final int timestampType = call.getDataType();
        final CharSequence tz = arguments.constant(call.argumentAt(1)).getStrA(null);
        final TimeZoneRules rules = constantZoneRules(tz, call.argumentAt(1).getPosition(), timestampType);
        return rules != null
                ? MonotonicTimestampFunction.invertZoneOffsetShift(io, rules, ColumnType.getTimestampDriver(timestampType), -1)
                : MonotonicTimestampFunction.invertConstantShift(io, fixedOffset(tz, timestampType),
                MonotonicTimestampFunction.shiftInputCeiling(isTimestampArgMonotonic, timestampType));
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function timestampFunc = args.getQuick(0);
        final Function timezoneFunc = args.getQuick(1);
        final int timezonePos = argPositions.getQuick(1);
        final int timestampType = ColumnType.getImplicitTimestampType(timestampFunc.getType());

        if (timezoneFunc.isConstant()) {
            final Function function = toTimezoneConstFunction(timestampFunc, timezoneFunc, timezonePos, timestampType);
            args.setQuick(0, null);
            args.setQuick(1, null);
            try {
                Misc.free(timezoneFunc);
                return function;
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
        } else if (timezoneFunc.isRuntimeConstant()) {
            return new RuntimeConstFunc(timestampFunc, timezoneFunc, timezonePos, timestampType);
        } else {
            return new Func(timestampFunc, timezoneFunc, timestampType);
        }
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        if (getTimestampArgumentIndex(call, arguments) < 0) {
            return false;
        }
        final long offset = getTimestampShift(call, arguments);
        return offset != Numbers.LONG_NULL && OffsetTimestampFunction.preservesOrder(call.argumentAt(0).getDataType(), call.getDataType(), offset);
    }

    /**
     * The UTC offset of the time zone a constant spells, {@link Numbers#LONG_NULL} for one whose offset changes;
     * raises the errors for a NULL or unknown time zone.
     */
    static long constantZoneOffset(@Nullable CharSequence tz, int timezonePos, int timestampType) throws SqlException {
        final TimeZoneRules rules = constantZoneRules(tz, timezonePos, timestampType);
        if (rules == null) {
            return fixedOffset(tz, timestampType);
        }
        return rules.hasFixedOffset() ? rules.getOffset(0) : Numbers.LONG_NULL;
    }

    /**
     * The rules of the named time zone a constant spells, null when it spells a fixed offset; raises the errors for
     * a NULL or unknown time zone.
     */
    public static @Nullable TimeZoneRules constantZoneRules(@Nullable CharSequence tz, int timezonePos, int timestampType) throws SqlException {
        if (tz == null) {
            throw SqlException.$(timezonePos, "timezone must not be null");
        }
        final int hi = tz.length();
        if (Dates.parseOffset(tz, 0, hi) != Long.MIN_VALUE) {
            return null;
        }
        try {
            return DateLocaleFactory.EN_LOCALE.getZoneRules(
                    Numbers.decodeLowInt(DateLocaleFactory.EN_LOCALE.matchZone(tz, 0, hi)),
                    ColumnType.getTimestampDriver(timestampType).getTZRuleResolution()
            );
        } catch (NumericException e) {
            throw SqlException.$(timezonePos, "invalid timezone: ").put(tz);
        }
    }

    private static long fixedOffset(CharSequence tz, int timestampType) {
        return ColumnType.getTimestampDriver(timestampType).fromMinutes(Numbers.decodeLowInt(Dates.parseOffset(tz, 0, tz.length())));
    }

    @NotNull
    private static TimestampFunction toTimezoneConstFunction(
            Function timestampFunc,
            Function timezoneFunc,
            int timezonePos,
            int timestampType
    ) throws SqlException {
        final CharSequence tz = timezoneFunc.getStrA(null);
        final TimeZoneRules rules = constantZoneRules(tz, timezonePos, timestampType);
        if (rules != null) {
            return new ConstRulesFunc(timestampFunc, rules, timestampType);
        }
        return new OffsetTimestampFunction(timestampFunc, fixedOffset(tz, timestampType), timestampType);
    }

    private static class ConstRulesFunc extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final Function timestampFunc;
        private final TimeZoneRules tzRules;

        public ConstRulesFunc(Function timestampFunc, TimeZoneRules tzRules, int timestampType) {
            super(timestampType);
            this.timestampFunc = timestampFunc;
            this.tzRules = tzRules;
        }

        @Override
        public Function getArg() {
            return timestampFunc;
        }

        @Override
        public String getName() {
            return "to_timezone";
        }

        @Override
        public long getTimestamp(Record rec) {
            final long timestamp = timestampFunc.getTimestamp(rec);
            if (timestamp == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            return timestamp + tzRules.getOffset(timestamp);
        }

        @Override
        public Function getTimestampArg() {
            return timestampFunc;
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return MonotonicTimestampFunction.invertZoneOffsetShift(io, tzRules, timestampDriver, -1);
        }

        @Override
        public boolean preservesTimestampOrder() {
            return tzRules.hasFixedOffset() && OffsetTimestampFunction.preservesOrder(timestampFunc.getType(), getType(), tzRules.getOffset(0));
        }
    }

    private static class Func extends TimestampFunction implements BinaryFunction {
        private final Function timestampFunc;
        private final Function timezoneFunc;

        public Func(Function timestampFunc, Function timezoneFunc, int timestampType) {
            super(timestampType);
            this.timestampFunc = timestampFunc;
            this.timezoneFunc = timezoneFunc;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public Function getLeft() {
            return timestampFunc;
        }

        @Override
        public String getName() {
            return "to_timezone";
        }

        @Override
        public Function getRight() {
            return timezoneFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final long timestampValue = timestampFunc.getTimestamp(rec);
            if (timestampValue == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            try {
                final CharSequence tz = timezoneFunc.getStrA(rec);
                return tz != null ? timestampDriver.toTimezone(timestampValue, DateLocaleFactory.EN_LOCALE, tz) : timestampValue;
            } catch (NumericException e) {
                return timestampValue;
            }
        }
    }

    private static class RuntimeConstFunc extends TimestampFunction implements BinaryFunction {
        private final Function timestampFunc;
        private final Function timezoneFunc;
        private final int timezonePos;
        private long tzOffset;
        private TimeZoneRules tzRules;

        public RuntimeConstFunc(Function timestampFunc, Function timezoneFunc, int timezonePos, int timestampType) {
            super(timestampType);
            this.timestampFunc = timestampFunc;
            this.timezoneFunc = timezoneFunc;
            this.timezonePos = timezonePos;
        }

        @Override
        public Function getLeft() {
            return timestampFunc;
        }

        @Override
        public String getName() {
            return "to_timezone";
        }

        @Override
        public Function getRight() {
            return timezoneFunc;
        }

        @Override
        public long getTimestamp(Record rec) {
            final long timestamp = timestampFunc.getTimestamp(rec);
            if (timestamp == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            if (tzRules != null) {
                return timestamp + tzRules.getOffset(timestamp);
            }
            return timestamp + tzOffset;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence tz = timezoneFunc.getStrA(null);
            if (tz == null) {
                throw SqlException.$(timezonePos, "timezone must not be null");
            }

            final int hi = tz.length();
            final long l = Dates.parseOffset(tz, 0, hi);
            if (l == Long.MIN_VALUE) {
                try {
                    tzRules = DateLocaleFactory.EN_LOCALE.getZoneRules(
                            Numbers.decodeLowInt(DateLocaleFactory.EN_LOCALE.matchZone(tz, 0, hi)), timestampDriver.getTZRuleResolution()
                    );
                    tzOffset = 0;
                } catch (NumericException e) {
                    throw SqlException.$(timezonePos, "invalid timezone: ").put(tz);
                }
            } else {
                tzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
                tzRules = null;
            }
        }
    }
}
