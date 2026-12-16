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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;

public class TimestampAddWithTimezoneFunctionFactory implements FunctionFactory {

    @Override
    public String getSignature() {
        return "dateadd(AINS)";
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
        int timestampType = ColumnType.getTimestampType(timestampFunc.getType());
        timestampType = ColumnType.getHigherPrecisionTimestampType(timestampType, ColumnType.TIMESTAMP_MICRO);
        if (periodFunc.isConstant() && tzFunc.isConstant()) {
            // validate timezone and parse timezone into rules, that provide the offset by timestamp
            final TimeZoneRules timeZoneRules;
            try {
                timeZoneRules = ColumnType.getTimestampDriver(timestampType).getTimezoneRules(DateLocaleFactory.EN_LOCALE, tzFunc.getStrA(null));
            } catch (CairoException e) {
                throw SqlException.position(argPositions.getQuick(3)).put(e.getFlyweightMessage());
            }

            final char period = periodFunc.getChar(null);
            final TimestampDriver.TimestampAddMethod periodAddFunc = ColumnType.getTimestampDriver(timestampType).getAddMethod(period);
            if (periodAddFunc == null) {
                throw SqlException.$(argPositions.getQuick(0), "invalid time period [unit=").put(period).put(']');
            }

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

    private static long compute(long timestamp, TimeZoneRules timeZoneRules, int stride, TimestampDriver.TimestampAddMethod periodAddFunction) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        long offset = timeZoneRules.getOffset(timestamp);
        long localTimestamp = periodAddFunction.add(timestamp + offset, stride);
        return localTimestamp - timeZoneRules.getLocalOffset(localTimestamp);
    }

    private static long computeCalendarNegative(long timestamp, TimeZoneRules timeZoneRules, int stride, TimestampDriver.TimestampAddMethod periodAddFunction) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final long offset = timeZoneRules.getOffset(timestamp);
        if (offset < 0 && timestamp <= Long.MIN_VALUE - offset) {
            return Numbers.LONG_NULL;
        }
        final long localTimestamp = periodAddFunction.add(timestamp + offset, stride);
        if (localTimestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final long localOffset = timeZoneRules.getLocalOffset(localTimestamp);
        if (localOffset > 0 && localTimestamp <= Long.MIN_VALUE + localOffset) {
            return Numbers.LONG_NULL;
        }
        return localTimestamp - localOffset;
    }

    private static boolean isCalendarUnit(char period) {
        return period == 'M' || period == 'y';
    }

    private static class TimestampAddConstConstVarConst extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final boolean isCalendarNegative;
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
            this.isCalendarNegative = isCalendarUnit(period) && stride < 0;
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
            final long timestamp = timestampFunc.getTimestamp(rec);
            return isCalendarNegative
                    ? computeCalendarNegative(timestamp, timeZoneRules, stride, periodAddFunction)
                    : compute(timestamp, timeZoneRules, stride, periodAddFunction);
        }

        @Override
        public Function getTimestampArg() {
            return timestampFunc;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return timestampFunc.getType() == getType()
                    && timeZoneRules instanceof FixedTimeZoneRule
                    && (stride == 0 || period == 'u' || period == 'H' || CommonUtils.isFixedDurationUnit(period))
                    && periodAddFunction.add(0, stride) <= Long.MAX_VALUE - timestampDriver.getMaxDesignatedTimestamp();
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            if (stride == Numbers.INT_NULL) {
                return NONE;
            }
            final long minTimestamp = shiftInputFloor();
            final long maxTimestamp = shiftInputCeiling(getType());
            final boolean isCalendar = isCalendarUnit(period);
            final long rawShift = isCalendar ? 0L : periodAddFunction.add(0, stride);
            if (!isCalendar) {
                if (addOverflows(0, rawShift, stride)) {
                    return NONE;
                }
                // A fixed-offset zone cancels out identically across 64-bit wraparound:
                // ((x + c) + k) - c == x + k for every non-null timestamp x.
                if (timeZoneRules.hasFixedOffset()) {
                    return MonotonicTimestampFunction.invertConstantShift(
                            io,
                            rawShift,
                            minTimestamp,
                            maxTimestamp,
                            hasOpenLowerCastUnderflow(),
                            hasOpenUpperCastOverflow()
                    );
                }
            }
            // a positive local add near the domain max overflows the long boundary and wraps to a
            // low value; with an open lower but finite upper bound that wrapped value matches and
            // splits the preimage. Even with stride <= 0, the initial +offset to local time can wrap
            // near Long.MAX_VALUE and stay negative after subtracting a different historical offset.
            // 48h bounds any zone offset difference (e.g. Samoa's 2011 date-line shift);
            // calendar units add a further +/-1 unit of day-clamping slack.
            final long margin = timestampDriver.fromDays(2);
            final long fixedShift = isCalendar ? 0L : rawShift;
            final boolean isLowerNearMin = isCalendar
                    ? isCalendarLowerNearMin(minTimestamp, margin)
                    : isLowerNearMin(minTimestamp, maxTimestamp, fixedShift, margin);
            final long maxTailOffset = timeZoneRules.getMaxTailOffset();
            final boolean canOverflow = (!isCalendar && fixedShift > 0)
                    ? maxTimestamp >= Long.MAX_VALUE - fixedShift - margin
                    : maxTailOffset > 0 && maxTimestamp > Long.MAX_VALUE - maxTailOffset;
            // Even with stride <= 0 or calendar units, the initial +offset to local time or a DST
            // fall-back (offset(x) - localOffset(added)) can yield a positive forward shift near
            // Long.MAX_VALUE. When local time can wrap past Long.MAX_VALUE into historic LMT
            // (firstWall), bound the zone delta by margin so finite intervals near Long.MIN_VALUE
            // (+ fixedShift) decline.
            final long zoneMaxPos = maxZonePosForwardShift(margin, isLowerNearMin);
            final long maxPosForwardShift = maxPosForwardShift(fixedShift, canOverflow ? margin : zoneMaxPos);
            final long maxNegForwardShift = maxNegForwardShift(fixedShift, margin, isLowerNearMin);
            if ((stride > 0 && io.getLo() == Numbers.LONG_NULL && io.getHi() != Long.MAX_VALUE)
                    || (stride < 0 && (minTimestamp < 0 || isLowerNearMin) && io.getLo() != Numbers.LONG_NULL && io.getHi() == Long.MAX_VALUE)
                    || (isCalendar && stride < 0 && isLowerNearMin && io.getLo() != Numbers.LONG_NULL
                    && (io.getLo() < Long.MIN_VALUE + margin || io.getHi() >= Long.MAX_VALUE - margin + 1))
                    || MonotonicTimestampFunction.shiftWrapsIntoRange(maxPosForwardShift, io.getLo(), io.getHi(), minTimestamp, maxTimestamp)
                    || MonotonicTimestampFunction.shiftWrapsIntoRange(maxNegForwardShift, io.getLo(), io.getHi(), minTimestamp, maxTimestamp)) {
                return NONE;
            }
            // a fixed unit is a constant local shift, exact when no transition splits source and target
            if (!isCalendar && tryExactShift(io, fixedShift, margin, zoneMaxPos, maxTimestamp, isLowerNearMin, canOverflow)) {
                return EXACT;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo != Numbers.LONG_NULL) {
                long w = periodAddFunction.add(lo, -stride);
                if (isCalendar
                        ? MonotonicTimestampFunction.calendarAddOutOfRange(periodAddFunction, lo, w, -stride)
                        : addOverflows(lo, w, -stride)) {
                    return NONE;
                }
                if (isCalendar) {
                    final long c = periodAddFunction.add(w, -1);
                    if (MonotonicTimestampFunction.calendarAddOutOfRange(periodAddFunction, w, c, -1)) {
                        return NONE;
                    }
                    w = c;
                }
                if (w < Long.MIN_VALUE + margin) {
                    if (isCalendar && stride > 0 && hi != Long.MAX_VALUE) {
                        return NONE;
                    }
                    lo = Numbers.LONG_NULL;
                } else {
                    lo = w - margin;
                }
            }
            if (hi != Long.MAX_VALUE) {
                long w = periodAddFunction.add(hi, -stride);
                if (isCalendar
                        ? MonotonicTimestampFunction.calendarAddOutOfRange(periodAddFunction, hi, w, -stride)
                        : addOverflows(hi, w, -stride)) {
                    return NONE;
                }
                if (isCalendar) {
                    final long c = periodAddFunction.add(w, 1);
                    if (MonotonicTimestampFunction.calendarAddOutOfRange(periodAddFunction, w, c, 1)) {
                        return NONE;
                    }
                    w = c;
                }
                hi = w > Long.MAX_VALUE - margin ? Long.MAX_VALUE : w + margin;
            }
            io.of(lo, hi);
            return SUPERSET;
        }

        @Override
        public int invertTimestampIntervals(LongList intervals, int startIndex, Interval scratch) {
            if (!isExactForFiniteIntervals(scratch)) {
                return MonotonicTimestampFunction.super.invertTimestampIntervals(intervals, startIndex, scratch);
            }
            // The function converts the timestamp to its local time, adds a constant to it, and
            // converts that back, see compute(), so the inverse runs the inverses of the steps in
            // the reverse order, each of them exact. The conversions would overflow near the ends
            // of the range, as would the add, which also wraps the largest local times to the
            // smallest when it is positive. The intervals are in ascending order, so their first
            // and last ends bound the others, and the conversions move an end by less than margin.
            final long shift = periodAddFunction.add(0, stride);
            final long margin = timestampDriver.fromHours(48);
            final long minTimestamp = shiftInputFloor();
            final long maxTimestamp = shiftInputCeiling(getType());
            final boolean isLowerNearMin = isLowerNearMin(minTimestamp, maxTimestamp, shift, margin);
            final long zoneMaxPos = maxZonePosForwardShift(margin, isLowerNearMin);
            final long maxPosForwardShift = maxPosForwardShift(shift, zoneMaxPos);
            final long maxNegForwardShift = maxNegForwardShift(shift, margin, isLowerNearMin);
            final int size = intervals.size();
            if (size > startIndex && (MonotonicTimestampFunction.shiftWrapsIntoIntervals(maxPosForwardShift, maxNegForwardShift, intervals, startIndex, minTimestamp, maxTimestamp)
                    || MonotonicTimestampFunction.hasEndNearLongLimits(intervals, startIndex, 2 * margin)
                    || (shift > 0 && intervals.getQuick(startIndex) < Long.MIN_VALUE + shift + 2 * margin)
                    || (shift < 0 && ((isLowerNearMin && intervals.getQuick(startIndex) == Long.MIN_VALUE)
                    || intervals.getQuick(size - 1) > Long.MAX_VALUE + shift - 2 * margin)))) {
                return NONE;
            }
            if (!IntervalUtils.utcIntervalsToLocal(timeZoneRules, intervals, startIndex, margin)) {
                return NONE;
            }
            for (int i = startIndex, n = intervals.size(); i < n; i++) {
                final long value = intervals.getQuick(i);
                if (value != Long.MIN_VALUE && value != Long.MAX_VALUE) {
                    intervals.setQuick(i, value - shift);
                }
            }
            IntervalUtils.localIntervalsToUtc(timeZoneRules, intervals, startIndex);
            return EXACT;
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            // a fixed unit adds the same constant to every local time; a calendar unit clamps the
            // day of the month
            return period != 'M' && period != 'y' && !addOverflows(0, periodAddFunction.add(0, stride), stride);
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert !isCalendarUnit(period);
            return MonotonicTimestampFunction.probeDstTickInversion(
                    this,
                    intervals,
                    scratch,
                    timeZoneRules.hasFixedOffset() ? 0L : timestampDriver.fromHours(2),
                    0L
            );
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(period).val("',").val(stride).val(',').val(timestampFunc).val(',').val(tzFunc).val(')');
        }

        private static boolean addOverflows(long base, long result, int units) {
            return units > 0 ? result <= base : units < 0 && result >= base;
        }

        private static boolean isLowerNearMin(long minTimestamp, long maxTimestamp, long shift, long margin) {
            final long shiftedMin = shift < 0
                    ? MonotonicTimestampFunction.shiftedFloor(minTimestamp, shift, maxTimestamp)
                    : minTimestamp;
            return shiftedMin < Long.MIN_VALUE + margin;
        }

        private static long maxNegForwardShift(long shift, long margin, boolean isLowerNearMin) {
            if (!isLowerNearMin) {
                return 0;
            }
            if (shift >= 0) {
                return -margin;
            }
            return shift > Long.MIN_VALUE + margin ? shift - margin : Long.MIN_VALUE + 1;
        }

        private static long maxPosForwardShift(long shift, long zoneMaxPos) {
            if (shift <= 0) {
                return zoneMaxPos;
            }
            return shift > Long.MAX_VALUE - zoneMaxPos ? Long.MAX_VALUE : shift + zoneMaxPos;
        }

        private boolean isCalendarLowerNearMin(long minTimestamp, long margin) {
            if (minTimestamp < Long.MIN_VALUE + margin) {
                return true;
            }
            if (stride >= 0) {
                return false;
            }
            final long minBase = minTimestamp - margin;
            final long minShifted = periodAddFunction.add(minBase, stride);
            return MonotonicTimestampFunction.calendarAddOutOfRange(periodAddFunction, minBase, minShifted, stride)
                    || minShifted < Long.MIN_VALUE + margin;
        }

        private long maxZonePosForwardShift(long margin, boolean isLowerNearMin) {
            return isLowerNearMin
                    ? margin
                    : Math.max(timeZoneRules.getMaxTailOffset(), timeZoneRules.getMaxTailOffset() - timeZoneRules.getMinTailOffset());
        }

        private boolean tryExactShift(
                Interval io,
                long k,
                long margin,
                long maxPosForwardShift,
                long maxTimestamp,
                boolean isLowerNearMin,
                boolean canOverflow
        ) {
            final long lo = io.getLo();
            final long hi = io.getHi();
            final boolean isLoFinite = lo != Numbers.LONG_NULL;
            final boolean isHiFinite = hi != Long.MAX_VALUE;
            if ((!isHiFinite && (canOverflow || (maxPosForwardShift > 0 && maxPosForwardShift > Long.MAX_VALUE - maxTimestamp)))
                    || (!isLoFinite && k < 0 && isLowerNearMin)) {
                return false;
            }
            long newLo = k < 0 ? Long.MIN_VALUE - k + 1 : Numbers.LONG_NULL;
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
    }

    private static class TimestampAddConstVarVarConst extends TimestampFunction implements TernaryFunction {
        private final boolean isCalendar;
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
            this.isCalendar = isCalendarUnit(period);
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
            return isCalendar && stride < 0
                    ? computeCalendarNegative(timestamp, timeZoneRules, stride, periodAddFunc)
                    : compute(timestamp, timeZoneRules, stride, periodAddFunc);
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

            // validation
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
            return isCalendarUnit(period) && stride < 0
                    ? computeCalendarNegative(timestamp, timeZoneRules, stride, periodAddFunc)
                    : compute(timestamp, timeZoneRules, stride, periodAddFunc);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dateadd('").val(periodFunc).val("',").val(strideFunc).val(',').val(timestampFunc).val(',').val(tzFunc).val(')');
        }
    }
}
