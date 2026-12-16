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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Chars;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;

/**
 * Functions used by both data_trunc() and timestamp_floor() as these functions have overlapping behaviour.
 */
final class TimestampFloorFunctions {

    private TimestampFloorFunctions() {
    }

    // Returns the first representable zero-origin bucket boundary for a fixed width W > 1.
    // When W divides 2^63, [Long.MIN_VALUE + 1, Long.MIN_VALUE + W - 1] floors to LONG_NULL
    // (SQL NULL), so the first valid bucket starts at Long.MIN_VALUE + W. Otherwise every
    // value below bottomBucket = Long.MIN_VALUE - (Long.MIN_VALUE % W) underflows to a
    // positive wrapped timestamp.
    static long floorFirstValidBucket(long bucketWidth) {
        assert bucketWidth > 1;
        final long negRem = Long.MIN_VALUE % bucketWidth;
        return negRem == 0 ? Long.MIN_VALUE + bucketWidth : Long.MIN_VALUE - negRem;
    }

    // Returns the positive wrapped value produced by floor(x, W) for inputs below
    // floorFirstValidBucket(W), or Numbers.LONG_NULL when W divides 2^63 (SQL NULL).
    static long floorUnderflowWrapped(long bucketWidth) {
        assert bucketWidth > 1;
        final long negRem = Long.MIN_VALUE % bucketWidth;
        return negRem == 0 ? Numbers.LONG_NULL : (Long.MIN_VALUE - negRem) - bucketWidth;
    }

    // Reports whether timestamp + shift (for shift in [maxNegShift, maxPosShift]) can reach
    // strictly below firstValidBucket, including landing on Long.MIN_VALUE via wraparound.
    static boolean isFloorUnderflowing(
            long firstValidBucket,
            long minTimestamp,
            long maxTimestamp,
            long maxPosShift,
            long maxNegShift
    ) {
        if (maxPosShift > 0 && maxPosShift > Long.MAX_VALUE - maxTimestamp) {
            return true;
        }
        if (maxNegShift < 0) {
            return minTimestamp <= Long.MIN_VALUE - maxNegShift
                    || minTimestamp + maxNegShift < firstValidBucket;
        }
        return minTimestamp < firstValidBucket;
    }

    // Reports whether a strided nanosecond floor targets a microsecond column. Micros.floorNS()
    // multiplies micros by 1000L in signed 64-bit arithmetic, so legal microsecond timestamps past
    // 2262-04-11 wrap modulo 2^64 ns and non-multiple-of-1000 strides lack a fixed micro width.
    static boolean isSubResolutionNanoFloor(char unit, int timestampType) {
        return unit == 'n' && !ColumnType.isTimestampNano(timestampType);
    }

    // Reports whether an underflow-wrapped floor output lies within the wall-clock range
    // (<= 2261-12-31 for nanos, <= 9999-12-31 for micros). Cached dynamic TICK queries
    // (e.g. $today) can advance onto such an interior point after compile-time probing, so
    // isExactForFiniteIntervals() returns false to retain the residual row filter.
    static boolean isWrappedWithinWallClockRange(long wrapped, int timestampType) {
        if (wrapped == Numbers.LONG_NULL) {
            return false;
        }
        final long maxWallClock = ColumnType.isTimestampNano(timestampType)
                ? Nanos.endOfYear(NanosTimestampDriver.MAX_NANO_YEAR)
                : Micros.YEAR_10000 - 1;
        return wrapped <= maxWallClock;
    }

    static boolean preservesOrder(char unit, int stride, int timestampType, long shift) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final long day = driver.fromDays(1);
        return shift >= -day && shift <= day
                && shift <= Long.MAX_VALUE - driver.getMaxDesignatedTimestamp()
                && (shift >= 0 || stride == 1 || (unit != 'M' && unit != 'y'))
                && preservesOrder(unit, stride, timestampType);
    }

    static boolean preservesOrder(char unit, int stride, int timestampType) {
        final long second = ColumnType.isTimestampNano(timestampType) ? 1_000_000_000L : 1_000_000L;
        final long width = switch (unit) {
            case 'n' -> ColumnType.isTimestampNano(timestampType) ? 1 : 0;
            case 'u', 'U' -> second / 1_000_000;
            case 'T' -> second / 1_000;
            case 's' -> second;
            case 'm' -> 60 * second;
            case 'h' -> 3_600 * second;
            case 'd' -> 86_400 * second;
            case 'w' -> ColumnType.isTimestampNano(timestampType) ? 0 : 604_800 * second;
            default -> 0;
        };
        return width > 0 ? stride > 0 && stride <= Long.MAX_VALUE / width
                : stride > 0 && (unit == 'M' || unit == 'y');
    }

    static boolean probeStrideFloorTickInversion(
            MonotonicTimestampFunction self,
            LongList intervals,
            Interval scratch,
            TimestampDriver driver,
            long bucketWidth,
            long offset,
            long flooredLo,
            long flooredHi,
            long emptyGapMargin
    ) {
        assert intervals.size() == 2 && bucketWidth > 0;
        long lo = intervals.getQuick(0);
        long hi = intervals.getQuick(1);
        assert hi != Long.MAX_VALUE;
        if (bucketWidth > 1 || (offset != 0 && hi < offset)) {
            if (bucketWidth > 1 && lo != Numbers.LONG_NULL && (offset == 0 || lo > offset)) {
                if (flooredLo == Numbers.LONG_NULL || flooredLo > lo) {
                    return false;
                }
                lo = flooredLo;
            }
            final long nextB;
            if (offset != 0 && hi < offset) {
                nextB = offset;
            } else {
                if (flooredHi == Numbers.LONG_NULL || flooredHi > hi || flooredHi >= Long.MAX_VALUE - bucketWidth) {
                    return false;
                }
                nextB = flooredHi + bucketWidth;
                assert nextB > hi;
            }
            final long lookahead = driver.fromDays(366);
            final boolean isWithinLookahead = nextB <= Long.MIN_VALUE + lookahead || hi >= nextB - lookahead;
            if (self.getTimestampArg() instanceof MonotonicTimestampFunction || isWithinLookahead) {
                assert nextB != Long.MAX_VALUE;
                hi = nextB;
            }
            intervals.setQuick(0, lo);
            intervals.setQuick(1, hi);
        }
        final long probeLo = intervals.getQuick(0);
        final long probeHi = intervals.getQuick(1);
        if (self.invertTimestampIntervals(intervals, 0, scratch) != MonotonicTimestampFunction.EXACT) {
            return false;
        }
        if (intervals.size() == 0) {
            if (emptyGapMargin > 0) {
                MonotonicTimestampFunction.refillWidenedProbe(intervals, probeLo, probeHi, emptyGapMargin);
                return true;
            }
            assert !(self.getTimestampArg() instanceof MonotonicTimestampFunction);
            intervals.add(probeLo, probeHi);
            return true;
        }
        MonotonicTimestampFunction.collapseToEnvelope(intervals);
        return true;
    }

    static class TimestampFloorFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final Function arg;
        private final TimestampDriver.TimestampCeilMethod ceil;
        private final long firstValidBucket;
        private final TimestampDriver.TimestampFloorMethod floor;
        private final boolean isUnderflowing;
        private final CharSequence unit;
        private final long wrapped;

        public TimestampFloorFunction(Function arg, String unit, int timestampType) {
            super(timestampType);
            this.arg = arg;
            this.unit = unit;
            this.floor = timestampDriver.getTimestampFloorMethod(unit);
            final char ceilUnit = ceilUnitChar(unit);
            this.ceil = ceilUnit == 0 ? null : timestampDriver.getTimestampCeilMethod(ceilUnit);
            if (this.ceil != null) {
                if (CommonUtils.isFixedAlignedUnit(ceilUnit)) {
                    final long width = this.ceil.ceil(0);
                    if (width > 1) {
                        this.firstValidBucket = floorFirstValidBucket(width);
                        this.wrapped = floorUnderflowWrapped(width);
                        this.isUnderflowing = shiftInputFloor() < this.firstValidBucket;
                    } else {
                        this.firstValidBucket = Long.MIN_VALUE;
                        this.wrapped = Numbers.LONG_NULL;
                        this.isUnderflowing = false;
                    }
                } else {
                    // Calendar 'M' and 'y' clamp underflowing bucket starts to Long.MIN_VALUE (SQL NULL).
                    this.firstValidBucket = this.ceil.ceil(Long.MIN_VALUE + 1);
                    this.wrapped = Numbers.LONG_NULL;
                    this.isUnderflowing = shiftInputFloor() < this.firstValidBucket;
                }
            } else {
                this.firstValidBucket = Long.MIN_VALUE;
                this.wrapped = Numbers.LONG_NULL;
                this.isUnderflowing = false;
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public final long getTimestamp(Record rec) {
            long ts = arg.getTimestamp(rec);
            return ts == Numbers.LONG_NULL ? Numbers.LONG_NULL : floor.floor(ts);
        }

        @Override
        public Function getTimestampArg() {
            return arg;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return arg.getType() == getType()
                    && (!ColumnType.isTimestampNano(getType()) || (!Chars.equals(unit, "millennium") && !Chars.equals(unit, "week")));
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            if (ceil == null) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
                return EXACT;
            }
            int soundness = EXACT;
            if (isUnderflowing) {
                if (wrapped != Numbers.LONG_NULL && lo <= wrapped && wrapped <= hi) {
                    return NONE;
                }
                if (lo == Numbers.LONG_NULL) {
                    if (hasOpenLowerCastUnderflow()) {
                        soundness = SUPERSET;
                    } else {
                        lo = firstValidBucket;
                    }
                }
            }
            if (lo != Numbers.LONG_NULL && floor.floor(lo) != lo) {
                final long c = ceil.ceil(lo);
                if (c < lo) {
                    return NONE;
                }
                lo = c;
            }
            if (hi != Long.MAX_VALUE) {
                // ceil is the identity for the smallest unit (us/ns), where the bucket is one tick
                final long c = ceil.ceil(hi);
                if (c < hi) {
                    return NONE;
                }
                hi = c == hi ? hi : c - 1;
            }
            io.of(lo, hi);
            return soundness;
        }

        @Override
        public long minOutputTimestamp() {
            if (ceil == null) {
                return Long.MIN_VALUE + 1;
            }
            final long inFloor = shiftInputFloor();
            if (inFloor >= 0) {
                return 0L;
            }
            return isUnderflowing ? Long.MIN_VALUE + 1 : floor.floor(inFloor);
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert intervals.size() == 2 && ceil != null;
            long lo = intervals.getQuick(0);
            long hi = intervals.getQuick(1);
            assert hi != Long.MAX_VALUE;
            if (lo != Numbers.LONG_NULL) {
                final long flooredLo = floor.floor(lo);
                if (flooredLo == Numbers.LONG_NULL || flooredLo > lo) {
                    return false;
                }
                lo = flooredLo;
            }
            final long nextHi = ceil.ceil(hi);
            if (nextHi < hi) {
                return false;
            }
            assert nextHi != Long.MAX_VALUE;
            intervals.setQuick(0, lo);
            intervals.setQuick(1, nextHi);
            return MonotonicTimestampFunction.super.probeTickInversionExact(intervals, scratch);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(TimestampFloorFunctionFactory.NAME).val("('").val(unit).val("',").val(getArg()).val(')');
        }

        private static char ceilUnitChar(CharSequence unit) {
            if (Chars.equals(unit, "second")) {
                return 's';
            }
            if (Chars.equals(unit, "minute")) {
                return 'm';
            }
            if (Chars.equals(unit, "hour")) {
                return 'h';
            }
            if (Chars.equals(unit, "day")) {
                return 'd';
            }
            if (Chars.equals(unit, "month")) {
                return 'M';
            }
            if (Chars.equals(unit, "year")) {
                return 'y';
            }
            if (Chars.equals(unit, "millisecond")) {
                return 'T';
            }
            if (Chars.equals(unit, "microsecond")) {
                return 'U';
            }
            if (Chars.equals(unit, "nanosecond")) {
                return 'n';
            }
            return 0;
        }
    }

    static class TimestampFloorWithStrideFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final char addUnit;
        private final Function arg;
        private final long bucketWidth;
        private final long firstValidBucket;
        private final TimestampDriver.TimestampFloorWithStrideMethod floor;
        private final boolean isUnderflowing;
        private final int stride;
        private final CharSequence unit;
        private final long wrapped;

        public TimestampFloorWithStrideFunction(Function arg, String unit, int stride, int timestampType) {
            super(timestampType);
            this.arg = arg;
            this.unit = unit;
            this.stride = stride;
            this.floor = timestampDriver.getTimestampFloorWithStrideMethod(unit);
            this.addUnit = fixedStrideUnitChar(unit);
            this.bucketWidth = computeBucketWidth();
            if (this.bucketWidth > 1) {
                this.firstValidBucket = floorFirstValidBucket(this.bucketWidth);
                this.wrapped = floorUnderflowWrapped(this.bucketWidth);
                this.isUnderflowing = shiftInputFloor() < this.firstValidBucket;
            } else {
                this.firstValidBucket = Long.MIN_VALUE;
                this.wrapped = Numbers.LONG_NULL;
                this.isUnderflowing = false;
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public final long getTimestamp(Record rec) {
            long ts = arg.getTimestamp(rec);
            return ts == Numbers.LONG_NULL ? Numbers.LONG_NULL : floor.floor(ts, stride);
        }

        @Override
        public Function getTimestampArg() {
            return arg;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return arg.getType() == getType()
                    && preservesOrder(Chars.equals(unit, "week") ? 'w' : TimestampFloorFunction.ceilUnitChar(unit), stride, getType());
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            if (bucketWidth == 0) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
                return EXACT;
            }
            int soundness = EXACT;
            if (isUnderflowing) {
                if (wrapped != Numbers.LONG_NULL && lo <= wrapped && wrapped <= hi) {
                    return NONE;
                }
                if (lo == Numbers.LONG_NULL) {
                    if (hasOpenLowerCastUnderflow()) {
                        soundness = SUPERSET;
                    } else {
                        lo = firstValidBucket;
                    }
                }
            }
            if (lo != Numbers.LONG_NULL) {
                final long b = floor.floor(lo, stride);
                if (b != lo) {
                    final long c = timestampDriver.add(b, addUnit, stride);
                    if (c < lo) {
                        return NONE;
                    }
                    lo = c;
                }
            }
            if (hi != Long.MAX_VALUE) {
                final long c = timestampDriver.add(floor.floor(hi, stride), addUnit, stride);
                if (c <= hi) {
                    return NONE;
                }
                hi = c - 1;
            }
            io.of(lo, hi);
            return soundness;
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            return bucketWidth > 0 && !(isUnderflowing && isWrappedWithinWallClockRange(wrapped, getType()));
        }

        @Override
        public long minOutputTimestamp() {
            if (bucketWidth == 0) {
                return Long.MIN_VALUE + 1;
            }
            final long inFloor = shiftInputFloor();
            if (inFloor >= 0) {
                return 0L;
            }
            return isUnderflowing ? Long.MIN_VALUE + 1 : floor.floor(inFloor, stride);
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert intervals.size() == 2 && bucketWidth > 1;
            final long lo = intervals.getQuick(0);
            final long hi = intervals.getQuick(1);
            final long flooredLo = lo != Numbers.LONG_NULL ? floor.floor(lo, stride) : lo;
            final long flooredHi = floor.floor(hi, stride);
            return probeStrideFloorTickInversion(
                    this,
                    intervals,
                    scratch,
                    timestampDriver,
                    bucketWidth,
                    0L,
                    flooredLo,
                    flooredHi,
                    0L
            );
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(TimestampFloorFunctionFactory.NAME).val("('").val(unit).val("',").val(getArg()).val(')');
        }

        private static char fixedStrideUnitChar(CharSequence unit) {
            if (Chars.equals(unit, "second")) {
                return 's';
            }
            if (Chars.equals(unit, "minute")) {
                return 'm';
            }
            if (Chars.equals(unit, "hour")) {
                return 'h';
            }
            if (Chars.equals(unit, "day")) {
                return 'd';
            }
            if (Chars.equals(unit, "millisecond")) {
                return 'T';
            }
            if (Chars.equals(unit, "microsecond")) {
                // 'u', not 'U': add()/dateadd use the lowercase microsecond unit, ceil/floor the upper
                return 'u';
            }
            if (Chars.equals(unit, "nanosecond")) {
                return 'n';
            }
            return 0;
        }

        // Returns the bucket width when add() reproduces the floor's bucket boundaries, zero
        // otherwise; a sub-resolution stride (e.g. nanoseconds on a micro column) stays a row filter.
        private long computeBucketWidth() {
            if (addUnit == 0 || isSubResolutionNanoFloor(addUnit, getType())) {
                return 0;
            }
            final long b0 = floor.floor(0, stride);
            final long next = timestampDriver.add(b0, addUnit, stride);
            if (next > b0) {
                assert floor.floor(next, stride) == next && floor.floor(next - 1, stride) == b0;
                return next - b0;
            }
            return 0;
        }
    }
}
