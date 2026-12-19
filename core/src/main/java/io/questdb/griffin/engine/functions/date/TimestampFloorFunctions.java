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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Chars;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.CommonUtils;

/**
 * Functions used by both data_trunc() and timestamp_floor() as these functions have overlapping behaviour.
 */
final class TimestampFloorFunctions {

    private TimestampFloorFunctions() {
    }

    /**
     * Rejects a stride whose buckets, the stride times the width of the unit, exceed the long range of the
     * timestamp type, so that no floor multiplies them into a wrapped width. Calendar units have no fixed width and
     * take any stride.
     */
    static void validateStride(int timestampType, int stride, char unit, int position) throws SqlException {
        final long maxStride = ColumnType.getTimestampDriver(timestampType).getMaxUnitValue(unit);
        if (maxStride > 0 && stride > maxStride) {
            throw SqlException.position(position).put("stride is out of range for the timestamp type [stride=").put(stride)
                    .put(", max=").put(maxStride).put(']');
        }
    }

    // Returns the width of the floor's buckets when add() steps from one bucket boundary to the
    // next one, zero otherwise. Calendar units yield zero. The bucket cache narrows the result
    // further, see TimestampFloorUtcBucketCachingFunction.
    static long computeFloorBucketWidth(
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOriginMethod floorFunc,
            char unit,
            int stride,
            long origin
    ) {
        if (!CommonUtils.isFixedAlignedUnit(unit)) {
            return 0;
        }
        final long b0 = floorFunc.floor(origin != Numbers.LONG_NULL ? origin : 0, stride, origin);
        final long next = timestampDriver.add(b0, TimestampDriver.addUnit(unit), stride);
        if (next > b0 && floorFunc.floor(next, stride, origin) == next && floorFunc.floor(next - 1, stride, origin) == b0) {
            return next - b0;
        }
        return 0;
    }

    static int invertFloor(Interval io, TimestampDriver timestampDriver, String unit) {
        return TimestampFloorFunction.invert(io, timestampDriver.getTimestampFloorMethod(unit), TimestampFloorFunction.ceilMethod(timestampDriver, unit));
    }

    static int invertFloorWithStride(Interval io, TimestampDriver timestampDriver, String unit, int stride) {
        final TimestampDriver.TimestampFloorWithStrideMethod floor = timestampDriver.getTimestampFloorWithStrideMethod(unit);
        final char addUnit = TimestampFloorWithStrideFunction.fixedStrideUnitChar(unit);
        return TimestampFloorWithStrideFunction.invert(io, timestampDriver, floor, addUnit, stride,
                TimestampFloorWithStrideFunction.isExactlyInvertible(timestampDriver, floor, addUnit, stride));
    }

    static boolean isFloorExactlyInvertible(
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOriginMethod floorFunc,
            char unit,
            int stride,
            long origin
    ) {
        // computeFloorBucketWidth() returns next - b0 only when next > b0, so a non-zero width
        // holds exactly when add() reproduces the floor's bucket boundaries.
        return computeFloorBucketWidth(timestampDriver, floorFunc, unit, stride, origin) != 0;
    }

    /**
     * The {@code preservesTimestampOrder()} of {@link TimestampFloorFunction} over an argument of
     * {@code argumentType}, returning {@code type}.
     */
    static boolean preservesFloorOrder(int argumentType, int type, CharSequence unit) {
        return argumentType == type
                && (!ColumnType.isTimestampNano(type) || (!Chars.equals(unit, "millennium") && !Chars.equals(unit, "week")));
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

    /**
     * The {@code preservesTimestampOrder()} of {@link TimestampFloorWithStrideFunction} over an argument of
     * {@code argumentType}, returning {@code type}.
     */
    static boolean preservesStrideFloorOrder(int argumentType, int type, CharSequence unit, int stride) {
        return argumentType == type
                && preservesOrder(Chars.equals(unit, "week") ? 'w' : TimestampFloorFunction.ceilUnitChar(unit), stride, type);
    }

    static class TimestampFloorFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final Function arg;
        private final TimestampDriver.TimestampCeilMethod ceil;
        private final TimestampDriver.TimestampFloorMethod floor;
        private final CharSequence unit;

        public TimestampFloorFunction(Function arg, String unit, int timestampType) {
            super(timestampType);
            this.arg = arg;
            this.unit = unit;
            this.floor = timestampDriver.getTimestampFloorMethod(unit);
            this.ceil = ceilMethod(timestampDriver, unit);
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
            return preservesFloorOrder(arg.getType(), getType(), unit);
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invert(io, floor, ceil);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(TimestampFloorFunctionFactory.NAME).val("('").val(unit).val("',").val(getArg()).val(')');
        }

        static TimestampDriver.TimestampCeilMethod ceilMethod(TimestampDriver timestampDriver, CharSequence unit) {
            final char ceilUnit = ceilUnitChar(unit);
            return ceilUnit == 0 ? null : timestampDriver.getTimestampCeilMethod(ceilUnit);
        }

        static int invert(Interval io, TimestampDriver.TimestampFloorMethod floor, TimestampDriver.TimestampCeilMethod ceil) {
            if (ceil == null) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo != Numbers.LONG_NULL && floor.floor(lo) != lo) {
                final long c = ceil.ceil(lo);
                if (c == Long.MAX_VALUE) {
                    // the ceiling saturates: no bucket starts at or after lo
                    io.of(Long.MAX_VALUE, Numbers.LONG_NULL);
                    return EXACT;
                }
                lo = c;
            }
            if (hi != Long.MAX_VALUE) {
                // ceil is the identity for the smallest unit (us/ns), where the bucket is one tick, and
                // saturates when hi lies in the bucket that reaches past the largest value
                final long c = ceil.ceil(hi);
                hi = c == hi || c == Long.MAX_VALUE ? c : c - 1;
            }
            io.of(lo, hi);
            return EXACT;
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
        private final TimestampDriver.TimestampFloorWithStrideMethod floor;
        private final boolean isExactlyInvertible;
        private final int stride;
        private final CharSequence unit;

        public TimestampFloorWithStrideFunction(Function arg, String unit, int stride, int timestampType) {
            super(timestampType);
            this.arg = arg;
            this.unit = unit;
            this.stride = stride;
            this.floor = timestampDriver.getTimestampFloorWithStrideMethod(unit);
            this.addUnit = fixedStrideUnitChar(unit);
            this.isExactlyInvertible = isExactlyInvertible(timestampDriver, floor, addUnit, stride);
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
            return preservesStrideFloorOrder(arg.getType(), getType(), unit, stride);
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invert(io, timestampDriver, floor, addUnit, stride, isExactlyInvertible);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(TimestampFloorFunctionFactory.NAME).val("('").val(unit).val("',").val(getArg()).val(')');
        }

        static int invert(
                Interval io,
                TimestampDriver timestampDriver,
                TimestampDriver.TimestampFloorWithStrideMethod floor,
                char addUnit,
                int stride,
                boolean isExactlyInvertible
        ) {
            if (!isExactlyInvertible) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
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
            return EXACT;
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

        // EXACT only when add() reproduces the floor's bucket boundaries; a sub-resolution
        // stride (e.g. nanoseconds on a micro column) does not, and must stay a row filter.
        static boolean isExactlyInvertible(TimestampDriver timestampDriver, TimestampDriver.TimestampFloorWithStrideMethod floor, char addUnit, int stride) {
            if (addUnit == 0) {
                return false;
            }
            final long b0 = floor.floor(0, stride);
            final long next = timestampDriver.add(b0, addUnit, stride);
            return next > b0 && floor.floor(next, stride) == next && floor.floor(next - 1, stride) == b0;
        }
    }
}
