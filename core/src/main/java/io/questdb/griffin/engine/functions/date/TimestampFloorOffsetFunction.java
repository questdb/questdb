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

import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;

public final class TimestampFloorOffsetFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
    private final char addUnit;
    private final Function arg;
    private final long bucketWidth;
    private final long firstValidBucket;
    private final TimestampDriver.TimestampFloorWithOffsetMethod floor;
    private final boolean isUnderflowing;
    private final String name;
    private final long offset;
    private final int stride;
    private final char unit;
    private final long wrapped;

    public TimestampFloorOffsetFunction(String name, Function arg, char unit, int stride, long offset, int timestampType) {
        super(timestampType);
        this.arg = arg;
        this.name = name;
        this.stride = stride;
        this.offset = offset;
        this.unit = unit;
        // add()/dateadd use the lowercase microsecond unit while ceil/floor use the uppercase one
        this.addUnit = unit == 'U' ? 'u' : unit;
        floor = this.timestampDriver.getTimestampFloorWithOffsetMethod(unit);
        this.bucketWidth = AbstractTimestampFloorFromOffsetFunctionFactory.computeFloorBucketWidth(
                this.timestampDriver, floor, unit, stride, offset
        );
        if (offset == 0 && this.bucketWidth > 1) {
            this.firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(this.bucketWidth);
            this.wrapped = TimestampFloorFunctions.floorUnderflowWrapped(this.bucketWidth);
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
    public long getTimestamp(Record rec) {
        final long ts = arg.getTimestamp(rec);
        return ts == Numbers.LONG_NULL ? Numbers.LONG_NULL : floor.floor(ts, stride, offset);
    }

    @Override
    public Function getTimestampArg() {
        return arg;
    }

    @Override
    public boolean preservesTimestampOrder() {
        return offset >= 0 && arg.getType() == getType()
                && ((unit == 'w' && offset > 0 && stride > 0)
                || TimestampFloorFunctions.preservesOrder(unit, stride, getType()));
    }

    @Override
    public int invertTimestampInterval(Interval io) {
        if (bucketWidth == 0) {
            return NONE;
        }
        long lo = io.getLo();
        long hi = io.getHi();
        // below the origin every timestamp floors to the origin
        if (offset != 0) {
            if (hi != Long.MAX_VALUE && hi < offset) {
                io.of(Long.MAX_VALUE, Numbers.LONG_NULL);
                return EXACT;
            }
            if (lo != Numbers.LONG_NULL && lo <= offset) {
                lo = Numbers.LONG_NULL;
            }
        }
        if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
            io.of(lo, hi);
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
            final long b = floor.floor(lo, stride, offset);
            if (b != lo) {
                final long c = timestampDriver.add(b, addUnit, stride);
                if (c < lo) {
                    return NONE;
                }
                lo = c;
            }
        }
        if (hi != Long.MAX_VALUE) {
            final long c = timestampDriver.add(floor.floor(hi, stride, offset), addUnit, stride);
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
        return bucketWidth > 0 && !(isUnderflowing && TimestampFloorFunctions.isWrappedWithinWallClockRange(wrapped, getType()));
    }

    @Override
    public long minOutputTimestamp() {
        if (bucketWidth == 0) {
            return Long.MIN_VALUE + 1;
        }
        if (offset > 0) {
            return 0L;
        }
        if (offset == 0) {
            final long inFloor = shiftInputFloor();
            if (inFloor >= 0) {
                return 0L;
            }
            return isUnderflowing ? Long.MIN_VALUE + 1 : floor.floor(inFloor, stride, 0);
        }
        return Long.MIN_VALUE + 1;
    }

    @Override
    public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
        assert intervals.size() == 2;
        final long lo = intervals.getQuick(0);
        final long hi = intervals.getQuick(1);
        final long flooredLo = bucketWidth > 1 && lo != Numbers.LONG_NULL && (offset == 0 || lo > offset)
                ? floor.floor(lo, stride, offset)
                : lo;
        final long flooredHi = bucketWidth > 1 && (offset == 0 || hi >= offset)
                ? floor.floor(hi, stride, offset)
                : hi;
        return TimestampFloorFunctions.probeStrideFloorTickInversion(
                this,
                intervals,
                scratch,
                timestampDriver,
                bucketWidth,
                offset,
                flooredLo,
                flooredHi,
                0L
        );
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(name).val("('");
        sink.val(stride);
        sink.val(unit).val("',");
        sink.val(getArg());
        if (offset != 0) {
            sink.val(",'").val(timestampDriver.toMSecString(offset)).val('\'');
        }
        sink.val(')');
    }

    @Override
    public boolean widensLowerBoundToOpen() {
        return offset != 0;
    }
}
