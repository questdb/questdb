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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

public class CastTimestampToTimestampFunctionFactory implements FunctionFactory {

    @Override
    public String getSignature() {
        return "cast(Nn)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function arg = args.getQuick(0);
        final int leftTimestampType = arg.getType();
        final int rightTimestampType = args.getQuick(1).getType();
        if (ColumnType.isTimestamp(leftTimestampType)) {
            if (leftTimestampType == rightTimestampType) {
                // Identity cast: arg is already a timestamp of the target type.
                // Return it unwrapped so that callers inspecting the argument
                // (e.g. ColumnFunction.unwrap for twap(price, ts::timestamp))
                // can still recognize a plain designated-timestamp column.
                Misc.free(args.getQuick(1));
                return arg;
            }
            final Function result = new Func(arg, leftTimestampType, rightTimestampType);
            Misc.free(args.getQuick(1));
            return result;
        }
        // Non-timestamp source (e.g. long): reinterpret its raw value as the
        // target timestamp type.
        final Function result = new CastLongToTimestampFunctionFactory.Func(arg, rightTimestampType);
        Misc.free(args.getQuick(1));
        return result;
    }

    public static class Func extends AbstractCastToTimestampFunction implements MonotonicTimestampFunction {
        private static final long NANOS_PER_MICRO = 1000;
        private final int leftTimestampType;

        public Func(Function arg, int leftTimestampType, int rightTimestampType) {
            super(arg, rightTimestampType);
            this.leftTimestampType = leftTimestampType;
        }

        @Override
        public long getTimestamp(Record rec) {
            return timestampDriver.from(arg.getLong(rec), leftTimestampType);
        }

        @Override
        public Function getTimestampArg() {
            return getArg();
        }

        @Override
        public boolean hasOpenLowerCastUnderflow() {
            // newInstance unwraps identity casts, so a micro source always widens to nano.
            return (ColumnType.isTimestampMicro(leftTimestampType) && arg instanceof MonotonicTimestampFunction)
                    || MonotonicTimestampFunction.super.hasOpenLowerCastUnderflow();
        }

        @Override
        public boolean hasOpenUpperCastOverflow() {
            return ColumnType.isTimestampMicro(leftTimestampType)
                    || MonotonicTimestampFunction.super.hasOpenUpperCastOverflow();
        }

        @Override
        public boolean preservesTimestampOrder() {
            return ColumnType.isTimestampNano(leftTimestampType) && ColumnType.isTimestampMicro(getType());
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            long lo = io.getLo();
            long hi = io.getHi();
            final int outType = getType();
            final int soundness;
            if (ColumnType.isTimestampNano(outType) && ColumnType.isTimestampMicro(leftTimestampType)) {
                // widening micro -> nano is lossless; the bound is resolved at nano precision
                if (lo != Numbers.LONG_NULL) {
                    lo = Numbers.ceilDiv(lo, NANOS_PER_MICRO);
                }
                if (hi != Long.MAX_VALUE) {
                    hi = Math.floorDiv(hi, NANOS_PER_MICRO);
                    // an open lower bound stays exact directly on a non-negative designated timestamp,
                    // but an inner monotonic expression (e.g. ts - k) can underflow the nano domain and
                    // throw on cast at runtime, so keep the filter to preserve that error
                    soundness = lo == Numbers.LONG_NULL && arg instanceof MonotonicTimestampFunction ? SUPERSET : EXACT;
                } else {
                    // a micro value beyond the nano domain throws on cast at runtime; leaving the upper
                    // bound open and keeping the filter preserves that error rather than pruning the row
                    soundness = SUPERSET;
                }
            } else if (ColumnType.isTimestampMicro(outType) && ColumnType.isTimestampNano(leftTimestampType)) {
                // narrowing nano -> micro: the bound, resolved in the micro domain, loses the
                // sub-microsecond bits the runtime comparison still sees, so each finite end is
                // widened by a microsecond to stay a sound superset and the filter is kept
                if (lo != Numbers.LONG_NULL) {
                    if (lo <= Long.MIN_VALUE / NANOS_PER_MICRO + 1 || lo > Long.MAX_VALUE / NANOS_PER_MICRO) {
                        return NONE;
                    }
                    lo = (lo - 1) * NANOS_PER_MICRO;
                }
                if (hi != Long.MAX_VALUE) {
                    if (hi < Long.MIN_VALUE / NANOS_PER_MICRO || hi >= Long.MAX_VALUE / NANOS_PER_MICRO - 1) {
                        return NONE;
                    }
                    hi = (hi + 1) * NANOS_PER_MICRO + (NANOS_PER_MICRO - 1);
                }
                soundness = SUPERSET;
            } else {
                return NONE;
            }
            io.of(lo, hi);
            return soundness;
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            // The cast changes the precision, as an identity cast is its own argument, so a cast from
            // micro widens to nano, which inverts every finite upper end exactly, see above
            return ColumnType.isTimestampMicro(leftTimestampType);
        }

        @Override
        public long minOutputTimestamp() {
            // Micro-to-nano widening throws on overflow rather than wrapping negative, and
            // nano-to-micro narrowing preserves sign, so non-negative inputs stay non-negative.
            return shiftInputFloor() >= 0 ? 0L : Long.MIN_VALUE + 1;
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert intervals.size() == 2;
            final long prevLo = intervals.getQuick(0);
            final long prevHi = intervals.getQuick(1);
            assert prevHi != Long.MAX_VALUE;
            final int soundness = invertTimestampIntervals(intervals, 0, scratch);
            assert soundness == EXACT;
            if (intervals.size() == 0) {
                assert ColumnType.isTimestampNano(getType()) && ColumnType.isTimestampMicro(leftTimestampType);
                assert prevLo != Numbers.LONG_NULL;
                final long lo = Math.floorDiv(prevLo, NANOS_PER_MICRO);
                final long hi = Math.floorDiv(prevHi, NANOS_PER_MICRO) + 1;
                intervals.add(lo, hi);
                return true;
            }
            MonotonicTimestampFunction.collapseToEnvelope(intervals);
            return true;
        }
    }
}
