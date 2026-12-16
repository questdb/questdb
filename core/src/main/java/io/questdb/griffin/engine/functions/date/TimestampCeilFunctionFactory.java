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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;

public class TimestampCeilFunctionFactory implements FunctionFactory {
    @Override
    public String getSignature() {
        return "timestamp_ceil(sN)";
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
                final Function result = new TimestampCeilFunction(args.getQuick(1), c, ColumnType.getHigherPrecisionTimestampType(ColumnType.getTimestampType(args.getQuick(1).getType()), ColumnType.TIMESTAMP_MICRO));
                Misc.free(kind);
                return result;
            case 0:
                throw SqlException.position(argPositions.getQuick(0)).put("invalid unit 'null'");
            default:
                throw SqlException.position(argPositions.getQuick(0)).put("invalid unit '").put(c).put('\'');
        }
    }

    static class TimestampCeilFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final Function arg;
        private final TimestampDriver.TimestampCeilMethod ceil;
        private final long fixedSize;
        private final boolean isWrapping;
        private final char symbol;
        private final long topBucket;
        private final long wrapped;

        public TimestampCeilFunction(Function arg, char symbol, int timestampType) {
            super(timestampType);
            this.ceil = timestampDriver.getTimestampCeilMethod(symbol);
            this.arg = arg;
            this.symbol = symbol;
            // Only fixed-size, epoch-aligned units have boundaries at integer
            // multiples of the bucket size, which the arithmetic inverse needs.
            this.fixedSize = CommonUtils.isFixedAlignedUnit(symbol) ? ceil.ceil(0) : 0;
            if (fixedSize > 0) {
                this.topBucket = (Long.MAX_VALUE / fixedSize) * fixedSize;
                this.wrapped = topBucket + fixedSize;
                // A bare micros designated column is capped at 9999-12-31, far below topBucket
                // (year 294247), so ceil cannot wrap. Composed chains and nanos columns report
                // Long.MAX_VALUE from shiftInputCeiling() and stay conservative.
                this.isWrapping = shiftInputCeiling(timestampType) >= topBucket;
            } else {
                this.topBucket = 0;
                this.wrapped = 0;
                this.isWrapping = false;
            }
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
        public long minOutputTimestamp() {
            // Without wraparound, fixed-unit ceil applies to a direct non-negative column and
            // rounds upward, so every non-null output stays non-negative.
            assert fixedSize <= 0 || isWrapping || shiftInputFloor() >= 0;
            return fixedSize > 0 && !isWrapping ? 0L : Long.MIN_VALUE + 1;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return arg.getType() == getType() && (ColumnType.isTimestampMicro(getType()) || symbol == 'n');
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            if (fixedSize <= 0) {
                return NONE;
            }
            long lo = io.getLo();
            long hi = io.getHi();
            if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
                // An interval open at both ends constrains nothing; leave it untouched so
                // runtime-bound probes and isExactForFiniteIntervals() do not clip hi into a
                // finite bound that makes inner positive shifts decline.
                return EXACT;
            }
            if (isWrapping) {
                if (lo == Numbers.LONG_NULL) {
                    // ceil rounds the top partial bucket past Long.MAX_VALUE, wrapping to a low
                    // value; with an open lower but finite upper bound that wrapped value matches
                    // and splits the preimage into two disjoint ranges.
                    return NONE;
                }
                // ceil rounds the top partial bucket [topBucket, Long.MAX_VALUE] past Long.MAX_VALUE,
                // wrapping to wrapped = topBucket + fixedSize near Long.MIN_VALUE. When wrapped falls
                // inside [lo, hi] (including open-upper hi == Long.MAX_VALUE), the top bucket matches
                // the predicate and either splits a finite preimage or prevents capping an open upper end.
                assert wrapped != Numbers.LONG_NULL;
                if (lo <= wrapped && wrapped <= hi) {
                    return NONE;
                }
            }
            if (lo != Numbers.LONG_NULL) {
                final long ql = Numbers.ceilDiv(lo, fixedSize) - 1;
                if (mulOverflows(ql, fixedSize)) {
                    return NONE;
                }
                lo = ql * fixedSize;
            }
            if (hi == Long.MAX_VALUE) {
                if (!isWrapping) {
                    // No storable input reaches topBucket, so an open upper bound stays open.
                    io.of(lo, Long.MAX_VALUE);
                    return EXACT;
                }
                if (hasOpenUpperCastOverflow()) {
                    // Keep the upper bound open when an inner widening cast can throw on overflow so
                    // the cast layer still observes Long.MAX_VALUE and preserves the error.
                    io.of(lo, Long.MAX_VALUE);
                    return SUPERSET;
                }
                // Cap an open upper end at the largest timestamp whose ceil stays in-domain,
                // excluding the wrapping top bucket.
                io.of(lo, topBucket - 1);
                return EXACT;
            }
            final long qh = Math.floorDiv(hi, fixedSize);
            if (mulOverflows(qh, fixedSize)) {
                return NONE;
            }
            final long prod = qh * fixedSize;
            if (prod == Long.MIN_VALUE) {
                return NONE;
            }
            hi = prod - 1;
            io.of(lo, hi);
            return EXACT;
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert intervals.size() == 2 && fixedSize > 1;
            final long hi = intervals.getQuick(1);
            assert hi != Long.MAX_VALUE;
            final long q = Math.floorDiv(hi, fixedSize) + 1;
            if (mulOverflows(q, fixedSize)) {
                return false;
            }
            final long nextHi = q * fixedSize;
            assert nextHi > hi && nextHi != Long.MAX_VALUE;
            intervals.setQuick(1, nextHi);
            return MonotonicTimestampFunction.super.probeTickInversionExact(intervals, scratch);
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
    }
}
