/*+******************************************************************************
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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Shared base for {@link TimestampFloorFromOffsetFunctionFactory} and
 * {@link TimestampFloorFromOffsetUtcFunctionFactory}.
 * <p>
 * Both factories floor timestamps with modulo relative to a timestamp from
 * 1970-01-01, as well as an offset from the epoch start. The difference is
 * in the return value when a timezone is specified:
 * <ul>
 *     <li>{@code timestamp_floor} returns floored <b>local time</b></li>
 *     <li>{@code timestamp_floor_utc} returns floored local time converted
 *         back to <b>UTC</b></li>
 * </ul>
 * Subclasses provide {@link #getName()} and {@link #isReturnUtc()} to
 * control these two aspects.
 */
abstract class AbstractTimestampFloorFromOffsetFunctionFactory implements FunctionFactory {
    private static final long MIN_GAP_MINUTES = 15;
    private static final long MIN_GAP_SECONDS = MIN_GAP_MINUTES * 60;
    private static final long MIN_GAP_MILLIS = MIN_GAP_SECONDS * 1000;
    private static final long MIN_GAP_MICROS = MIN_GAP_MILLIS * 1000;
    private static final long MIN_GAP_NANOS = MIN_GAP_MICROS * 1000;

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final String name = getName();
        final boolean returnUtc = isReturnUtc();
        final CharSequence unitStr = args.getQuick(0).getStrA(null);
        final int stride = CommonUtils.getStrideMultiple(unitStr, argPositions.getQuick(0));
        final char unit = CommonUtils.getStrideUnit(unitStr, argPositions.getQuick(0));
        final int unitPos = argPositions.getQuick(0);
        final Function timestampFunc = args.getQuick(1);
        int timestampType = ColumnType.getHigherPrecisionTimestampType(ColumnType.getTimestampType(timestampFunc.getType()), ColumnType.TIMESTAMP_MICRO);
        TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        long from = args.getQuick(2).getTimestamp(null);
        if (from == Numbers.LONG_NULL) {
            from = 0;
        } else {
            from = timestampDriver.from(from, ColumnType.getTimestampType(args.getQuick(2).getType()));
        }
        final Function offsetFunc = args.getQuick(3);
        final int offsetPos = argPositions.getQuick(3);
        final Function timezoneFunc = args.getQuick(4);
        final int timezonePos = argPositions.getQuick(4);
        validateUnit(unit, unitPos);
        String offsetStr = null;
        long offset = 0;
        if (offsetFunc.isConstant()) {
            final CharSequence o = offsetFunc.getStrA(null);
            if (o != null) {
                final long val = Dates.parseOffset(o);
                if (val == Numbers.LONG_NULL) {
                    // bad value for offset
                    throw SqlException.$(offsetPos, "invalid offset: ").put(o);
                }
                offset = timestampDriver.fromMinutes(Numbers.decodeLowInt(val));
            }
            offsetStr = Chars.toString(o);
        }

        final Function result;
        if (timezoneFunc.isConstant()) {
            final CharSequence tz = timezoneFunc.getStrA(null);
            long tzOffset = 0;
            TimeZoneRules tzRules = null;
            if (tz != null) {
                final int hi = tz.length();
                final long l = Dates.parseOffset(tz, 0, hi);
                if (l == Long.MIN_VALUE) {
                    try {
                        tzRules = DateLocaleFactory.EN_LOCALE.getZoneRules(
                                Numbers.decodeLowInt(DateLocaleFactory.EN_LOCALE.matchZone(tz, 0, hi)), timestampDriver.getTZRuleResolution()
                        );
                    } catch (NumericException e) {
                        throw SqlException.$(timezonePos, "invalid timezone: ").put(tz);
                    }

                    if (tzRules.hasFixedOffset()) {
                        tzOffset = tzRules.getOffset(0);
                        tzRules = null;
                    }
                } else {
                    tzOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(l));
                }
            }

            final String tzStr = Chars.toString(tz);

            if (tzRules == null) { // no timezone or fixed offset rules case
                if (offsetFunc.isConstant()) {
                    result = createAllConstFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, tzOffset, tzStr, timestampType);
                } else if (offsetFunc.isRuntimeConstant()) {
                    result = new RuntimeConstOffsetFunction(name, returnUtc, timestampFunc, stride, unit, from, offsetFunc, offsetPos, tzOffset, tzStr, timestampType);
                } else {
                    throw SqlException.$(offsetPos, "const or runtime const expected");
                }
            } else if (offsetFunc.isConstant()) {
                result = createAllConstTzFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, tzRules, tzStr, timestampType, timestampDriver);
            } else if (offsetFunc.isRuntimeConstant()) {
                result = new RuntimeConstOffsetDstGapAwareFunc(name, returnUtc, timestampFunc, stride, unit, from, offsetFunc, offsetPos, tzRules, tzStr, timestampType);
            } else {
                throw SqlException.$(offsetPos, "const or runtime const expected");
            }
        } else if (timezoneFunc.isRuntimeConstant()) {
            if (offsetFunc.isConstant()) {
                result = createRuntimeConstTzFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, timezoneFunc, timezonePos, timestampType, timestampDriver);
            } else if (offsetFunc.isRuntimeConstant()) {
                result = new AllRuntimeConstDstGapAwareFunc(name, returnUtc, timestampFunc, stride, unit, from, offsetFunc, offsetPos, timezoneFunc, timezonePos, timestampType);
            } else {
                throw SqlException.$(offsetPos, "const or runtime const expected");
            }
        } else {
            throw SqlException.$(timezonePos, "const or runtime const expected");
        }

        // The returned function keeps the timestamp argument, and keeps the offset and the
        // timezone arguments only when they are runtime constants.
        Misc.free(args.getQuick(0));
        Misc.free(args.getQuick(2));
        if (offsetFunc.isConstant()) {
            Misc.free(offsetFunc);
        }
        if (timezoneFunc.isConstant()) {
            Misc.free(timezoneFunc);
        }
        return result;
    }

    // Returns the width of the floor's buckets when add() steps from one bucket boundary to the
    // next one, zero otherwise. Calendar units and nanosecond strides on a microsecond column
    // yield zero.
    static long computeFloorBucketWidth(
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char unit,
            int stride,
            long offset
    ) {
        if (!CommonUtils.isFixedAlignedUnit(unit)
                || TimestampFloorFunctions.isSubResolutionNanoFloor(unit, timestampDriver.getTimestampType())
                || stride > timestampDriver.getMaxUnitValue(unit)
                || offset == Numbers.LONG_NULL) {
            return 0;
        }
        final long b0 = floorFunc.floor(offset, stride, offset);
        // add()/dateadd use the lowercase microsecond unit while ceil/floor use the uppercase one
        final long next = timestampDriver.add(b0, unit == 'U' ? 'u' : unit, stride);
        if (next > b0 && floorFunc.floor(next, stride, offset) == next && floorFunc.floor(next - 1, stride, offset) == b0) {
            return next - b0;
        }
        return 0;
    }

    // A named zone is a constant shift where no transition falls in the bound's window, so the
    // return-local floor inverts exactly there, otherwise it stays SUPERSET.
    static int invertFloorNamedTz(
            Interval io,
            TimestampDriver timestampDriver,
            TimeZoneRules tzRules,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char unit,
            int stride,
            long invertBucketWidth,
            long effectiveOffset,
            boolean returnUtc,
            long minTimestamp,
            long maxTimestamp,
            boolean isNested
    ) {
        final long tzMargin = timestampDriver.fromHours(48);
        final boolean isLowerNearMin = minTimestamp < Long.MIN_VALUE + tzMargin;
        final long maxPosForwardShift;
        if (isLowerNearMin) {
            maxPosForwardShift = tzMargin;
        } else if (returnUtc) {
            maxPosForwardShift = CommonUtils.isSubDayUnit(unit)
                    ? tzRules.getStandardOffset()
                    : Math.max(tzRules.getMaxTailOffset(), tzRules.getMaxTailOffset() - tzRules.getMinTailOffset());
        } else {
            maxPosForwardShift = tzRules.getMaxTailOffset();
        }
        final long maxNegForwardShift = isLowerNearMin ? -tzMargin : 0;
        if (MonotonicTimestampFunction.shiftWrapsIntoRange(maxPosForwardShift, io.getLo(), io.getHi(), minTimestamp, maxTimestamp)
                || MonotonicTimestampFunction.shiftWrapsIntoRange(maxNegForwardShift, io.getLo(), io.getHi(), minTimestamp, maxTimestamp)) {
            return MonotonicTimestampFunction.NONE;
        }
        if (!returnUtc && effectiveOffset == 0 && invertBucketWidth > 0) {
            boolean isTryExactAllowed = true;
            if (invertBucketWidth > 1 && (io.getLo() != Numbers.LONG_NULL || io.getHi() != Long.MAX_VALUE)) {
                final long firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(invertBucketWidth);
                if (TimestampFloorFunctions.isFloorUnderflowing(
                        firstValidBucket, minTimestamp, maxTimestamp, maxPosForwardShift, -tzMargin
                )) {
                    final long effectiveWrapped = floorNamedTzWrapped(tzRules, floorFunc, stride, invertBucketWidth);
                    if (effectiveWrapped != Numbers.LONG_NULL && io.getLo() <= effectiveWrapped && effectiveWrapped <= io.getHi()) {
                        return MonotonicTimestampFunction.NONE;
                    }
                    if (io.getLo() == Numbers.LONG_NULL) {
                        isTryExactAllowed = false;
                    }
                }
            }
            if (isTryExactAllowed
                    && tryFloorNamedTzExact(io, timestampDriver, tzRules, floorFunc, unit, stride, invertBucketWidth, minTimestamp, maxTimestamp, isNested, maxPosForwardShift)) {
                return MonotonicTimestampFunction.EXACT;
            }
        }
        final long minUtcTzOff;
        final long maxUtcTzOff;
        if (!returnUtc) {
            minUtcTzOff = 0;
            maxUtcTzOff = 0;
        } else if (CommonUtils.isSubDayUnit(unit)) {
            final long stdOff = tzRules.getStandardOffset();
            minUtcTzOff = stdOff;
            maxUtcTzOff = stdOff;
        } else {
            // Day-level timestamp_floor_utc() calls getOffset() at both the input timestamp and
            // (flooredLocal - tzOff), so historic offsets can fall outside [minTailOffset, maxTailOffset].
            minUtcTzOff = -tzMargin;
            maxUtcTzOff = tzMargin;
        }
        return invertFloorSuperset(
                io,
                timestampDriver,
                unit,
                stride,
                effectiveOffset,
                maxPosForwardShift,
                maxNegForwardShift,
                minTimestamp,
                maxTimestamp,
                minUtcTzOff,
                maxUtcTzOff
        );
    }

    // Inverts the local floor of a named zone, see floorWithTz(), for a list of intervals exactly, where
    // isFloorNamedTzExact() holds. The floor takes the local time of the timestamp, which no instant
    // has in a gap of the clocks, and a floor that lands strictly inside a gap floors the start of the
    // gap instead. At most one bucket starts strictly inside a gap and ends after it, and only the local
    // times from the end of the gap to the end of that bucket floor elsewhere than the plain floor does.
    // The instants with the local times that floor into the intervals then follow from the conversion
    // of a TICK timezone. The walk over the changes of the clocks and the conversion would overflow near
    // the ends of the range.
    static int invertFloorNamedTzIntervals(
            LongList intervals,
            int startIndex,
            Interval scratch,
            TimestampDriver timestampDriver,
            TimeZoneRules tzRules,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char unit,
            int stride,
            long invertBucketWidth,
            long minTimestamp,
            long maxTimestamp
    ) {
        final long margin = timestampDriver.fromHours(48);
        final boolean isLowerNearMin = minTimestamp < Long.MIN_VALUE + margin;
        final long maxPosForwardShift = isLowerNearMin ? margin : tzRules.getMaxTailOffset();
        final long maxNegForwardShift = isLowerNearMin ? -margin : 0;
        if (MonotonicTimestampFunction.shiftWrapsIntoIntervals(maxPosForwardShift, maxNegForwardShift, intervals, startIndex, minTimestamp, maxTimestamp)) {
            return MonotonicTimestampFunction.NONE;
        }
        final boolean isUnderflowing;
        final long effectiveWrapped;
        if (invertBucketWidth > 1) {
            final long firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(invertBucketWidth);
            isUnderflowing = TimestampFloorFunctions.isFloorUnderflowing(
                    firstValidBucket, minTimestamp, maxTimestamp, maxPosForwardShift, -margin
            );
            effectiveWrapped = isUnderflowing ? floorNamedTzWrapped(tzRules, floorFunc, stride, invertBucketWidth) : Numbers.LONG_NULL;
        } else {
            isUnderflowing = false;
            effectiveWrapped = Numbers.LONG_NULL;
        }
        final long minSafe = Long.MIN_VALUE + 2 * margin;
        final long maxSafe = Long.MAX_VALUE - 2 * margin;
        // add()/dateadd use the lowercase microsecond unit while ceil/floor use the uppercase one
        final char addUnit = unit == 'U' ? 'u' : unit;
        final int size = intervals.size();
        // Cache the last transition-free UTC span [cachedFrom, cachedNextDst) across intervals.
        // Because getNextDST(x) returns the first transition strictly after x, any window
        // [walkLo, walkHi] with cachedFrom <= walkLo and walkHi < cachedNextDst has no
        // transitions in (walkLo, walkHi], so gap adjustment is a no-op.
        long cachedFrom = Long.MAX_VALUE;
        long cachedNextDst = Long.MIN_VALUE;
        for (int i = startIndex; i < size; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (isUnderflowing && (lo != Numbers.LONG_NULL || hi != Long.MAX_VALUE)) {
                if ((effectiveWrapped != Numbers.LONG_NULL && lo <= effectiveWrapped && effectiveWrapped <= hi)
                        || lo == Numbers.LONG_NULL) {
                    intervals.setPos(size);
                    return MonotonicTimestampFunction.NONE;
                }
            }
            scratch.of(lo, hi);
            if (!floorPreimageShifted(scratch, timestampDriver, floorFunc, addUnit, stride, invertBucketWidth, 0, 0, minTimestamp, maxTimestamp, false, false)) {
                intervals.setPos(size);
                return MonotonicTimestampFunction.NONE;
            }
            // the local times that the plain floor floors into the interval
            long pieceLo = scratch.getLo();
            final long pieceHi = scratch.getHi();
            if (pieceLo > pieceHi) {
                continue;
            }
            if (pieceLo != Long.MIN_VALUE || pieceHi != Long.MAX_VALUE) {
                // Besides the piece, the local times that floor into the interval only through a
                // gap lie within a gap and a bucket after the piece (or after pieceLo when the
                // upper end is open), so both finite ends and the end of that bucket must stay
                // 2 * margin inside the long range to keep the walk and conversion overflow-free.
                if (MonotonicTimestampFunction.isIntervalEndNearLongLimits(pieceLo, pieceHi, minSafe, maxSafe)) {
                    intervals.setPos(size);
                    return MonotonicTimestampFunction.NONE;
                }
                final long bucketAnchor = pieceHi != Long.MAX_VALUE ? pieceHi + 1 : pieceLo;
                final long afterBucket = timestampDriver.add(bucketAnchor, addUnit, stride);
                if (afterBucket <= bucketAnchor || afterBucket > maxSafe) {
                    intervals.setPos(size);
                    return MonotonicTimestampFunction.NONE;
                }
                // Only transitions where one of gapBucket/bucket is inside [lo, hi] and the other
                // is outside affect the preimage, which requires the transition to lie within
                // margin of pieceLo (when gapBucket < lo <= bucket) or pieceHi (when
                // gapBucket <= hi < bucket). Interior transitions leave both buckets inside
                // [lo, hi], so wide finite intervals only walk the two endpoint windows in O(1).
                final boolean isTwoWindows = pieceLo != Long.MIN_VALUE && pieceHi != Long.MAX_VALUE
                        && pieceLo + margin < pieceHi - margin;
                long walkLo = (pieceLo != Long.MIN_VALUE ? pieceLo : pieceHi) - margin;
                long walkHi = isTwoWindows ? pieceLo + margin : (pieceHi != Long.MAX_VALUE ? pieceHi : pieceLo) + margin;
                for (int w = 0; ; ) {
                    if (walkLo < cachedFrom || walkHi >= cachedNextDst) {
                        long transition = tzRules.getNextDST(walkLo);
                        if (transition <= walkLo) {
                            intervals.setPos(size);
                            return MonotonicTimestampFunction.NONE;
                        }
                        if (transition > walkHi) {
                            cachedFrom = walkLo;
                            cachedNextDst = transition;
                        } else {
                            long instant = walkLo;
                            long offset = tzRules.getOffset(instant);
                            while (true) {
                                final long nextOffset = tzRules.getOffset(transition);
                                if (nextOffset > offset) {
                                    pieceLo = adjustSpringForwardGap(
                                            timestampDriver, floorFunc, addUnit, stride, lo, hi,
                                            pieceLo, transition + offset, transition + nextOffset, intervals
                                    );
                                }
                                offset = nextOffset;
                                instant = transition;
                                transition = tzRules.getNextDST(instant);
                                if (transition <= instant) {
                                    intervals.setPos(size);
                                    return MonotonicTimestampFunction.NONE;
                                }
                                if (transition > walkHi) {
                                    cachedFrom = instant;
                                    cachedNextDst = transition;
                                    break;
                                }
                            }
                        }
                    }
                    if (!isTwoWindows || w == 1) {
                        break;
                    }
                    w = 1;
                    walkLo = pieceHi - margin;
                    walkHi = pieceHi + margin;
                }
            }
            if (pieceLo <= pieceHi) {
                intervals.add(pieceLo, pieceHi);
            }
        }
        // move the pieces down over the intervals, and join them
        final int pieceSize = intervals.size() - size;
        for (int k = 0; k < pieceSize; k++) {
            intervals.setQuick(startIndex + k, intervals.getQuick(size + k));
        }
        intervals.setPos(startIndex + pieceSize);
        IntervalUtils.sortAndUnionInPlace(intervals, startIndex);
        IntervalUtils.localIntervalsToUtc(tzRules, intervals, startIndex);
        return MonotonicTimestampFunction.EXACT;
    }

    // 48h bounds any zone offset difference (e.g. Samoa's 2011 date-line shift); the
    // floor can drop the input by up to two buckets (DST-gap re-flooring).
    static int invertFloorSuperset(
            Interval io,
            TimestampDriver timestampDriver,
            char unit,
            int stride,
            long effectiveOffset,
            long maxPosForwardShift,
            long maxNegForwardShift,
            long minTimestamp,
            long maxTimestamp,
            long minUtcTzOff,
            long maxUtcTzOff
    ) {
        if (!CommonUtils.isFixedAlignedUnit(unit)
                || TimestampFloorFunctions.isSubResolutionNanoFloor(unit, timestampDriver.getTimestampType())
                || stride > timestampDriver.getMaxUnitValue(unit)
                || effectiveOffset == Numbers.LONG_NULL) {
            return MonotonicTimestampFunction.NONE;
        }
        final long margin = timestampDriver.fromDays(2);
        // add()/dateadd use the lowercase microsecond unit while ceil/floor use the uppercase one
        final long bucket = timestampDriver.add(0, unit == 'U' ? 'u' : unit, stride);
        if (bucket <= 0) {
            return MonotonicTimestampFunction.NONE;
        }
        final long origLo = io.getLo();
        final long origHi = io.getHi();
        long lo = origLo;
        long hi = origHi;
        if (lo != Numbers.LONG_NULL) {
            if (lo < Long.MIN_VALUE + margin) {
                lo = Numbers.LONG_NULL;
            } else {
                final long loWidened = lo - margin;
                // below the origin every timestamp floors to the origin
                lo = effectiveOffset != 0 && loWidened <= effectiveOffset ? Numbers.LONG_NULL : loWidened;
            }
        }
        if (hi != Long.MAX_VALUE) {
            if (bucket > (Long.MAX_VALUE - margin) / 2) {
                hi = Long.MAX_VALUE;
            } else {
                final long widen = 2 * bucket + margin;
                hi = hi > Long.MAX_VALUE - widen ? Long.MAX_VALUE : hi + widen;
            }
        }
        if (MonotonicTimestampFunction.shiftWrapsIntoRange(maxPosForwardShift, lo, hi, minTimestamp, maxTimestamp)
                || MonotonicTimestampFunction.shiftWrapsIntoRange(maxNegForwardShift, lo, hi, minTimestamp, maxTimestamp)) {
            return MonotonicTimestampFunction.NONE;
        }
        assert minTimestamp <= 0;
        assert minUtcTzOff <= maxUtcTzOff;
        assert minUtcTzOff >= -margin && maxUtcTzOff <= margin;
        // timestamp_floor_utc() subtracts the timezone offset after flooring; guard reverse-shift
        // overflow past Long.MAX_VALUE (from effectiveOffset) and underflow below Long.MIN_VALUE
        // (including zero-origin buckets and power-of-two buckets that floor to LONG_NULL).
        if (minUtcTzOff < 0
                && effectiveOffset > 0
                && MonotonicTimestampFunction.shiftWrapsIntoRange(-minUtcTzOff, origLo, hi, 0, effectiveOffset)) {
            return MonotonicTimestampFunction.NONE;
        }
        if (maxUtcTzOff > 0) {
            final long minLocal = minUtcTzOff < 0 && minTimestamp < Long.MIN_VALUE - minUtcTzOff
                    ? Long.MIN_VALUE
                    : minTimestamp + minUtcTzOff;
            long minFloorResult = minLocal < Long.MIN_VALUE + (bucket - 1)
                    ? Long.MIN_VALUE
                    : minLocal - (bucket - 1);
            if (effectiveOffset != 0 && minFloorResult < effectiveOffset) {
                minFloorResult = effectiveOffset;
            }
            if (MonotonicTimestampFunction.shiftWrapsIntoRange(-maxUtcTzOff, lo, origHi, minFloorResult, 0)) {
                return MonotonicTimestampFunction.NONE;
            }
        }
        if (effectiveOffset == 0 && bucket > 1 && (origLo != Numbers.LONG_NULL || origHi != Long.MAX_VALUE)) {
            final long wrapped = TimestampFloorFunctions.floorUnderflowWrapped(bucket);
            if (wrapped != Numbers.LONG_NULL
                    && lo <= wrapped && wrapped <= hi
                    && TimestampFloorFunctions.isFloorUnderflowing(
                    TimestampFloorFunctions.floorFirstValidBucket(bucket),
                    minTimestamp,
                    maxTimestamp,
                    maxPosForwardShift,
                    Math.min(maxNegForwardShift, -margin)
            )) {
                return MonotonicTimestampFunction.NONE;
            }
        }
        io.of(lo, hi);
        return MonotonicTimestampFunction.SUPERSET;
    }

    // Whether invertFloorNamedTzIntervals() inverts any finite intervals of the floor of a named zone
    // exactly: the floor that returns the local time, from no origin and with no offset, and whose
    // buckets add() reproduces, as floorPreimageShifted() needs.
    static boolean isFloorNamedTzExact(
            long invertBucketWidth,
            long effectiveOffset,
            boolean returnUtc
    ) {
        return !returnUtc && effectiveOffset == 0 && invertBucketWidth > 0;
    }

    private static boolean probeFloorNamedTz(
            MonotonicTimestampFunction self,
            LongList intervals,
            Interval scratch,
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            int stride,
            long invertBucketWidth,
            long effectiveOffset,
            boolean returnUtc
    ) {
        assert intervals.size() == 2 && isFloorNamedTzExact(invertBucketWidth, effectiveOffset, returnUtc);
        final long lo = intervals.getQuick(0);
        final long hi = intervals.getQuick(1);
        final long flooredLo = invertBucketWidth > 1 && lo != Numbers.LONG_NULL ? floorFunc.floor(lo, stride, 0) : lo;
        final long flooredHi = invertBucketWidth > 1 ? floorFunc.floor(hi, stride, 0) : hi;
        return TimestampFloorFunctions.probeStrideFloorTickInversion(
                self,
                intervals,
                scratch,
                timestampDriver,
                invertBucketWidth,
                0L,
                flooredLo,
                flooredHi,
                timestampDriver.fromHours(48)
        );
    }

    private static long adjustSpringForwardGap(
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char addUnit,
            int stride,
            long lo,
            long hi,
            long pieceLo,
            long gapLo,
            long gapHi,
            LongList intervals
    ) {
        final long bucket = floorFunc.floor(gapHi - 1, stride, 0);
        final long bucketHi = timestampDriver.add(bucket, addUnit, stride);
        assert bucket <= gapHi - 1 && bucketHi > bucket;
        if (bucket > gapLo && bucketHi > gapHi) {
            // the local times [gapHi, bucketHi) floor to gapBucket rather than bucket
            final long gapBucket = floorFunc.floor(gapLo, stride, 0);
            assert gapBucket <= gapLo;
            final boolean isBucketIn = bucket >= lo && bucket <= hi;
            final boolean isGapBucketIn = gapBucket >= lo && gapBucket <= hi;
            if (isBucketIn && !isGapBucketIn) {
                // they leave the bucket, which the piece holds
                intervals.add(pieceLo, gapHi - 1);
                return bucketHi;
            }
            if (!isBucketIn && isGapBucketIn) {
                intervals.add(gapHi, bucketHi - 1);
            }
        }
        return pieceLo;
    }

    private static boolean canSkipDstGapCorrection(TimestampDriver timestampDriver, int stride, char unit, long from, long offset) {
        // require the effective offset to be aligned at day boundary;
        // we may relax this check in the future, if necessary
        if ((from + offset) % timestampDriver.fromDays(1) != 0) {
            return false;
        }

        return switch (unit) {
            case 'M', 'y', 'w', 'd', 'h' -> true;
            case 'm' ->
                // min DST gap is 15m, and it starts at the beginning of an hour
                    MIN_GAP_MINUTES % stride == 0 || stride % MIN_GAP_MINUTES == 0;
            case 's' -> MIN_GAP_SECONDS % stride == 0 || stride % MIN_GAP_SECONDS == 0;
            case 'T' -> MIN_GAP_MILLIS % stride == 0 || stride % MIN_GAP_MILLIS == 0;
            case 'U' -> MIN_GAP_MICROS % stride == 0 || stride % MIN_GAP_MICROS == 0;
            case 'n' -> MIN_GAP_NANOS % stride == 0 || stride % MIN_GAP_NANOS == 0;
            default -> false;
        };
    }

    private static @NotNull Function createAllConstFunc(
            @NotNull String name,
            boolean returnUtc,
            @NotNull Function timestampFunc,
            int stride,
            char unit,
            long from,
            long offset,
            @Nullable String offsetStr,
            long tzOffset,
            @Nullable String tzStr,
            int timestampType
    ) {
        if (tzOffset == 0) {
            // No timezone offset — behaves identically to timestamp_floor
            final long effectiveOffset = from + offset;
            return new TimestampFloorOffsetFunction(name, timestampFunc, unit, stride, effectiveOffset, timestampType);
        }

        return new AllConstFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, tzOffset, tzStr, timestampType);
    }

    private static @NotNull Function createAllConstTzFunc(
            @NotNull String name,
            boolean returnUtc,
            @NotNull Function timestampFunc,
            int stride,
            char unit,
            long from,
            long offset,
            @Nullable String offsetStr,
            @NotNull TimeZoneRules tzRules,
            @NotNull String tzStr,
            int timestampType,
            TimestampDriver timestampDriver
    ) {
        if (canSkipDstGapCorrection(timestampDriver, stride, unit, from, offset)) {
            return new AllConstTzFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, tzRules, tzStr, timestampType);
        }
        return new AllConstDstGapAwareFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, tzRules, tzStr, timestampType);
    }

    private static @NotNull Function createRuntimeConstTzFunc(
            String name,
            boolean returnUtc,
            Function timestampFunc,
            int stride,
            char unit,
            long from,
            long offset,
            String offsetStr,
            Function timezoneFunc,
            int timezonePos,
            int timestampType,
            TimestampDriver timestampDriver
    ) {
        if (canSkipDstGapCorrection(timestampDriver, stride, unit, from, offset)) {
            return new RuntimeConstTzFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, timezoneFunc, timezonePos, timestampType);
        }
        return new RuntimeConstDstGapAwareFunc(name, returnUtc, timestampFunc, stride, unit, from, offset, offsetStr, timezoneFunc, timezonePos, timestampType);
    }

    private static long floorNamedTzWrapped(
            TimeZoneRules tzRules,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            int stride,
            long bucketWidth
    ) {
        final long wrapped = TimestampFloorFunctions.floorUnderflowWrapped(bucketWidth);
        if (wrapped == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final long gap = tzRules.getDstGapOffset(wrapped);
        return gap != 0 ? floorFunc.floor(wrapped - gap, stride, 0) : wrapped;
    }

    private static boolean floorPreimageShifted(
            Interval io,
            TimestampDriver timestampDriver,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char addUnit,
            int stride,
            long bucketWidth,
            long offset,
            long shift,
            long minTimestamp,
            long maxTimestamp,
            boolean isNested,
            boolean hasOpenLowerCastUnderflow
    ) {
        long lo = io.getLo();
        long hi = io.getHi();
        if (offset != 0) {
            if (hi < offset) {
                io.of(Long.MAX_VALUE, Numbers.LONG_NULL);
                return true;
            }
            if (lo != Numbers.LONG_NULL && lo <= offset) {
                lo = Numbers.LONG_NULL;
            }
        }
        if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
            io.of(Numbers.LONG_NULL, Long.MAX_VALUE);
            return true;
        }
        if (MonotonicTimestampFunction.shiftWrapsIntoRange(shift, lo, hi, minTimestamp, maxTimestamp)) {
            return false;
        }
        if (lo == Numbers.LONG_NULL && shift < 0 && minTimestamp <= Long.MIN_VALUE - shift) {
            return false;
        }
        long openUpperWrappedExtension = 0;
        if (offset == 0 && bucketWidth > 1) {
            final long firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(bucketWidth);
            if (TimestampFloorFunctions.isFloorUnderflowing(
                    firstValidBucket,
                    minTimestamp,
                    maxTimestamp,
                    Math.max(shift, 0),
                    Math.min(shift, 0)
            )) {
                final long wrapped = TimestampFloorFunctions.floorUnderflowWrapped(bucketWidth);
                if (wrapped != Numbers.LONG_NULL && lo <= wrapped && wrapped <= hi) {
                    if (shift > 0 && !isNested && hi == Long.MAX_VALUE) {
                        assert lo != Numbers.LONG_NULL && minTimestamp >= firstValidBucket;
                        // Direct column with a positive fixed shift: inputs in (Long.MAX_VALUE - shift,
                        // Long.MAX_VALUE - shift + min(shift, r)] wrap onto [Long.MIN_VALUE, bottomBucket - 1]
                        // and underflow-floor to wrapped >= lo, adjoining the non-wrapping tail.
                        openUpperWrappedExtension = -(Long.MIN_VALUE % bucketWidth);
                    } else {
                        return false;
                    }
                } else if (lo == Numbers.LONG_NULL) {
                    if (hasOpenLowerCastUnderflow) {
                        return false;
                    }
                    lo = firstValidBucket;
                }
            }
        }
        if (lo != Numbers.LONG_NULL) {
            final long b = floorFunc.floor(lo, stride, offset);
            long bound = lo;
            if (b != lo) {
                bound = timestampDriver.add(b, addUnit, stride);
                if (bound < lo) {
                    return false;
                }
            }
            if ((shift > 0 && bound <= Long.MIN_VALUE + shift) || (shift < 0 && bound >= Long.MAX_VALUE + shift)) {
                return false;
            }
            lo = bound - shift;
        }
        if (hi != Long.MAX_VALUE) {
            final long c = timestampDriver.add(floorFunc.floor(hi, stride, offset), addUnit, stride);
            if (c <= hi) {
                return false;
            }
            final long bound = c - 1;
            if ((shift > 0 && bound <= Long.MIN_VALUE + shift) || (shift < 0 && bound >= Long.MAX_VALUE + shift)) {
                return false;
            }
            hi = bound - shift;
        } else if (shift > 0 && shift > Long.MAX_VALUE - maxTimestamp) {
            // Inputs > Long.MAX_VALUE - shift wrap negative after adding shift; on nested chains
            // (e.g. ts::TIMESTAMP_NS), truncating hi would also suppress cast-overflow exceptions.
            if (isNested) {
                return false;
            }
            hi = shift <= openUpperWrappedExtension
                    ? Long.MAX_VALUE
                    : Long.MAX_VALUE - shift + openUpperWrappedExtension;
        }
        io.of(lo, hi);
        return true;
    }

    // Floors a UTC timestamp into local-time-aligned buckets.
    //
    // When returnUtc is true, converts the result back to UTC using the same timezone
    // offset derived from the original UTC input. When false, returns the floored local
    // time directly.
    //
    // The key insight for the UTC mode: we look up the timezone offset from the *original*
    // UTC input, which is unambiguous. We then use that same offset to convert back to UTC
    // at the end. This avoids the fall-back problem where two distinct UTC instants map to
    // the same local time — since we always derive the offset from the unambiguous UTC
    // input, each input produces a distinct UTC output even when local times collide.
    //
    // Spring-forward (DST gap) example — Europe/Berlin, Mar 28 2021:
    //   Local clocks jump from 02:00 CET to 03:00 CEST. Local times 02:00–02:59 don't exist.
    //   Input:  UTC 00:50 → offset +1h (CET) → local 01:50 → floor(1h) → local 01:00
    //   Output: 01:00 - 1h = UTC 00:00. No gap issue here; 01:00 CET exists.
    //
    //   But if the floor lands in the gap:
    //   Input:  UTC 01:10 → offset +2h (CEST) → local 03:10 → floor(30m) → local 03:00
    //   Output: 03:00 - 2h = UTC 01:00. Fine — 03:00 CEST exists.
    //
    //   Trickier: what if a stride like 2h floors local 03:10 down to local 02:00?
    //   Local 02:00 doesn't exist (it's in the gap). getDstGapOffset() returns the gap
    //   duration (1h). We subtract it: 02:00 - 1h = 01:00, re-floor: floor(01:00, 2h) = 00:00.
    //   Output: 00:00 - 2h (CEST offset from original UTC)... but wait, that's wrong.
    //   This is the inherent limitation of using the original UTC offset for the back-conversion
    //   when the floor crosses a DST boundary. In practice this only affects strides >= 1h
    //   that straddle the exact transition point, which is rare and documented as a known edge case.
    //
    // Fall-back example — Europe/Berlin, Oct 31 2021:
    //   Local clocks go from 03:00 CEST back to 02:00 CET. Local 02:00–02:59 occurs twice.
    //   Input A: UTC 00:30 → offset +2h (CEST) → local 02:30 → floor(1h) → local 02:00
    //   Output:  02:00 - 2h = UTC 00:00
    //   Input B: UTC 01:30 → offset +1h (CET)  → local 02:30 → floor(1h) → local 02:00
    //   Output:  02:00 - 1h = UTC 01:00
    //   Same local floor result (02:00), but different UTC outputs (00:00 vs 01:00) because
    //   the offset was derived from the distinct UTC inputs. This is the whole point of
    //   the UTC mode — it preserves bucket distinctness across fall-back.
    //
    // When returnUtc is true, the result is always a valid UTC timestamp and DST
    // gaps are irrelevant — we floor in local time and convert back to UTC using
    // the same offset derived from the original UTC input.
    //
    // When returnUtc is false (local time return), the floored local time may land
    // in a DST gap (non-existing time from a forward clock shift). In that case
    // the timestamp is moved back by the gap duration and re-floored to produce a
    // valid local time and avoid duplicate bucket keys.

    private static long floorWithTz(long timestamp, TimeZoneRules tzRules, TimestampDriver.TimestampFloorWithOffsetMethod floorFunc, int stride, long effectiveOffset, boolean returnUtc, char unit) {
        if (returnUtc) {
            // Use the shared conversion strategy from CommonUtils so that
            // the mat view refresh iterator produces matching bucket boundaries.
            final long tzOff = CommonUtils.getFloorUtcTzOffset(tzRules, timestamp, unit);
            final long localTimestamp = timestamp + tzOff;
            final long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
            return CommonUtils.offsetFlooredUtcResult(result, tzOff, 0, tzRules, unit);
        }
        final long tzOff = tzRules.getOffset(timestamp);
        final long localTimestamp = timestamp + tzOff;
        long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
        // Move the timestamp to the bucket if it belongs to a DST gap, i.e. non-existing
        // time interval that occur due to a forward clock shift.
        // This is required to avoid duplicate timestamps returned by SAMPLE BY + DST time zone + offset
        // queries that get rewritten to a parallel GROUP BY.
        long gapDuration = tzRules.getDstGapOffset(result);
        if (gapDuration != 0) {
            // The floored local time landed in a DST gap (spring-forward). Back up by the gap
            // duration to reach a real local time, then re-floor to find the correct bucket.
            result = floorFunc.floor(result - gapDuration, stride, effectiveOffset);
        }
        return result;
    }

    private static boolean isFloorNamedTzUnderflowInWallClockRange(
            TimestampDriver timestampDriver,
            TimeZoneRules tzRules,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            int stride,
            long invertBucketWidth,
            long minTimestamp,
            long maxTimestamp,
            int timestampType
    ) {
        if (invertBucketWidth <= 1) {
            return false;
        }
        final long margin = timestampDriver.fromHours(48);
        final long maxPosForwardShift = minTimestamp < Long.MIN_VALUE + margin ? margin : tzRules.getMaxTailOffset();
        final long firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(invertBucketWidth);
        if (!TimestampFloorFunctions.isFloorUnderflowing(firstValidBucket, minTimestamp, maxTimestamp, maxPosForwardShift, -margin)) {
            return false;
        }
        return TimestampFloorFunctions.isWrappedWithinWallClockRange(
                floorNamedTzWrapped(tzRules, floorFunc, stride, invertBucketWidth),
                timestampType
        );
    }

    private static boolean tryFloorNamedTzExact(
            Interval io,
            TimestampDriver timestampDriver,
            TimeZoneRules tzRules,
            TimestampDriver.TimestampFloorWithOffsetMethod floorFunc,
            char unit,
            int stride,
            long invertBucketWidth,
            long minTimestamp,
            long maxTimestamp,
            boolean isNested,
            long maxPosForwardShift
    ) {
        final long loBound = io.getLo();
        final long hiBound = io.getHi();
        final boolean isLoFinite = loBound != Numbers.LONG_NULL;
        final boolean isHiFinite = hiBound != Long.MAX_VALUE;
        if (!isLoFinite && !isHiFinite) {
            return false;
        }
        if (!isHiFinite && maxPosForwardShift > 0 && maxPosForwardShift > Long.MAX_VALUE - maxTimestamp) {
            return false;
        }
        final long c = tzRules.getOffset(isLoFinite ? loBound : hiBound);
        if (!floorPreimageShifted(io, timestampDriver, floorFunc, unit == 'U' ? 'u' : unit, stride, invertBucketWidth, 0, c, minTimestamp, maxTimestamp, isNested, false)) {
            return false;
        }
        final long tsLo = io.getLo();
        final long tsHi = io.getHi();
        if (tsLo > tsHi) {
            return true;
        }
        final long margin = timestampDriver.fromHours(24);
        long spanLo = Long.MAX_VALUE;
        long spanHi = Long.MIN_VALUE;
        if (isLoFinite) {
            spanLo = loBound;
            spanHi = loBound;
        }
        if (isHiFinite) {
            spanLo = Math.min(spanLo, hiBound);
            spanHi = Math.max(spanHi, hiBound);
        }
        if (tsLo != Numbers.LONG_NULL) {
            spanLo = Math.min(spanLo, tsLo);
            spanHi = Math.max(spanHi, tsLo);
        }
        if (tsHi != Long.MAX_VALUE) {
            spanLo = Math.min(spanLo, tsHi);
            spanHi = Math.max(spanHi, tsHi);
        }
        if (spanLo < Long.MIN_VALUE + margin || spanHi > Long.MAX_VALUE - margin || tzRules.getNextDST(spanLo - margin) <= spanHi + margin) {
            io.of(loBound, hiBound);
            return false;
        }
        return true;
    }

    private static void validateUnit(char unit, int unitPos) throws SqlException {
        switch (unit) {
            case 'M':
            case 'y':
            case 'w':
            case 'd':
            case 'h':
            case 'm':
            case 's':
            case 'T':
            case 'U':
            case 'n':
                return;
        }
        throw SqlException.position(unitPos).put("unexpected unit");
    }

    abstract String getName();

    abstract boolean isReturnUtc();

    // both offset and time zone are consts
    private static class AllConstDstGapAwareFunc extends TimestampFloorUtcBucketCachingFunction {
        private final long effectiveOffset; // from + offset
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final long invertBucketWidth;
        private final String name;
        private final String offsetStr;
        private final boolean returnUtc;
        private final int stride;
        private final Function tsFunc;
        private final TimeZoneRules tzRules;
        private final String tzStr;
        private final char unit;

        public AllConstDstGapAwareFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                long offset,
                String offsetStr,
                TimeZoneRules tzRules,
                String tzStr,
                int timestampType
        ) {
            // the return-local mode re-floors timestamps that land in a DST gap, so it stays uncached
            super(timestampType, unit, stride, from + offset, returnUtc);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.effectiveOffset = from + offset;
            this.invertBucketWidth = computeFloorBucketWidth(timestampDriver, floorFunc, unit, stride, effectiveOffset);
            this.offsetStr = offsetStr;
            this.tzRules = tzRules;
            this.tzStr = tzStr;
        }

        @Override
        public Function getArg() {
            return tsFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp >= cachedLo && timestamp < cachedHi) {
                return cachedResult;
            }
            if (timestamp != Numbers.LONG_NULL) {
                return bucketWidth > 0
                        ? floorUtcAndCache(timestamp, tzRules, effectiveOffset, unit)
                        : floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public Function getTimestampArg() {
            return tsFunc;
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invertFloorNamedTz(
                    io,
                    timestampDriver,
                    tzRules,
                    floorFunc,
                    unit,
                    stride,
                    invertBucketWidth,
                    effectiveOffset,
                    returnUtc,
                    shiftInputFloor(),
                    shiftInputCeiling(getType()),
                    tsFunc instanceof MonotonicTimestampFunction
            );
        }

        @Override
        public int invertTimestampIntervals(LongList intervals, int startIndex, Interval scratch) {
            return isFloorNamedTzExact(invertBucketWidth, effectiveOffset, returnUtc)
                    ? invertFloorNamedTzIntervals(intervals, startIndex, scratch, timestampDriver, tzRules, floorFunc, unit, stride, invertBucketWidth, shiftInputFloor(), shiftInputCeiling(getType()))
                    : super.invertTimestampIntervals(intervals, startIndex, scratch);
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            return isFloorNamedTzExact(invertBucketWidth, effectiveOffset, returnUtc)
                    && !isFloorNamedTzUnderflowInWallClockRange(
                    timestampDriver,
                    tzRules,
                    floorFunc,
                    stride,
                    invertBucketWidth,
                    shiftInputFloor(),
                    shiftInputCeiling(getType()),
                    getType()
            );
        }

        @Override
        public boolean preservesTimestampOrder() {
            return returnUtc && effectiveOffset == 0 && CommonUtils.isSubDayUnit(unit)
                    && tsFunc.getType() == getType()
                    && TimestampFloorFunctions.preservesOrder(unit, stride, getType(), tzRules.getStandardOffset());
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            return probeFloorNamedTz(this, intervals, scratch, timestampDriver, floorFunc, stride, invertBucketWidth, effectiveOffset, returnUtc);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            if (offsetStr != null) {
                sink.val('\'').val(offsetStr).val("',");
            } else {
                sink.val("'00:00',");
            }
            sink.val('\'').val(tzStr).val('\'');
            sink.val(')');
        }
    }

    private static class AllConstFunc extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
        private final long effectiveOffset; // from + offset
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final long invertBucketWidth;
        private final String name;
        private final String offsetStr;
        private final boolean returnUtc;
        private final int stride;
        private final Function tsFunc;
        private final long tzOffset;
        private final String tzStr;
        private final char unit;

        public AllConstFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                long offset,
                String offsetStr,
                long tzOffset,
                String tzStr,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.effectiveOffset = from + offset;
            this.invertBucketWidth = computeFloorBucketWidth(timestampDriver, floorFunc, unit, stride, effectiveOffset);
            this.offsetStr = offsetStr;
            this.tzOffset = tzOffset;
            this.tzStr = tzStr;
        }

        @Override
        public Function getArg() {
            return tsFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                final long localTimestamp = timestamp + tzOffset;
                long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
                return returnUtc ? result - tzOffset : result;
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public Function getTimestampArg() {
            return tsFunc;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return effectiveOffset == 0 && tsFunc.getType() == getType()
                    && TimestampFloorFunctions.preservesOrder(unit, stride, getType(), tzOffset);
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            final long minTimestamp = shiftInputFloor();
            final long maxTimestamp = shiftInputCeiling(getType());
            if (!returnUtc
                    && invertBucketWidth > 0
                    && floorPreimageShifted(
                    io,
                    timestampDriver,
                    floorFunc,
                    unit == 'U' ? 'u' : unit,
                    stride,
                    invertBucketWidth,
                    effectiveOffset,
                    tzOffset,
                    minTimestamp,
                    maxTimestamp,
                    tsFunc instanceof MonotonicTimestampFunction,
                    hasOpenLowerCastUnderflow()
            )) {
                return MonotonicTimestampFunction.EXACT;
            }
            final long utcTzOff = returnUtc ? tzOffset : 0;
            return invertFloorSuperset(
                    io,
                    timestampDriver,
                    unit,
                    stride,
                    effectiveOffset,
                    tzOffset > 0 ? tzOffset : 0,
                    tzOffset < 0 ? tzOffset : 0,
                    minTimestamp,
                    maxTimestamp,
                    utcTzOff,
                    utcTzOff
            );
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            final long minTimestamp = shiftInputFloor();
            final long maxTimestamp = shiftInputCeiling(getType());
            final boolean isOriginWrapping = effectiveOffset != 0
                    && ((tzOffset > 0 && tzOffset > Long.MAX_VALUE - maxTimestamp)
                    || (tzOffset < 0 && minTimestamp <= Long.MIN_VALUE - tzOffset));
            if (isOriginWrapping) {
                return false;
            }
            if (!returnUtc && effectiveOffset == 0 && invertBucketWidth > 1) {
                final long firstValidBucket = TimestampFloorFunctions.floorFirstValidBucket(invertBucketWidth);
                if (TimestampFloorFunctions.isFloorUnderflowing(
                        firstValidBucket, minTimestamp, maxTimestamp, Math.max(tzOffset, 0), Math.min(tzOffset, 0)
                ) && TimestampFloorFunctions.isWrappedWithinWallClockRange(
                        TimestampFloorFunctions.floorUnderflowWrapped(invertBucketWidth), getType()
                )) {
                    return false;
                }
            }
            return MonotonicTimestampFunction.super.isExactForFiniteIntervals(scratch);
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            assert intervals.size() == 2 && !returnUtc && invertBucketWidth > 0;
            final long lo = intervals.getQuick(0);
            final long hi = intervals.getQuick(1);
            final long flooredLo = invertBucketWidth > 1 && lo != Numbers.LONG_NULL && (effectiveOffset == 0 || lo > effectiveOffset)
                    ? floorFunc.floor(lo, stride, effectiveOffset)
                    : lo;
            final long flooredHi = invertBucketWidth > 1 && (effectiveOffset == 0 || hi >= effectiveOffset)
                    ? floorFunc.floor(hi, stride, effectiveOffset)
                    : hi;
            return TimestampFloorFunctions.probeStrideFloorTickInversion(
                    this,
                    intervals,
                    scratch,
                    timestampDriver,
                    invertBucketWidth,
                    effectiveOffset,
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
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            if (offsetStr != null) {
                sink.val('\'').val(offsetStr).val("',");
            } else {
                sink.val("'00:00',");
            }
            sink.val('\'').val(tzStr).val('\'');
            sink.val(')');
        }

        @Override
        public boolean widensLowerBoundToOpen() {
            return effectiveOffset != 0;
        }
    }

    private static class AllConstTzFunc extends TimestampFloorUtcBucketCachingFunction {
        private final long effectiveOffset; // from + offset
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final long invertBucketWidth;
        private final String name;
        private final String offsetStr;
        private final boolean returnUtc;
        private final int stride;
        private final Function tsFunc;
        private final TimeZoneRules tzRules;
        private final String tzStr;
        private final char unit;

        public AllConstTzFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                long offset,
                String offsetStr,
                TimeZoneRules tzRules,
                String tzStr,
                int timestampType
        ) {
            // the return-local mode re-floors timestamps that land in a DST gap, so it stays uncached
            super(timestampType, unit, stride, from + offset, returnUtc);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.effectiveOffset = from + offset;
            this.invertBucketWidth = computeFloorBucketWidth(timestampDriver, floorFunc, unit, stride, effectiveOffset);
            this.offsetStr = offsetStr;
            this.tzRules = tzRules;
            this.tzStr = tzStr;
        }

        @Override
        public Function getArg() {
            return tsFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp >= cachedLo && timestamp < cachedHi) {
                return cachedResult;
            }
            if (timestamp != Numbers.LONG_NULL) {
                return bucketWidth > 0
                        ? floorUtcAndCache(timestamp, tzRules, effectiveOffset, unit)
                        : floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public Function getTimestampArg() {
            return tsFunc;
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return invertFloorNamedTz(
                    io,
                    timestampDriver,
                    tzRules,
                    floorFunc,
                    unit,
                    stride,
                    invertBucketWidth,
                    effectiveOffset,
                    returnUtc,
                    shiftInputFloor(),
                    shiftInputCeiling(getType()),
                    tsFunc instanceof MonotonicTimestampFunction
            );
        }

        @Override
        public int invertTimestampIntervals(LongList intervals, int startIndex, Interval scratch) {
            return isFloorNamedTzExact(invertBucketWidth, effectiveOffset, returnUtc)
                    ? invertFloorNamedTzIntervals(intervals, startIndex, scratch, timestampDriver, tzRules, floorFunc, unit, stride, invertBucketWidth, shiftInputFloor(), shiftInputCeiling(getType()))
                    : super.invertTimestampIntervals(intervals, startIndex, scratch);
        }

        @Override
        public boolean isExactForFiniteIntervals(Interval scratch) {
            return isFloorNamedTzExact(invertBucketWidth, effectiveOffset, returnUtc)
                    && !isFloorNamedTzUnderflowInWallClockRange(
                    timestampDriver,
                    tzRules,
                    floorFunc,
                    stride,
                    invertBucketWidth,
                    shiftInputFloor(),
                    shiftInputCeiling(getType()),
                    getType()
            );
        }

        @Override
        public boolean preservesTimestampOrder() {
            return returnUtc && effectiveOffset == 0 && CommonUtils.isSubDayUnit(unit)
                    && tsFunc.getType() == getType()
                    && TimestampFloorFunctions.preservesOrder(unit, stride, getType(), tzRules.getStandardOffset());
        }

        @Override
        public boolean probeTickInversionExact(LongList intervals, Interval scratch) {
            return probeFloorNamedTz(this, intervals, scratch, timestampDriver, floorFunc, stride, invertBucketWidth, effectiveOffset, returnUtc);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            if (offsetStr != null) {
                sink.val('\'').val(offsetStr).val("',");
            } else {
                sink.val("'00:00',");
            }
            sink.val('\'').val(tzStr).val('\'');
            sink.val(')');
        }
    }

    // both offset and time zone are runtime consts
    private static class AllRuntimeConstDstGapAwareFunc extends TimestampFunction implements TernaryFunction {
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final String name;
        private final Function offsetFunc;
        private final int offsetPos;
        private final boolean returnUtc;
        private final int stride;
        private final Function timezoneFunc;
        private final int timezonePos;
        private final Function tsFunc;
        private final char unit;
        private long effectiveOffset; // from + offset
        private long tzOffset;
        private TimeZoneRules tzRules;

        public AllRuntimeConstDstGapAwareFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                Function offsetFunc,
                int offsetPos,
                Function timezoneFunc,
                int timezonePos,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.offsetFunc = offsetFunc;
            this.offsetPos = offsetPos;
            this.timezoneFunc = timezoneFunc;
            this.timezonePos = timezonePos;
        }

        @Override
        public Function getCenter() {
            return offsetFunc;
        }

        @Override
        public Function getLeft() {
            return tsFunc;
        }

        @Override
        public Function getRight() {
            return timezoneFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                if (tzRules != null) {
                    return floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
                }
                final long localTimestamp = timestamp + tzOffset;
                long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
                return returnUtc ? result - tzOffset : result;
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            TernaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence offsetStr = offsetFunc.getStrA(null);
            long offset;
            if (offsetStr != null) {
                final long val = Dates.parseOffset(offsetStr);
                if (val == Numbers.LONG_NULL) {
                    // bad value for offset
                    throw SqlException.$(offsetPos, "invalid offset: ").put(offsetStr);
                }
                offset = timestampDriver.fromMinutes(Numbers.decodeLowInt(val));
            } else {
                offset = 0;
            }
            effectiveOffset = from + offset;

            final CharSequence tz = timezoneFunc.getStrA(null);
            if (tz != null) {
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
            } else {
                tzOffset = 0;
                tzRules = null;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            sink.val(offsetFunc).val(',');
            sink.val(timezoneFunc);
            sink.val(')');
        }
    }

    // offset is const and time zone is runtime const
    private static class RuntimeConstDstGapAwareFunc extends TimestampFunction implements BinaryFunction {
        private final long effectiveOffset; // from + offset
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final String name;
        private final String offsetStr;
        private final boolean returnUtc;
        private final int stride;
        private final Function timezoneFunc;
        private final int timezonePos;
        private final Function tsFunc;
        private final char unit;
        private long tzOffset;
        private TimeZoneRules tzRules;

        public RuntimeConstDstGapAwareFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                long offset,
                String offsetStr,
                Function timezoneFunc,
                int timezonePos,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.effectiveOffset = from + offset;
            this.offsetStr = offsetStr;
            this.timezoneFunc = timezoneFunc;
            this.timezonePos = timezonePos;
        }

        @Override
        public Function getLeft() {
            return tsFunc;
        }

        @Override
        public Function getRight() {
            return timezoneFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                if (tzRules != null) {
                    return floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
                }
                final long localTimestamp = timestamp + tzOffset;
                long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
                return returnUtc ? result - tzOffset : result;
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence tz = timezoneFunc.getStrA(null);
            if (tz != null) {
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
            } else {
                tzOffset = 0;
                tzRules = null;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            if (offsetStr != null) {
                sink.val('\'').val(offsetStr).val("',");
            } else {
                sink.val("'00:00',");
            }
            sink.val(timezoneFunc);
            sink.val(')');
        }
    }

    // offset is runtime const and time zone is const
    private static class RuntimeConstOffsetDstGapAwareFunc extends TimestampFunction implements BinaryFunction {
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final String name;
        private final Function offsetFunc;
        private final int offsetPos;
        private final boolean returnUtc;
        private final int stride;
        private final Function tsFunc;
        private final TimeZoneRules tzRules;
        private final String tzStr;
        private final char unit;
        private long effectiveOffset; // from + offset

        public RuntimeConstOffsetDstGapAwareFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                Function offsetFunc,
                int offsetPos,
                TimeZoneRules tzRules,
                String tzStr,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.offsetFunc = offsetFunc;
            this.offsetPos = offsetPos;
            this.tzRules = tzRules;
            this.tzStr = tzStr;
        }

        @Override
        public Function getLeft() {
            return tsFunc;
        }

        @Override
        public Function getRight() {
            return offsetFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                return floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence offsetStr = offsetFunc.getStrA(null);
            long offset;
            if (offsetStr != null) {
                final long val = Dates.parseOffset(offsetStr);
                if (val == Numbers.LONG_NULL) {
                    // bad value for offset
                    throw SqlException.$(offsetPos, "invalid offset: ").put(offsetStr);
                }
                offset = timestampDriver.fromMinutes(Numbers.decodeLowInt(val));
            } else {
                offset = 0;
            }
            effectiveOffset = from + offset;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            sink.val(offsetFunc).val(',');
            sink.val('\'').val(tzStr).val('\'');
            sink.val(')');
        }
    }

    private static class RuntimeConstOffsetFunction extends TimestampFunction implements BinaryFunction {
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final String name;
        private final Function offsetFunc;
        private final int offsetPos;
        private final boolean returnUtc;
        private final int stride;
        private final Function tsFunc;
        private final long tzOffset;
        private final String tzStr;
        private final char unit;
        private long effectiveOffset; // from + offset

        public RuntimeConstOffsetFunction(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                Function offsetFunc,
                int offsetPos,
                long tzOffset,
                String tzStr,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.tsFunc = tsFunc;
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.offsetFunc = offsetFunc;
            this.offsetPos = offsetPos;
            this.tzOffset = tzOffset;
            this.tzStr = tzStr;
        }

        @Override
        public Function getLeft() {
            return tsFunc;
        }

        @Override
        public Function getRight() {
            return offsetFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                final long localTimestamp = timestamp + tzOffset;
                long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
                return returnUtc ? result - tzOffset : result;
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence offsetStr = offsetFunc.getStrA(null);
            long offset;
            if (offsetStr != null) {
                final long val = Dates.parseOffset(offsetStr);
                if (val == Numbers.LONG_NULL) {
                    // bad value for offset
                    throw SqlException.$(offsetPos, "invalid offset: ").put(offsetStr);
                }
                offset = timestampDriver.fromMinutes(Numbers.decodeLowInt(val));
            } else {
                offset = 0;
            }
            effectiveOffset = from + offset;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            sink.val(offsetFunc).val(',');
            if (tzStr != null) {
                sink.val('\'').val(tzStr).val('\'');
            } else {
                sink.val("null");
            }
            sink.val(')');
        }
    }

    // offset is const and time zone is runtime const
    private static class RuntimeConstTzFunc extends TimestampFunction implements BinaryFunction {
        private final long effectiveOffset; // from + offset
        private final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc;
        private final long from;
        private final String name;
        private final String offsetStr;
        private final boolean returnUtc;
        private final int stride;
        private final Function timezoneFunc;
        private final int timezonePos;
        private final Function tsFunc;
        private final char unit;
        private long tzOffset;
        private TimeZoneRules tzRules;

        public RuntimeConstTzFunc(
                String name,
                boolean returnUtc,
                Function tsFunc,
                int stride,
                char unit,
                long from,
                long offset,
                String offsetStr,
                Function timezoneFunc,
                int timezonePos,
                int timestampType
        ) {
            super(timestampType);
            this.name = name;
            this.returnUtc = returnUtc;
            this.tsFunc = tsFunc;
            this.floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
            this.stride = stride;
            this.unit = unit;
            this.from = from;
            this.effectiveOffset = from + offset;
            this.offsetStr = offsetStr;
            this.timezoneFunc = timezoneFunc;
            this.timezonePos = timezonePos;
        }

        @Override
        public Function getLeft() {
            return tsFunc;
        }

        @Override
        public Function getRight() {
            return timezoneFunc;
        }

        @Override
        public final long getTimestamp(Record rec) {
            final long timestamp = tsFunc.getTimestamp(rec);
            if (timestamp != Numbers.LONG_NULL) {
                if (tzRules != null) {
                    return floorWithTz(timestamp, tzRules, floorFunc, stride, effectiveOffset, returnUtc, unit);
                }
                final long localTimestamp = timestamp + tzOffset;
                long result = floorFunc.floor(localTimestamp, stride, effectiveOffset);
                return returnUtc ? result - tzOffset : result;
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);

            final CharSequence tz = timezoneFunc.getStrA(null);
            if (tz != null) {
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
            } else {
                tzOffset = 0;
                tzRules = null;
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("('");
            sink.val(stride);
            sink.val(unit).val("',");
            sink.val(tsFunc).val(',');
            if (from != 0) {
                sink.val('\'').val(timestampDriver.toMSecString(from)).val("',");
            } else {
                sink.val("null,");
            }
            if (offsetStr != null) {
                sink.val('\'').val(offsetStr).val("',");
            } else {
                sink.val("'00:00',");
            }
            sink.val(timezoneFunc);
            sink.val(')');
        }

    }
}
