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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.TimeZoneRules;

/**
 * Implemented by functions that are monotonic in their single designated-timestamp
 * argument, so that a predicate {@code g(ts) OP const} can be turned into a bound
 * on {@code ts} for interval-based partition pruning.
 * <p>
 * The bound is derived by walking the chain of these functions from the outermost
 * wrapper inward to the designated-timestamp column, inverting the queried value
 * range one layer at a time via {@link #invertTimestampInterval(Interval)}.
 */
public interface MonotonicTimestampFunction {

    /**
     * Cannot bound the argument; the predicate must stay a row filter.
     */
    int NONE = 0;
    /**
     * The inverted interval soundly contains the preimage but may include extra
     * timestamps; the predicate must be kept as a residual filter.
     */
    int SUPERSET = 1;
    /**
     * The inverted interval equals the preimage exactly; the predicate may be
     * dropped from the row filter.
     */
    int EXACT = 2;

    /**
     * Returns whether {@code result = addMethod.add(base, units)} left the representable timestamp
     * range for a calendar unit ({@code 'M'}, {@code 'y'}). Negative calendar shifts clamp
     * underflow to {@link Numbers#LONG_NULL}; positive shifts wrap modulo {@code 2^64} and can
     * land above {@code base} again when {@code units} exceeds one full domain span, where
     * reversing {@code -units} unconditionally underflows to {@link Numbers#LONG_NULL}.
     */
    static boolean calendarAddOutOfRange(
            TimestampDriver.TimestampAddMethod addMethod,
            long base,
            long result,
            int units
    ) {
        if (result == Numbers.LONG_NULL) {
            return true;
        }
        if (units > 0) {
            return result <= base || (units > 1 && addMethod.add(result, -units) == Numbers.LONG_NULL);
        }
        return units < 0 && result >= base;
    }

    /**
     * The {@link #shiftWrapsIntoRange} counterpart for a CALENDAR add ({@code 'M'}, {@code 'y'}),
     * whose per-timestamp shift is not a constant and so cannot be measured against a ceiling.
     * A positive calendar add near the domain max overflows the long boundary and wraps to a low
     * value; with an open lower but finite upper bound that wrapped value matches the predicate and
     * splits the preimage into two disjoint ranges, which a single interval cannot carry. The
     * designated timestamp is non-negative, so a negative add cannot underflow.
     * <p>
     * Both spellings of the predicate share this test: the row-filter form through
     * {@code TimestampAddFunctionFactory}, the {@code and_offset} interval pushdown through
     * {@code RuntimeIntervalModelBuilder}. Keep them on one guard - they used to disagree, and the
     * pushdown consumed predicates the row filter declined.
     */
    static boolean calendarShiftWrapsIntoRange(int stride, long lo, long hi, long minTimestamp) {
        return (stride > 0 && lo == Numbers.LONG_NULL && hi != Long.MAX_VALUE)
                || (stride < 0 && minTimestamp < 0 && lo != Numbers.LONG_NULL && hi == Long.MAX_VALUE);
    }

    /**
     * Collapses a non-empty ascending list of intervals in place to its bounding envelope
     * {@code [firstLo, lastHi]} so compile-time probing stays O(1) across chained layers.
     */
    static void collapseToEnvelope(LongList intervals) {
        assert intervals.size() >= 2 && (intervals.size() & 1) == 0;
        if (intervals.size() > 2) {
            final long hi = intervals.getQuick(intervals.size() - 1);
            intervals.setPos(2);
            intervals.setQuick(1, hi);
        }
    }

    /**
     * Returns whether an end of the intervals from {@code startIndex} on, other than an open one
     * ({@link Long#MIN_VALUE} in a lower slot, {@link Long#MAX_VALUE} in an upper slot), lies
     * within {@code margin} of either end of the long range, where shifting it by a zone offset of
     * up to that much would overflow.
     */
    static boolean hasEndNearLongLimits(LongList intervals, int startIndex, long margin) {
        final long minSafe = Long.MIN_VALUE + margin;
        final long maxSafe = Long.MAX_VALUE - margin;
        for (int i = startIndex, n = intervals.size(); i < n; i += 2) {
            if (isIntervalEndNearLongLimits(intervals.getQuick(i), intervals.getQuick(i + 1), minSafe, maxSafe)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Inverts {@code [lo, hi]} for a function whose result is {@code arg + shift}, a constant
     * offset applied to every timestamp: the inverse subtracts {@code shift} back. Returns
     * {@link #EXACT}, or {@link #NONE} when subtracting {@code shift} would overflow the long
     * boundary or when the forward shift wraps part of the preimage out of a single interval.
     * {@code minTimestamp} and {@code maxTimestamp} bound this shift's input (see
     * {@link #shiftInputFloor} and {@link #shiftInputCeiling}): they decide whether the forward
     * shift can actually reach a storable overflow or underflow value.
     */
    static int invertConstantShift(Interval io, long shift, long minTimestamp, long maxTimestamp) {
        return invertConstantShift(io, shift, minTimestamp, maxTimestamp, false, false);
    }

    /**
     * Inverts {@code [lo, hi]} for {@code arg + shift}. When {@code keepOpenLower} or
     * {@code keepOpenUpper} is true (because an inner widening cast can throw on out-of-range
     * inputs), the method leaves the corresponding open sentinel ({@link Numbers#LONG_NULL} /
     * {@link Long#MAX_VALUE}) untouched and grades {@link #SUPERSET} instead of truncating it to
     * a finite bound that would prune rows expected to throw at runtime.
     */
    static int invertConstantShift(
            Interval io,
            long shift,
            long minTimestamp,
            long maxTimestamp,
            boolean keepOpenLower,
            boolean keepOpenUpper
    ) {
        if (shift == Numbers.LONG_NULL) {
            return NONE;
        }
        final long inLo = io.getLo();
        final long inHi = io.getHi();
        if (inLo == Numbers.LONG_NULL && inHi == Long.MAX_VALUE) {
            // An interval open at both ends constrains nothing, and a wrapping shift maps the whole
            // domain onto itself, so its preimage is the whole domain too. Inverting the sentinels
            // one at a time would truncate the upper end to Long.MAX_VALUE - shift and drop every
            // timestamp the forward shift wraps to the bottom of the range - rows that satisfy a
            // predicate every row satisfies. Answer with the input untouched.
            return EXACT;
        }
        if (shiftWrapsIntoRange(shift, inLo, inHi, minTimestamp, maxTimestamp)) {
            return NONE;
        }
        long lo = inLo;
        long hi = inHi;
        int soundness = EXACT;
        if (lo != Numbers.LONG_NULL) {
            if ((shift > 0 && lo <= Long.MIN_VALUE + shift) || (shift < 0 && lo >= Long.MAX_VALUE + shift)) {
                return NONE;
            }
            lo -= shift;
        } else if (shift < 0) {
            if (keepOpenLower) {
                soundness = SUPERSET;
            } else {
                // arg == Long.MIN_VALUE - shift maps to Long.MIN_VALUE (LONG_NULL), which is SQL NULL
                // and never satisfies <= hi; the first valid preimage timestamp is one tick higher.
                lo = Long.MIN_VALUE - shift + 1;
            }
        }
        if (hi != Long.MAX_VALUE) {
            if ((shift > 0 && hi <= Long.MIN_VALUE + shift) || (shift < 0 && hi >= Long.MAX_VALUE + shift)) {
                return NONE;
            }
            hi -= shift;
        } else if (shift > 0) {
            if (keepOpenUpper) {
                soundness = SUPERSET;
            } else {
                hi = Long.MAX_VALUE - shift;
            }
        }
        io.of(lo, hi);
        return soundness;
    }

    /**
     * Inverts {@code [lo, hi]} for a named-zone function whose result is
     * {@code arg - shiftSign * offset(arg)} ({@code to_timezone} uses {@code -1},
     * {@code to_utc} uses {@code +1}). Grades {@link #EXACT} when the zone offset is
     * provably constant across the preimage, otherwise {@link #SUPERSET} (a symmetric
     * 24h widening that bounds any real offset), or {@link #NONE} when widening overflows
     * or an effective zone offset can wrap an input past {@code Long.MAX_VALUE} or
     * {@code Long.MIN_VALUE} into {@code [lo, hi]}.
     */
    static int invertZoneOffsetShift(
            Interval io,
            TimeZoneRules tzRules,
            TimestampDriver timestampDriver,
            int shiftSign,
            long minTimestamp,
            long maxTimestamp,
            boolean isNested
    ) {
        final long margin = timestampDriver.fromHours(24);
        final long lo = io.getLo();
        final long hi = io.getHi();
        // When inputs can approach Long.MIN_VALUE (within 24h), keep the conservative margin in
        // both directions to guard negative underflow wraparound and historic LMT truncation at
        // open ends. Otherwise only a positive tail forward shift can wrap past Long.MAX_VALUE.
        final boolean isLowerNearMin = minTimestamp < Long.MIN_VALUE + margin;
        final long maxPosForwardShift = isLowerNearMin
                ? margin
                : (shiftSign < 0 ? tzRules.getMaxTailOffset() : -tzRules.getMinTailOffset());
        final long maxNegForwardShift = isLowerNearMin ? -margin : 0;
        if (shiftWrapsIntoRange(maxPosForwardShift, lo, hi, minTimestamp, maxTimestamp)
                || shiftWrapsIntoRange(maxNegForwardShift, lo, hi, minTimestamp, maxTimestamp)) {
            return NONE;
        }
        final boolean isLoFinite = lo != Numbers.LONG_NULL;
        final boolean isHiFinite = hi != Long.MAX_VALUE;
        final boolean hasUpperWrapRisk = maxPosForwardShift > 0 && maxPosForwardShift > Long.MAX_VALUE - maxTimestamp;

        if ((isLoFinite || isHiFinite)
                && tryZoneOffsetExact(io, tzRules, margin, shiftSign, lo, hi, isLoFinite, isHiFinite, isNested, hasUpperWrapRisk)) {
            return EXACT;
        }

        long widenedLo = lo;
        long widenedHi = hi;
        if (isLoFinite) {
            if (lo <= Long.MIN_VALUE + margin) {
                return NONE;
            }
            widenedLo = lo - margin;
        }
        if (isHiFinite) {
            if (hi >= Long.MAX_VALUE - margin) {
                return NONE;
            }
            widenedHi = hi + margin;
        }
        io.of(widenedLo, widenedHi);
        return SUPERSET;
    }

    /**
     * Returns whether either finite end of {@code [lo, hi]} lies outside {@code [minSafe, maxSafe]}.
     * Only {@link Long#MIN_VALUE} denotes an open lower bound and only {@link Long#MAX_VALUE}
     * denotes an open upper bound, so boundary points {@code [MIN, MIN]} and {@code [MAX, MAX]}
     * fail the check instead of masquerading as open ends.
     */
    static boolean isIntervalEndNearLongLimits(long lo, long hi, long minSafe, long maxSafe) {
        return (lo != Long.MIN_VALUE && (lo < minSafe || lo > maxSafe))
                || (hi != Long.MAX_VALUE && (hi < minSafe || hi > maxSafe));
    }

    /**
     * Probes a timezone-aware function across both an immediate DST transition jump
     * ({@code dstLookahead}) and a DST gap that empties {@code intervals} at compile time.
     */
    static boolean probeDstTickInversion(
            MonotonicTimestampFunction self,
            LongList intervals,
            Interval scratch,
            long dstLookahead,
            long emptyGapMargin
    ) {
        assert intervals.size() == 2;
        final long prevLo = intervals.getQuick(0);
        final long prevHi = intervals.getQuick(1);
        assert prevHi != Long.MAX_VALUE;
        if (dstLookahead > 0) {
            if (prevHi >= Long.MAX_VALUE - dstLookahead) {
                return false;
            }
            intervals.setQuick(1, prevHi + dstLookahead);
        }
        if (self.invertTimestampIntervals(intervals, 0, scratch) != EXACT) {
            return false;
        }
        if (intervals.size() == 0) {
            if (emptyGapMargin == 0) {
                return false;
            }
            refillWidenedProbe(intervals, prevLo, prevHi, emptyGapMargin);
            return true;
        }
        collapseToEnvelope(intervals);
        return true;
    }

    /**
     * Refills an empty {@code intervals} list with {@code [prevLo - margin, prevHi + margin]}.
     * Callers only reach an empty DST gap on finite bounds and verify both ends stay strictly
     * inside {@code (Long.MIN_VALUE + margin, Long.MAX_VALUE - margin)} via
     * {@link #hasEndNearLongLimits}.
     */
    static void refillWidenedProbe(LongList intervals, long prevLo, long prevHi, long margin) {
        assert intervals.size() == 0 && prevLo != Numbers.LONG_NULL && prevHi != Long.MAX_VALUE;
        assert prevLo > Long.MIN_VALUE + margin && prevHi < Long.MAX_VALUE - margin;
        intervals.add(prevLo - margin, prevHi + margin);
    }

    /**
     * Multi-interval counterpart to {@link #shiftWrapsIntoRange}: returns whether a forward shift
     * bounded by {@code [maxNegForwardShift, maxPosForwardShift]} can wrap a storable input past
     * {@code Long.MAX_VALUE} into the first interval, past {@code Long.MIN_VALUE} into the last
     * interval, or out of an open-upper interval that the exact multi-interval zone converters leave
     * untruncated. The intervals are ascending, disjoint and non-empty.
     */
    static boolean shiftWrapsIntoIntervals(
            long maxPosForwardShift,
            long maxNegForwardShift,
            LongList intervals,
            int startIndex,
            long minTimestamp,
            long maxTimestamp
    ) {
        final int size = intervals.size();
        if (size <= startIndex) {
            return false;
        }
        final long firstLo = intervals.getQuick(startIndex);
        final long firstHi = intervals.getQuick(startIndex + 1);
        final long lastLo = intervals.getQuick(size - 2);
        final long lastHi = intervals.getQuick(size - 1);
        return shiftWrapsIntoRange(maxPosForwardShift, firstLo, firstHi, minTimestamp, maxTimestamp)
                || shiftWrapsIntoRange(maxNegForwardShift, lastLo, lastHi, minTimestamp, maxTimestamp)
                || (firstLo != Numbers.LONG_NULL && lastHi == Long.MAX_VALUE
                && maxPosForwardShift > 0 && maxPosForwardShift > Long.MAX_VALUE - maxTimestamp);
    }

    /**
     * Returns true when the forward function {@code arg + shift} can overflow {@code Long.MAX_VALUE}
     * or underflow {@code Long.MIN_VALUE} into {@code [lo, hi]} in a way that splits the preimage.
     * A direct designated timestamp lies in {@code [0, maxTimestamp]}, so a negative shift cannot
     * underflow, while an inner monotonic sub-expression can reach {@code Long.MIN_VALUE + 1} and
     * underflow to a high value near {@code Long.MAX_VALUE}. A split cannot be captured by a single
     * interval, so the inverse must decline ({@link #NONE}) and leave the predicate a row filter.
     * <p>
     * Overflow is reachable only when {@code maxTimestamp + shift} wraps, i.e.
     * {@code shift > Long.MAX_VALUE - maxTimestamp}. Underflow is reachable only when
     * {@code minTimestamp < 0} and {@code minTimestamp + shift} wraps past {@code Long.MIN_VALUE},
     * i.e. {@code shift < Long.MIN_VALUE - minTimestamp}. For direct micros columns the ceiling is
     * {@code 9999-12-31} and the floor is {@code 0}, so realistic shifts never trigger this check.
     * Nanos report {@code maxTimestamp == Long.MAX_VALUE} for legacy rows written before the write
     * cap took effect, and {@code minTimestamp == 0}.
     */
    static boolean shiftWrapsIntoRange(long shift, long lo, long hi, long minTimestamp, long maxTimestamp) {
        if (shift > 0) {
            return hi != Long.MAX_VALUE
                    && lo <= Long.MIN_VALUE + (shift - 1)
                    && shift > Long.MAX_VALUE - maxTimestamp;
        }
        if (shift < 0) {
            return lo != Numbers.LONG_NULL
                    && hi >= Long.MAX_VALUE + (shift + 1)
                    && minTimestamp < 0
                    && shift < Long.MIN_VALUE - minTimestamp;
        }
        return false;
    }

    /**
     * Returns a sound lower bound (at most {@code 0}) on any non-null output of {@code arg + shift}
     * given {@code arg in [inputFloor, maxTimestamp]} with {@code inputFloor <= 0}.
     */
    static long shiftedFloor(long inputFloor, long shift, long maxTimestamp) {
        if (shift == Numbers.LONG_NULL) {
            return Long.MIN_VALUE + 1;
        }
        if (shift >= 0) {
            return shift > Long.MAX_VALUE - maxTimestamp ? Long.MIN_VALUE + 1 : inputFloor;
        }
        return inputFloor <= Long.MIN_VALUE - shift ? Long.MIN_VALUE + 1 : inputFloor + shift;
    }

    /**
     * Returns a sound lower bound (at most {@code 0}) on any non-null output of a named-zone
     * function whose tail forward shift is bounded above by {@code maxTailPosShift} and whose
     * negative shift has magnitude at most {@code margin} ({@code > 0}), given
     * {@code arg in [inputFloor, maxTimestamp]} with {@code inputFloor <= 0}.
     */
    static long shiftedZoneFloor(long inputFloor, long maxTailPosShift, long margin, long maxTimestamp) {
        assert margin > 0;
        if (inputFloor <= Long.MIN_VALUE + margin
                || (maxTailPosShift > 0 && maxTailPosShift > Long.MAX_VALUE - maxTimestamp)) {
            return Long.MIN_VALUE + 1;
        }
        return inputFloor - margin;
    }

    private static boolean tryZoneOffsetExact(
            Interval io,
            TimeZoneRules tzRules,
            long margin,
            int shiftSign,
            long lo,
            long hi,
            boolean isLoFinite,
            boolean isHiFinite,
            boolean isNested,
            boolean hasUpperWrapRisk
    ) {
        final long windowLo;
        final long windowHi;
        final long ref;
        if (isLoFinite && isHiFinite) {
            if (lo < Long.MIN_VALUE + margin || hi > Long.MAX_VALUE - margin) {
                return false;
            }
            windowLo = lo - margin;
            windowHi = hi + margin;
            ref = lo;
        } else if (isLoFinite) {
            if (lo < Long.MIN_VALUE + margin || lo > Long.MAX_VALUE - margin) {
                return false;
            }
            // On nested chains (e.g. ts::TIMESTAMP_NS), truncating Long.MAX_VALUE to a finite
            // bound would hide cast-overflow exceptions from CastTimestampToTimestamp and depends
            // on the upper-end DST season. Fall back to SUPERSET with hi = Long.MAX_VALUE so
            // pruning from lo still applies and the residual filter handles the upper boundary.
            if (isNested && hasUpperWrapRisk) {
                return false;
            }
            windowLo = lo - margin;
            windowHi = lo + margin;
            ref = lo;
        } else {
            if (hi < Long.MIN_VALUE + margin || hi > Long.MAX_VALUE - margin) {
                return false;
            }
            windowLo = hi - margin;
            windowHi = hi + margin;
            ref = hi;
        }
        // A transition inside the +/-24h window means the offset is not constant across the preimage.
        if (tzRules.getNextDST(windowLo) <= windowHi) {
            return false;
        }
        final long offset = shiftSign * tzRules.getOffset(ref);
        final long outLo = isLoFinite ? lo + offset : Numbers.LONG_NULL;
        final long outHi;
        if (isHiFinite) {
            outHi = hi + offset;
        } else if (hasUpperWrapRisk) {
            // A direct TIMESTAMP_NS column with a positive forward shift near Long.MAX_VALUE
            // wraps inputs above Long.MAX_VALUE + tailOffset. Derive the cutoff from the zone's
            // actual offset at Long.MAX_VALUE (only when no DST transition falls within 48h of it)
            // rather than extrapolating ref's season.
            if (tzRules.getNextDST(Long.MAX_VALUE - 2 * margin) != Long.MAX_VALUE) {
                return false;
            }
            final long tailOffset = shiftSign * tzRules.getOffset(Long.MAX_VALUE);
            outHi = tailOffset < 0 ? Long.MAX_VALUE + tailOffset : Long.MAX_VALUE;
        } else {
            outHi = Long.MAX_VALUE;
        }
        io.of(outLo, outHi);
        return true;
    }

    /**
     * Returns the argument that carries the timestamp. Every other argument must
     * be constant or runtime-constant.
     */
    Function getTimestampArg();

    /**
     * Returns whether an inner layer in this chain can throw on an open lower bound (a widening
     * {@code TIMESTAMP -> TIMESTAMP_NS} cast wrapping a monotonic sub-expression). Outer constant
     * shifts check this so they leave {@link Numbers#LONG_NULL} open and grade {@link #SUPERSET}
     * rather than truncating it to a finite cutoff that would prune underflowing rows.
     */
    default boolean hasOpenLowerCastUnderflow() {
        return getTimestampArg() instanceof MonotonicTimestampFunction m && m.hasOpenLowerCastUnderflow();
    }

    /**
     * Returns whether an inner layer in this chain can throw on an open upper bound (a widening
     * {@code TIMESTAMP -> TIMESTAMP_NS} cast). Outer constant shifts and {@code timestamp_ceil}
     * check this so they leave {@link Long#MAX_VALUE} open and grade {@link #SUPERSET} rather
     * than truncating it to a finite cutoff that would prune overflowing rows.
     */
    default boolean hasOpenUpperCastOverflow() {
        return getTimestampArg() instanceof MonotonicTimestampFunction m && m.hasOpenUpperCastOverflow();
    }

    /**
     * Inverts value ranges of this function's result into the ranges of its timestamp argument,
     * as {@link #invertTimestampInterval(Interval)} inverts one. On entry the intervals of
     * {@code intervals} from {@code startIndex} on are the closed intervals that this function's
     * result must fall in, in ascending order, apart and none empty. On exit they are the
     * intervals that the timestamp argument must fall in, in ascending order and apart. Returns
     * the least exact grade of the intervals; after {@link #NONE} the intervals from
     * {@code startIndex} on are undefined.
     * <p>
     * The default inverts one interval at a time, drops those that no timestamp maps into, and
     * joins those that a superset makes overlap.
     *
     * @param scratch an interval that the method may overwrite
     */
    default int invertTimestampIntervals(LongList intervals, int startIndex, Interval scratch) {
        int grade = EXACT;
        int writeIndex = startIndex;
        for (int i = startIndex, n = intervals.size(); i < n; i += 2) {
            scratch.of(intervals.getQuick(i), intervals.getQuick(i + 1));
            final int intervalGrade = invertTimestampInterval(scratch);
            if (intervalGrade == NONE) {
                return NONE;
            }
            if (intervalGrade == SUPERSET) {
                grade = SUPERSET;
            }
            if (scratch.getLo() <= scratch.getHi()) {
                intervals.setQuick(writeIndex++, scratch.getLo());
                intervals.setQuick(writeIndex++, scratch.getHi());
            }
        }
        intervals.setPos(writeIndex);
        IntervalUtils.sortAndUnionInPlace(intervals, startIndex);
        return grade;
    }

    /**
     * Returns whether {@link #invertTimestampIntervals} grades any finite intervals
     * {@link #EXACT}, unless an end of an inverted interval would overflow the long range, which
     * it grades otherwise. A predicate {@code g(ts) IN 'tick'}, whose intervals the scan resolves
     * when it opens, needs no residual filter when every function of {@code g} returns true here.
     * <p>
     * The default holds where {@link #invertTimestampInterval(Interval)} grades an unbounded
     * interval {@link #EXACT}: its contract grades no bounded interval less exactly, short of
     * such an overflow.
     *
     * @param scratch an interval that the method may overwrite
     */
    default boolean isExactForFiniteIntervals(Interval scratch) {
        scratch.of(Numbers.LONG_NULL, Long.MAX_VALUE);
        return invertTimestampInterval(scratch) == EXACT;
    }

    /**
     * Returns a sound lower bound (always {@code <= 0}) on any non-null value this function can
     * produce over storable designated timestamps. Callers inspect this through
     * {@link #shiftInputFloor()} to decide whether an outer negative shift can underflow
     * {@code Long.MIN_VALUE}.
     */
    default long minOutputTimestamp() {
        return Long.MIN_VALUE + 1;
    }

    /**
     * Probes whether this function inverts the single probe envelope {@code [lo, hi]} in
     * {@code intervals} (including any immediate bucket-boundary or DST-transition expansion)
     * {@link #EXACT}ly, replacing {@code intervals} with a non-empty bounding interval in
     * {@link #getTimestampArg()}'s domain for probing inner layers. Callers verify
     * {@link #isExactForFiniteIntervals(Interval)} and pass a finite upper bound
     * ({@code hi != Long.MAX_VALUE}).
     */
    default boolean probeTickInversionExact(LongList intervals, Interval scratch) {
        assert intervals.size() == 2;
        if (invertTimestampIntervals(intervals, 0, scratch) != EXACT) {
            return false;
        }
        assert intervals.size() >= 2;
        collapseToEnvelope(intervals);
        return true;
    }

    /**
     * Nondecreasing on the non-negative domain of a designated timestamp.
     * This is stronger than the interval-pruning contract, which permits supersets.
     */
    default boolean preservesTimestampOrder() {
        return false;
    }

    /**
     * Returns the ceiling on this shift function's input for the overflow check in
     * {@link #invertConstantShift}. Only the innermost shift sits directly on the designated
     * timestamp, whose stored values {@code TableWriter}/{@code WalWriter.validateBounds} caps at
     * the domain ceiling; there the driver ceiling ({@link TimestampDriver#getMaxDesignatedTimestamp})
     * bounds the wrap exactly. An outer shift's input is an inner sub-expression whose value can
     * exceed that ceiling by the accumulated inner shifts, so the driver ceiling would understate the
     * reachable range; there this returns {@code Long.MAX_VALUE}, which makes any positive shift
     * decline (the conservative, always-sound choice). Without this distinction a chain of shifts
     * whose sum overflows -- but whose per-layer shifts each stay under the gap -- would wrongly
     * prune and drop matching rows.
     */
    default long shiftInputCeiling(int timestampType) {
        return getTimestampArg() instanceof MonotonicTimestampFunction
                ? Long.MAX_VALUE
                : ColumnType.getTimestampDriver(timestampType).getMaxDesignatedTimestamp();
    }

    /**
     * Returns the floor (always {@code <= 0}) on this shift function's input for the
     * negative-underflow check in {@link #shiftWrapsIntoRange}. A direct designated-timestamp
     * column is non-negative ({@code 0}), while an inner monotonic sub-expression reports its
     * sound output floor via {@link #minOutputTimestamp()}.
     */
    default long shiftInputFloor() {
        return getTimestampArg() instanceof MonotonicTimestampFunction m
                ? m.minOutputTimestamp()
                : 0L;
    }

    /**
     * Returns whether inverting a finite interval {@code [lo, hi]} can widen the lower end to the
     * open lower sentinel ({@link Numbers#LONG_NULL}) while leaving the upper end finite, as a
     * floor with a non-zero origin does when {@code lo <= origin <= hi}.
     */
    default boolean widensLowerBoundToOpen() {
        return false;
    }

    /**
     * Inverts a value range of this function's result into a range on its timestamp
     * argument.
     * <p>
     * On entry {@code io} holds the closed interval {@code [lo, hi]} that this
     * function's result must fall in, expressed in this function's output domain.
     * On exit {@code io} holds the interval the timestamp argument must fall in.
     * {@link io.questdb.std.Numbers#LONG_NULL} is the open lower bound and
     * {@link Long#MAX_VALUE} the open upper bound; an empty result is encoded as
     * {@code lo > hi}.
     * <p>
     * The returned grade ({@link #EXACT}, {@link #SUPERSET} or {@link #NONE}) may
     * depend on the bound values (a named-zone function is EXACT only for bounds that
     * fall within a single DST segment). Probing with an unbounded interval must yield
     * a sound, conservative grade -- never more optimistic than any bounded interval --
     * which is what the runtime-deferred path relies on.
     */
    int invertTimestampInterval(Interval io);
}
