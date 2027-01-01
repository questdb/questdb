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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.WindowSpec;

/**
 * The frame of a window call, resolved from its specification as the binder validated it: the rows of the partition,
 * in the window's order, that a row's value reads.
 * <p>
 * Carries both the full SQL:2011 frame descriptor ({@link #frameMode}, {@link #loKind}, 256-bit {@link #loL0}..{@link #loL3},
 * {@link #hiKind}, 256-bit {@link #hiL0}..{@link #hiL3}, {@link #exclusion}, {@link #rangeOrderType}) for the native
 * batch engine and the legacy signed {@link #lo} / {@link #hi} bounds for live-view checkpointed kernels and legacy
 * designated-timestamp RANGE compatibility.
 */
final class WindowFrame {
    final byte exclusion;
    final byte frameMode;
    final long hi;
    final byte hiKind;
    final long hiL0;
    final long hiL1;
    final long hiL2;
    final long hiL3;
    final boolean isAnchored;
    // the frame holds the partition but the current row (legacy whole-partition exclusion)
    final boolean isExcludingCurrent;
    final boolean isIgnoreNulls;
    final boolean isOrdered;
    final boolean isRange;
    final long lo;
    final byte loKind;
    final long loL0;
    final long loL1;
    final long loL2;
    final long loL3;
    final int rangeOrderType;

    private WindowFrame(
            byte frameMode,
            byte loKind,
            long loL0,
            long loL1,
            long loL2,
            long loL3,
            byte hiKind,
            long hiL0,
            long hiL1,
            long hiL2,
            long hiL3,
            byte exclusion,
            int rangeOrderType,
            boolean isRange,
            long lo,
            long hi,
            boolean isOrdered,
            boolean isIgnoreNulls,
            boolean isAnchored
    ) {
        this.frameMode = frameMode;
        this.loKind = loKind;
        this.loL0 = loL0;
        this.loL1 = loL1;
        this.loL2 = loL2;
        this.loL3 = loL3;
        this.hiKind = hiKind;
        this.hiL0 = hiL0;
        this.hiL1 = hiL1;
        this.hiL2 = hiL2;
        this.hiL3 = hiL3;
        this.exclusion = exclusion;
        this.rangeOrderType = rangeOrderType;
        this.isRange = isRange;
        this.lo = lo;
        this.hi = hi;
        this.isOrdered = isOrdered;
        this.isIgnoreNulls = isIgnoreNulls;
        this.isExcludingCurrent = exclusion == NativeWindow.EXCLUSION_CURRENT_ROW;
        this.isAnchored = isAnchored;
    }

    /**
     * The frame of {@code spec} over rows whose designated timestamp is of {@code timestampType}: a legacy RANGE bound
     * with a time unit converts to that timestamp's units, as the binder converted it to validate it.
     */
    static WindowFrame of(WindowSpec spec, int timestampType) {
        final boolean isOrdered = spec.getOrderByColumnIds().size() > 0;
        final boolean isIgnoreNulls = spec.isIgnoreNulls();
        final boolean isAnchored = spec.isAnchored();
        final int exclusionKind = spec.getExclusionKind();
        final byte nativeExclusion = toNativeExclusion(exclusionKind);
        final boolean isRange = spec.getFramingMode() == WindowExpression.FRAMING_RANGE;

        // Canonicalize whole-partition frames (ROWS, GROUPS, and peer-RANGE) to FRAME_MODE_ROWS
        // UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING while preserving the exclusion clause.
        if (spec.getLoBoundKind() == WindowSpec.BOUND_UNBOUNDED_PRECEDING
                && (spec.getHiBoundKind() == WindowSpec.BOUND_UNBOUNDED_FOLLOWING
                || isRange && !isOrdered && spec.getHiBoundKind() == WindowSpec.BOUND_CURRENT_ROW)) {
            return new WindowFrame(
                    NativeWindow.FRAME_MODE_ROWS,
                    NativeWindow.BOUND_UNBOUNDED_PRECEDING, 0, 0, 0, 0,
                    NativeWindow.BOUND_UNBOUNDED_FOLLOWING, 0, 0, 0, 0,
                    nativeExclusion,
                    ColumnType.UNDEFINED,
                    false,
                    Long.MIN_VALUE,
                    Long.MAX_VALUE,
                    isOrdered,
                    isIgnoreNulls,
                    isAnchored
            );
        }

        if (spec.isPeerRange()) {
            return new WindowFrame(
                    NativeWindow.FRAME_MODE_RANGE,
                    spec.getLoBoundKind(),
                    spec.getRangeLoL0(), spec.getRangeLoL1(), spec.getRangeLoL2(), spec.getRangeLoL3(),
                    spec.getHiBoundKind(),
                    spec.getRangeHiL0(), spec.getRangeHiL1(), spec.getRangeHiL2(), spec.getRangeHiL3(),
                    nativeExclusion,
                    spec.getRangeOrderType(),
                    true,
                    spec.getRowsLo(),
                    spec.getRowsHi(),
                    isOrdered,
                    isIgnoreNulls,
                    isAnchored
            );
        }

        if (spec.getFramingMode() == WindowExpression.FRAMING_GROUPS) {
            final byte loKind = spec.getLoBoundKind();
            final byte hiKind = spec.getHiBoundKind();
            return new WindowFrame(
                    NativeWindow.FRAME_MODE_GROUPS,
                    loKind,
                    boundMagnitude(loKind, spec.getRowsLo()), 0, 0, 0,
                    hiKind,
                    boundMagnitude(hiKind, spec.getRowsHi()), 0, 0, 0,
                    nativeExclusion,
                    ColumnType.UNDEFINED,
                    false,
                    spec.getRowsLo(),
                    spec.getRowsHi(),
                    isOrdered,
                    isIgnoreNulls,
                    isAnchored
            );
        }

        final long lo = spec.getFrameLo(timestampType);
        if (isRange) {
            final long hi = spec.getFrameHi(timestampType);
            if (lo == Long.MIN_VALUE && hi == 0) {
                return new WindowFrame(
                        NativeWindow.FRAME_MODE_ROWS,
                        NativeWindow.BOUND_UNBOUNDED_PRECEDING, 0, 0, 0, 0,
                        NativeWindow.BOUND_CURRENT_ROW, 0, 0, 0, 0,
                        NativeWindow.EXCLUSION_NO_OTHERS,
                        ColumnType.UNDEFINED,
                        true,
                        Long.MIN_VALUE,
                        0,
                        isOrdered,
                        isIgnoreNulls,
                        isAnchored
                );
            }
            final byte loKind = legacyRangeBoundKind(lo, true);
            final byte hiKind = legacyRangeBoundKind(hi, false);
            return new WindowFrame(
                    NativeWindow.FRAME_MODE_LEGACY_TIME_RANGE,
                    loKind,
                    loKind == NativeWindow.BOUND_PRECEDING ? -lo : 0, 0, 0, 0,
                    hiKind,
                    hiKind == NativeWindow.BOUND_PRECEDING ? -hi : 0, 0, 0, 0,
                    NativeWindow.EXCLUSION_NO_OTHERS,
                    ColumnType.UNDEFINED,
                    true,
                    lo,
                    hi,
                    isOrdered,
                    isIgnoreNulls,
                    isAnchored
            );
        }

        final byte loKind = spec.getLoBoundKind();
        byte hiKind = spec.getHiBoundKind();
        long hi = spec.getFrameHi(timestampType);
        byte effExclusion = nativeExclusion;
        final long loMag = boundMagnitude(loKind, lo);
        final long hiMag;
        if (exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW
                && loKind != NativeWindow.BOUND_FOLLOWING
                && (hiKind == NativeWindow.BOUND_CURRENT_ROW || hiKind == NativeWindow.BOUND_PRECEDING)) {
            // Legacy ROWS ending at or before CURRENT ROW: EXCLUDE CURRENT ROW folds into hi = -1 when hi == 0,
            // and is a no-op when hi < 0, keeping the frame streamable and preserving empty-frame folding.
            effExclusion = NativeWindow.EXCLUSION_NO_OTHERS;
            if (hiKind == NativeWindow.BOUND_CURRENT_ROW || spec.getRowsHi() == 0) {
                hi = -1;
                hiKind = NativeWindow.BOUND_PRECEDING;
                hiMag = 1;
            } else {
                hiMag = boundMagnitude(hiKind, hi);
            }
        } else {
            hiMag = boundMagnitude(hiKind, hi);
        }
        return new WindowFrame(
                NativeWindow.FRAME_MODE_ROWS,
                loKind,
                loMag, 0, 0, 0,
                hiKind,
                hiMag, 0, 0, 0,
                effExclusion,
                ColumnType.UNDEFINED,
                false,
                lo,
                hi,
                isOrdered,
                isIgnoreNulls,
                isAnchored
        );
    }

    /**
     * The rows of the frame of {@code spec} that {@code call} reads: those up to the current one for a function that
     * accepts a frame and ignores it.
     */
    static WindowFrame of(FunctionExpression call, WindowSpec spec, int timestampType) {
        final WindowFrame frame = of(spec, timestampType);
        return switch (call.getOverload().getWindowLowering()) {
            case CADENCE, CUME_DIST, DENSE_RANK, EMA, LAG, LEAD, LTTB, M4, MINMAX, NTILE, PERCENT_RANK, RANK,
                 ROW_NUMBER, SDT, UNIFORM, VWEMA -> new WindowFrame(
                    NativeWindow.FRAME_MODE_ROWS,
                    NativeWindow.BOUND_UNBOUNDED_PRECEDING, 0, 0, 0, 0,
                    NativeWindow.BOUND_CURRENT_ROW, 0, 0, 0, 0,
                    NativeWindow.EXCLUSION_NO_OTHERS,
                    ColumnType.UNDEFINED,
                    false,
                    Long.MIN_VALUE,
                    0,
                    frame.isOrdered,
                    frame.isIgnoreNulls,
                    frame.isAnchored
            );
            case null, default -> frame;
        };
    }

    private static long boundMagnitude(byte kind, long signedValue) {
        return switch (kind) {
            case NativeWindow.BOUND_PRECEDING -> signedValue == Long.MIN_VALUE ? Long.MAX_VALUE : -signedValue;
            case NativeWindow.BOUND_FOLLOWING -> signedValue;
            default -> 0;
        };
    }

    private static byte legacyRangeBoundKind(long bound, boolean isLower) {
        if (isLower && bound == Long.MIN_VALUE) {
            return NativeWindow.BOUND_UNBOUNDED_PRECEDING;
        }
        if (bound == 0) {
            return NativeWindow.BOUND_CURRENT_ROW;
        }
        return NativeWindow.BOUND_PRECEDING;
    }

    private static byte toNativeExclusion(int exclusionKind) {
        return switch (exclusionKind) {
            case WindowExpression.EXCLUDE_CURRENT_ROW -> NativeWindow.EXCLUSION_CURRENT_ROW;
            case WindowExpression.EXCLUDE_GROUP -> NativeWindow.EXCLUSION_GROUP;
            case WindowExpression.EXCLUDE_TIES -> NativeWindow.EXCLUSION_TIES;
            default -> NativeWindow.EXCLUSION_NO_OTHERS;
        };
    }

    /**
     * An anchored default RANGE with EXCLUDE CURRENT ROW ends one timestamp tick before the current row.
     */
    boolean isAnchoredExcludedRange() {
        return isAnchored && isLegacyDesignatedTimeRange() && lo == Long.MIN_VALUE && hi == -1;
    }

    /**
     * A bounded timestamp interval ending at the current row or before it.
     */
    boolean isBoundedPrecedingRange() {
        return isLegacyDesignatedTimeRange() && lo != Long.MIN_VALUE && lo <= hi && hi <= 0;
    }

    /**
     * A ROWS frame starting a finite number of rows back and ending by the current row.
     */
    boolean isBoundedPrecedingRows() {
        return frameMode == NativeWindow.FRAME_MODE_ROWS
                && exclusion == NativeWindow.EXCLUSION_NO_OTHERS
                && lo != Long.MIN_VALUE && lo < 0 && lo <= hi && hi <= 0;
    }

    /**
     * Whether a legacy designated-timestamp RANGE frame bounds its rows by their designated timestamps' distance
     * from the current row's.
     */
    boolean isCountingTime() {
        return isLegacyDesignatedTimeRange() && !isEmpty();
    }

    /**
     * Whether the frame holds no row of any partition.
     * Does not statically fold inverted SQL:2011 RANGE offset bounds because NULL ORDER BY keys still match
     * their own NULL peer group.
     */
    boolean isEmpty() {
        if (frameMode == NativeWindow.FRAME_MODE_LEGACY_TIME_RANGE) {
            return hi < lo;
        }
        if (frameMode == NativeWindow.FRAME_MODE_RANGE) {
            final boolean isZeroLo = loKind == NativeWindow.BOUND_CURRENT_ROW
                    || (loKind == NativeWindow.BOUND_PRECEDING || loKind == NativeWindow.BOUND_FOLLOWING)
                    && (loL0 | loL1 | loL2 | loL3) == 0;
            final boolean isZeroHi = hiKind == NativeWindow.BOUND_CURRENT_ROW
                    || (hiKind == NativeWindow.BOUND_PRECEDING || hiKind == NativeWindow.BOUND_FOLLOWING)
                    && (hiL0 | hiL1 | hiL2 | hiL3) == 0;
            return isZeroLo && isZeroHi && exclusion == NativeWindow.EXCLUSION_GROUP;
        }
        final boolean isInverted = switch (loKind) {
            case NativeWindow.BOUND_PRECEDING ->
                    hiKind == NativeWindow.BOUND_PRECEDING && Long.compareUnsigned(loL0, hiL0) < 0;
            case NativeWindow.BOUND_CURRENT_ROW -> hiKind == NativeWindow.BOUND_PRECEDING && hiL0 != 0;
            case NativeWindow.BOUND_FOLLOWING -> switch (hiKind) {
                case NativeWindow.BOUND_PRECEDING -> loL0 != 0 || hiL0 != 0;
                case NativeWindow.BOUND_CURRENT_ROW -> loL0 != 0;
                case NativeWindow.BOUND_FOLLOWING -> Long.compareUnsigned(loL0, hiL0) > 0;
                default -> false;
            };
            default -> false;
        };
        if (isInverted) {
            return true;
        }
        final boolean isZeroLo = loKind == NativeWindow.BOUND_CURRENT_ROW
                || (loKind == NativeWindow.BOUND_PRECEDING || loKind == NativeWindow.BOUND_FOLLOWING) && loL0 == 0;
        final boolean isZeroHi = hiKind == NativeWindow.BOUND_CURRENT_ROW
                || (hiKind == NativeWindow.BOUND_PRECEDING || hiKind == NativeWindow.BOUND_FOLLOWING) && hiL0 == 0;
        if (isZeroLo && isZeroHi) {
            if (frameMode == NativeWindow.FRAME_MODE_ROWS) {
                return exclusion == NativeWindow.EXCLUSION_CURRENT_ROW || exclusion == NativeWindow.EXCLUSION_GROUP;
            }
            return exclusion == NativeWindow.EXCLUSION_GROUP;
        }
        return false;
    }

    /**
     * Whether this frame uses SQL:2011 peer-aware RANGE semantics over the window's ORDER BY key(s).
     */
    boolean isGenericRange() {
        return frameMode == NativeWindow.FRAME_MODE_RANGE;
    }

    /**
     * Whether this frame uses GROUPS semantics.
     */
    boolean isGroups() {
        return frameMode == NativeWindow.FRAME_MODE_GROUPS;
    }

    /**
     * Whether this frame uses QuestDB's legacy designated-timestamp row-ending RANGE semantics.
     */
    boolean isLegacyDesignatedTimeRange() {
        return frameMode == NativeWindow.FRAME_MODE_LEGACY_TIME_RANGE;
    }

    /**
     * A RANGE frame ending at or before the current row, excluding the running frame UNBOUNDED..CURRENT ROW.
     */
    boolean isPrecedingRange() {
        return isLegacyDesignatedTimeRange() && lo <= hi && hi <= 0 && (lo != Long.MIN_VALUE || hi < 0);
    }

    /**
     * A ROWS frame ending at or before the current row, excluding running and current-row-only frames.
     */
    boolean isPrecedingRows() {
        return frameMode == NativeWindow.FRAME_MODE_ROWS
                && exclusion == NativeWindow.EXCLUSION_NO_OTHERS
                && lo <= hi && hi <= 0 && (lo != Long.MIN_VALUE ? lo < 0 : hi < 0);
    }

    /**
     * Maximum number of rows this frame can hold for any row of any partition, or {@link Long#MAX_VALUE} when
     * unbounded or not row-count bounded (e.g. RANGE or GROUPS frames where arbitrarily many peers can fall in the
     * frame).
     */
    long maxRowCount() {
        if (isEmpty()) {
            return 0;
        }
        if (frameMode != NativeWindow.FRAME_MODE_ROWS
                || loKind == NativeWindow.BOUND_UNBOUNDED_PRECEDING
                || hiKind == NativeWindow.BOUND_UNBOUNDED_FOLLOWING) {
            return Long.MAX_VALUE;
        }
        final long loBefore = loKind == NativeWindow.BOUND_PRECEDING ? loL0 : 0;
        final long loAfter = loKind == NativeWindow.BOUND_FOLLOWING ? loL0 : 0;
        final long hiBefore = hiKind == NativeWindow.BOUND_PRECEDING ? hiL0 : 0;
        final long hiAfter = hiKind == NativeWindow.BOUND_FOLLOWING ? hiL0 : 0;
        if (loBefore < 0 || loAfter < 0 || hiBefore < 0 || hiAfter < 0) {
            return Long.MAX_VALUE;
        }
        final long beforePart = loBefore - hiBefore;
        final long afterPart = hiAfter - loAfter;
        if (beforePart < 0 || afterPart < 0 || beforePart >= Long.MAX_VALUE - afterPart) {
            return Long.MAX_VALUE;
        }
        long count = beforePart + afterPart + 1;
        if ((exclusion == NativeWindow.EXCLUSION_CURRENT_ROW || exclusion == NativeWindow.EXCLUSION_GROUP)
                && (loKind != NativeWindow.BOUND_FOLLOWING || loL0 == 0)
                && (hiKind != NativeWindow.BOUND_PRECEDING || hiL0 == 0)) {
            count--;
        }
        return count;
    }

    /**
     * Whether this frame holds every row of the partition with no exclusion.
     */
    boolean isUnexcludedWhole() {
        return isWhole() && exclusion == NativeWindow.EXCLUSION_NO_OTHERS;
    }

    /**
     * Whether the frame spans every row of the partition (before any exclusion clause).
     */
    boolean isWhole() {
        return frameMode == NativeWindow.FRAME_MODE_ROWS
                && loKind == NativeWindow.BOUND_UNBOUNDED_PRECEDING
                && hiKind == NativeWindow.BOUND_UNBOUNDED_FOLLOWING;
    }

    /**
     * Whether evaluating this frame depends on peer group boundaries of the ORDER BY key(s).
     */
    boolean readsPeers() {
        return frameMode == NativeWindow.FRAME_MODE_GROUPS
                || frameMode == NativeWindow.FRAME_MODE_RANGE
                || exclusion == NativeWindow.EXCLUSION_GROUP
                || exclusion == NativeWindow.EXCLUSION_TIES;
    }
}
