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

import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.WindowSpec;

/**
 * The frame of a window call, resolved from its specification as the binder validated it: the rows of the partition,
 * in the window's order, that a row's value reads. A bound counts rows (ROWS) or designated timestamp units back from
 * the current row (RANGE), as legacy encodes them: {@link #lo} is {@link Long#MIN_VALUE} for UNBOUNDED PRECEDING and
 * otherwise at most 0; {@link #hi} is {@link Long#MAX_VALUE} for UNBOUNDED FOLLOWING, a count of rows FOLLOWING, 0 for
 * the current row and below 0 for rows PRECEDING. EXCLUDE CURRENT ROW of a frame that ends at the current row ends it
 * one unit before: one row, or one timestamp tick, which excludes the rows of the current timestamp. A RANGE frame
 * that ends at the current row ends at the current row, not at its last peer.
 * <p>
 * The frames where legacy returns wrong rows resolve to PostgreSQL's: a frame UNBOUNDED on both sides holds the
 * partition whatever its mode and order, and without ORDER BY a RANGE frame from UNBOUNDED PRECEDING to the current row
 * holds the partition, the current row excluded when the frame excludes it, as every row is a peer of the current one.
 */
final class WindowFrame {
    final long hi;
    final boolean isAnchored;
    // the frame holds the partition but the current row
    final boolean isExcludingCurrent;
    final boolean isIgnoreNulls;
    final boolean isOrdered;
    final boolean isRange;
    final long lo;

    private WindowFrame(boolean isRange, long lo, long hi, boolean isOrdered, boolean isIgnoreNulls, boolean isExcludingCurrent, boolean isAnchored) {
        this.isRange = isRange;
        this.lo = lo;
        this.hi = hi;
        this.isOrdered = isOrdered;
        this.isIgnoreNulls = isIgnoreNulls;
        this.isExcludingCurrent = isExcludingCurrent;
        this.isAnchored = isAnchored;
    }

    /**
     * The frame of {@code spec} over rows whose designated timestamp is of {@code timestampType}: a RANGE bound with a
     * time unit converts to that timestamp's units, as the binder converted it to validate it.
     */
    static WindowFrame of(WindowSpec spec, int timestampType) {
        final boolean isRange = spec.getFramingMode() == WindowExpression.FRAMING_RANGE;
        final boolean isOrdered = spec.getOrderByColumnIds().size() > 0;
        final long lo = spec.getFrameLo(timestampType);
        final boolean isAnchored = spec.isAnchored();
        if (lo == Long.MIN_VALUE && (spec.getRowsHi() == Long.MAX_VALUE || isRange && !isOrdered && spec.getRowsHi() == 0)) {
            final boolean isExcluding = spec.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW;
            return new WindowFrame(false, Long.MIN_VALUE, Long.MAX_VALUE, isOrdered, spec.isIgnoreNulls(), isExcluding, isAnchored);
        }
        return new WindowFrame(isRange, lo, spec.getFrameHi(timestampType), isOrdered, spec.isIgnoreNulls(), false, isAnchored);
    }

    /**
     * The rows of the frame of {@code spec} that {@code call} reads: those up to the current one for a function that
     * accepts a frame and ignores it.
     */
    static WindowFrame of(FunctionExpression call, WindowSpec spec, int timestampType) {
        final WindowFrame frame = of(spec, timestampType);
        return switch (call.getOverload().getWindowLowering()) {
            case CADENCE, CUME_DIST, DENSE_RANK, EMA, LAG, LEAD, LTTB, M4, MINMAX, NTILE, PERCENT_RANK, RANK,
                 ROW_NUMBER, SDT, UNIFORM, VWEMA ->
                    new WindowFrame(false, Long.MIN_VALUE, 0, frame.isOrdered, frame.isIgnoreNulls, false, frame.isAnchored);
            case null, default -> frame;
        };
    }

    /**
     * An anchored default RANGE with EXCLUDE CURRENT ROW ends one timestamp tick before the current row.
     */
    boolean isAnchoredExcludedRange() {
        return isAnchored && isRange && lo == Long.MIN_VALUE && hi == -1;
    }

    /**
     * A bounded timestamp interval ending at the current row or before it.
     */
    boolean isBoundedPrecedingRange() {
        return isRange && lo != Long.MIN_VALUE && lo <= hi && hi <= 0;
    }

    /**
     * A ROWS frame starting a finite number of rows back and ending by the current row.
     */
    boolean isBoundedPrecedingRows() {
        return !isRange && lo != Long.MIN_VALUE && lo < 0 && lo <= hi && hi <= 0;
    }

    /**
     * A RANGE frame ending at or before the current row, excluding the running frame UNBOUNDED..CURRENT ROW.
     */
    boolean isPrecedingRange() {
        return isRange && lo <= hi && hi <= 0 && (lo != Long.MIN_VALUE || hi < 0);
    }

    /**
     * A ROWS frame ending at or before the current row, excluding running and current-row-only frames.
     */
    boolean isPrecedingRows() {
        return !isRange && lo <= hi && hi <= 0 && (lo != Long.MIN_VALUE ? lo < 0 : hi < 0);
    }

    /**
     * Whether a RANGE frame bounds its rows by their designated timestamps' distance from the current row's.
     */
    boolean isCountingTime() {
        return isRange && !isEmpty() && (lo != Long.MIN_VALUE || hi != 0);
    }

    /**
     * Whether the frame holds no row of any partition: it ends before it starts.
     */
    boolean isEmpty() {
        return hi < lo;
    }

    /**
     * Whether the frame holds every row of the partition, see {@link #isExcludingCurrent}.
     */
    boolean isWhole() {
        return lo == Long.MIN_VALUE && hi == Long.MAX_VALUE;
    }
}
