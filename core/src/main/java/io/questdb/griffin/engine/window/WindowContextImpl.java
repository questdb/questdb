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

package io.questdb.griffin.engine.window;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.window.FollowingRowsFrame;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Mutable;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class WindowContextImpl implements WindowContext, Mutable {
    private boolean empty = true;
    private int exclusionKind;
    private int exclusionKindPos;
    private int framingMode;
    private boolean ignoreNulls;
    private boolean isBatchEngine;
    private boolean isBatchExtendedFrame;
    private boolean isDesignatedTimestampRead;
    private boolean isTimestampOrderRead;
    private boolean liveView;
    private int nullsDescPos;
    private int orderByDirection;
    private int orderByPos;
    private boolean ordered;
    private boolean isPartitioned;
    private ColumnTypes partitionByKeyTypes;
    private VirtualRecord partitionByRecord;
    private RecordSink partitionBySink;
    private long rowsHi;
    private int rowsHiExprPos;
    private int rowsHiKindPos;
    private long rowsLo;
    private int rowsLoExprPos;
    private int rowsLoKindPos;
    private int savedExclusionKind;
    private int savedFramingMode;
    private boolean savedIsBatchEngine;
    private boolean savedIsBatchExtendedFrame;
    private boolean savedIsDesignatedTimestampRead;
    private boolean savedIsPartitioned;
    private boolean savedIsTimestampOrderRead;
    private VirtualRecord savedPartitionByRecord;
    private RecordSink savedPartitionBySink;
    private long savedRowsHi;
    private long savedRowsLo;
    private int timestampIndex;
    private int timestampType;

    /**
     * Converts one RANGE frame bound from the time unit the user wrote into the designated
     * timestamp's native units, refusing a count the conversion cannot carry.
     * <p>
     * {@link TimestampDriver#from(long, char)} checks neither its multiply for overflow nor its
     * {@code int} narrowing for width, so a bound wider than the timestamp's units can hold comes
     * back as a different width - positive, or negative but far too small, or exactly zero - and
     * the frame the query evaluates is then not the one anybody wrote. {@link #validate(int,
     * boolean)} sees only the sign flip, and reports it as an unsupported frame start, naming a
     * cause the user did not write. The reject belongs here instead, at the bound's own position,
     * where it can name both the width that does not fit and the widest one that does.
     * <p>
     * The check is sign-symmetric, which matters because the two callers use opposite sign
     * conventions: a plain RANGE frame negates a PRECEDING bound, while the WINDOW JOIN
     * binding stores a PRECEDING bound positive. The {@code Long.MIN_VALUE} special case
     * below is reachable only from the negating caller, and only on the frame's START bound: a
     * bound reaches this method only when it carries a time unit, which the parser allows on
     * RANGE frames alone, and on a RANGE frame {@code normalizeWindowFrame()} folds a literal
     * {@code Long.MAX_VALUE PRECEDING} onto the sentinel at the start bound only.
     *
     * @param timestampType the designated timestamp type the frame is evaluated against
     * @param bound         the frame bound, negated for PRECEDING by the plain RANGE frame, in
     *                      {@code unit}s
     * @param unit          the time unit the bound is written in
     * @param position      the SQL position of the bound
     * @param boundName     "start" or "end", for the message
     * @return the bound in the designated timestamp's native units
     * @throws SqlException if the bound is too wide for the designated timestamp's units
     */
    public static long toTimestampUnits(
            int timestampType,
            long bound,
            char unit,
            int position,
            CharSequence boundName
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final long maxUnitValue = driver.getMaxUnitValue(unit);
        // Compare on the width, not the signed bound. normalizeWindowFrame() aliases a user-written
        // Long.MAX_VALUE PRECEDING onto the Long.MIN_VALUE UNBOUNDED sentinel at the frame's start,
        // and -maxUnitValue is Long.MIN_VALUE + 1 for units whose ceiling is Long.MAX_VALUE - which
        // is exactly what the frame's end negates to for the same width. A signed comparison would
        // reject a bound of exactly maxUnitValue at either end, one that compiled before this guard
        // existed.
        final long width = bound == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(bound);
        if (width > maxUnitValue) {
            throw SqlException.$(position, "RANGE frame ").put(boundName)
                    .put(" is out of range for the designated timestamp [width=").put(width)
                    .put(' ').put(WindowExpression.timeUnitName(unit))
                    .put(", max=").put(maxUnitValue).put(' ').put(WindowExpression.timeUnitName(unit))
                    .put(']');
        }
        return driver.from(bound, unit);
    }

    /**
     * The error of a frame end that is a number FOLLOWING: a window frame ends at the current row or before it, or at
     * UNBOUNDED FOLLOWING.
     */
    public static SqlException unsupportedFrameEnd(int rowsHiKindPos) {
        return SqlException.$(rowsHiKindPos, "frame end supports _number_ PRECEDING and CURRENT ROW only");
    }

    /**
     * Rejects a bound of a ROWS frame that ends at a bounded FOLLOWING offset when it counts more rows than
     * {@link #MAX_ROWS_FRAME_BOUND}, at the bound's own position. The functions that keep the rows of any other ROWS
     * frame check its bounds themselves, as one that keeps none, such as count(*), takes any.
     */
    public static void checkFollowingRowsBound(long bound, int position, CharSequence boundName) throws SqlException {
        if (bound > MAX_ROWS_FRAME_BOUND || bound < -MAX_ROWS_FRAME_BOUND) {
            throw SqlException.$(position, "frame ").put(boundName).put(" exceeds maximum supported size of ").put(MAX_ROWS_FRAME_BOUND);
        }
    }

    @Override
    public void clear() {
        this.empty = true;
        this.isPartitioned = false;
        this.partitionByRecord = null;
        this.partitionBySink = null;
        this.partitionByKeyTypes = null;
        this.ordered = false;
        this.orderByDirection = RecordCursorFactory.SCAN_DIRECTION_OTHER;
        this.orderByPos = 0;
        this.framingMode = WindowExpression.FRAMING_ROWS;
        this.rowsLo = Long.MIN_VALUE;
        this.rowsHi = Long.MAX_VALUE;
        this.exclusionKind = WindowExpression.EXCLUDE_NO_OTHERS;
        this.rowsLoExprPos = 0;
        this.rowsLoKindPos = 0;
        this.rowsHiExprPos = 0;
        this.rowsHiKindPos = 0;
        this.exclusionKindPos = 0;
        this.timestampIndex = -1;
        this.timestampType = ColumnType.UNDEFINED;
        this.ignoreNulls = false;
        this.isBatchEngine = false;
        this.isBatchExtendedFrame = false;
        this.isDesignatedTimestampRead = false;
        this.isTimestampOrderRead = false;
        this.liveView = false;
        this.nullsDescPos = 0;
    }

    @Override
    public void enterBatchExtendedFrame() {
        savedIsPartitioned = isPartitioned;
        savedPartitionByRecord = partitionByRecord;
        savedPartitionBySink = partitionBySink;
        savedFramingMode = framingMode;
        savedExclusionKind = exclusionKind;
        savedRowsLo = rowsLo;
        savedRowsHi = rowsHi;
        savedIsBatchEngine = isBatchEngine;
        savedIsBatchExtendedFrame = isBatchExtendedFrame;
        savedIsDesignatedTimestampRead = isDesignatedTimestampRead;
        savedIsTimestampOrderRead = isTimestampOrderRead;
        isPartitioned = false;
        partitionByRecord = null;
        partitionBySink = null;
        framingMode = WindowExpression.FRAMING_ROWS;
        exclusionKind = WindowExpression.EXCLUDE_NO_OTHERS;
        rowsLo = Long.MIN_VALUE;
        rowsHi = 0;
        isBatchExtendedFrame = false;
    }

    public int getExclusionKind() {
        return exclusionKind;
    }

    @Override
    public int getExclusionKindPos() {
        return exclusionKindPos;
    }

    public int getFramingMode() {
        return framingMode;
    }

    @Override
    public int getNullsDescPos() {
        return nullsDescPos;
    }

    public int getOrderByPos() {
        return orderByPos;
    }

    @Override
    public int getOrderByScanDirection() {
        return orderByDirection;
    }

    @Override
    public ColumnTypes getPartitionByKeyTypes() {
        return partitionByKeyTypes;
    }

    @Override
    public VirtualRecord getPartitionByRecord() {
        return partitionByRecord;
    }

    @Override
    public RecordSink getPartitionBySink() {
        return partitionBySink;
    }

    /**
     * Returns the frame's high bound, folding {@code EXCLUDE CURRENT ROW} into it: a raw
     * {@code CURRENT ROW} becomes one unit below the current row, in whatever unit the framing
     * mode counts in. For ROWS that is one row, which drops the current physical row and matches
     * the reference semantics. For RANGE it is one tick of the designated timestamp, which drops
     * every row tied at the current timestamp - what the standard calls {@code EXCLUDE GROUP}
     * rather than {@code EXCLUDE CURRENT ROW}. Both dispositions, and the peer-truncated
     * {@code CURRENT ROW} high bound they compose with, are pinned by
     * {@code WindowExcludeCurrentRowTest}; a peer-semantics correction has to restate them and to
     * widen the live-view repair bound that reads the RANGE shape as stateless - see
     * {@code LastValueWindowFunctionFactoryHelper}.
     */
    public long getRowsHi() {
        if (exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW && rowsHi == 0) {
            return -1;
        }
        return rowsHi;
    }

    @Override
    public int getRowsHiExprPos() {
        return rowsHiExprPos;
    }

    @Override
    public int getRowsHiKindPos() {
        return rowsHiKindPos;
    }

    public long getRowsLo() {
        return rowsLo;
    }

    @Override
    public int getRowsLoExprPos() {
        return rowsLoExprPos;
    }

    @Override
    public int getRowsLoKindPos() {
        return rowsLoKindPos;
    }

    @Override
    public int getTimestampIndex() {
        isDesignatedTimestampRead = true;
        return timestampIndex;
    }

    @Override
    public int getTimestampType() {
        return timestampType;
    }

    @Override
    public boolean isBatchEngine() {
        return isBatchEngine;
    }

    @Override
    public boolean isBatchExtendedFrame() {
        return isBatchExtendedFrame;
    }

    @Override
    public boolean isDefaultFrame() {
        if (isBatchExtendedFrame) {
            return false;
        }
        // default mode is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT
        // anything other than that is custom
        return framingMode == WindowExpression.FRAMING_RANGE
                && rowsLo == Long.MIN_VALUE
                && (rowsHi == 0 || rowsHi == Long.MAX_VALUE);
    }

    @Override
    public boolean isDesignatedTimestampRead() {
        return isDesignatedTimestampRead;
    }

    @Override
    public boolean isPartitioned() {
        return isPartitioned;
    }

    @Override
    public boolean isEmpty() {
        return empty;
    }

    @Override
    public boolean isIgnoreNulls() {
        return ignoreNulls;
    }

    @Override
    public boolean isLiveView() {
        return liveView;
    }

    @Override
    public boolean isOrdered() {
        return ordered;
    }

    public boolean isOrderedByDesignatedTimestamp() {
        isDesignatedTimestampRead = true;
        isTimestampOrderRead = true;
        return orderByDirection == RecordCursorFactory.SCAN_DIRECTION_FORWARD || orderByDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
    }

    @Override
    public boolean isTimestampOrderRead() {
        return isTimestampOrderRead;
    }

    public void of(
            boolean isPartitioned,
            VirtualRecord partitionByRecord,
            @Nullable RecordSink partitionBySink,
            @Transient @Nullable ColumnTypes partitionByKeyTypes,
            boolean ordered,
            int orderByDirection,
            int orderByPos,
            int framingMode,
            long rowsLo,
            char rowsLoUint,
            int rowsLoExprPos,
            int rowsLoKindPos,
            long rowsHi,
            char rowsHiUint,
            int rowsHiExprPos,
            int rowsHiKindPos,
            int exclusionKind,
            int exclusionKindPos,
            int timestampIndex,
            int timestampType,
            boolean ignoreNulls,
            int nullsDescPos
    ) throws SqlException {
        // Both bounds convert before any field is written: the caller clears the context after
        // the function it configures, not after a configuration that failed, so a rejected
        // bound must leave the context as it found it rather than half-configured.
        //
        // The reject reports at the bound EXPRESSION's position, not the frame kind's: the
        // width is what does not fit, and the kind position sits on the PRECEDING / FOLLOWING
        // keyword the parser consumed after it. The kind position stays the one validate()
        // reports at, since those messages are about the kind.
        final long convertedRowsLo = !isBatchExtendedFrame && rowsLoUint != 0 && ColumnType.isTimestamp(timestampType)
                ? toTimestampUnits(timestampType, rowsLo, rowsLoUint, rowsLoExprPos, "start")
                : rowsLo;
        final long convertedRowsHi = !isBatchExtendedFrame && rowsHiUint != 0 && ColumnType.isTimestamp(timestampType)
                ? toTimestampUnits(timestampType, rowsHi, rowsHiUint, rowsHiExprPos, "end")
                : rowsHi;
        if (!isBatchExtendedFrame && !liveView && FollowingRowsFrame.isFollowingRows(framingMode, rowsLo, rowsHi, exclusionKind)) {
            if (rowsLo != Long.MIN_VALUE) {
                checkFollowingRowsBound(rowsLo, rowsLoExprPos, "start");
            }
            checkFollowingRowsBound(rowsHi, rowsHiExprPos, "end");
        }
        this.empty = false;
        this.isPartitioned = isPartitioned;
        this.partitionByRecord = partitionByRecord;
        this.partitionBySink = partitionBySink;
        this.partitionByKeyTypes = partitionByKeyTypes;
        this.ordered = ordered;
        this.orderByDirection = orderByDirection;
        this.orderByPos = orderByPos;
        this.framingMode = framingMode;
        this.rowsLo = convertedRowsLo;
        this.rowsLoExprPos = rowsLoExprPos;
        this.rowsLoKindPos = rowsLoKindPos;
        this.rowsHi = convertedRowsHi;
        this.rowsHiExprPos = rowsHiExprPos;
        this.rowsHiKindPos = rowsHiKindPos;
        this.exclusionKind = exclusionKind;
        this.exclusionKindPos = exclusionKindPos;
        this.timestampIndex = timestampIndex;
        this.timestampType = timestampType;
        this.ignoreNulls = ignoreNulls;
        this.isDesignatedTimestampRead = false;
        this.isTimestampOrderRead = false;
        this.nullsDescPos = nullsDescPos;
        this.timestampType = timestampType;
    }

    @Override
    public void restoreFrame() {
        isPartitioned = savedIsPartitioned;
        partitionByRecord = savedPartitionByRecord;
        partitionBySink = savedPartitionBySink;
        framingMode = savedFramingMode;
        exclusionKind = savedExclusionKind;
        rowsLo = savedRowsLo;
        rowsHi = savedRowsHi;
        isBatchEngine = savedIsBatchEngine;
        isBatchExtendedFrame = savedIsBatchExtendedFrame;
        isDesignatedTimestampRead = savedIsDesignatedTimestampRead;
        isTimestampOrderRead = savedIsTimestampOrderRead;
        savedPartitionByRecord = null;
        savedPartitionBySink = null;
    }

    @Override
    public void setBatchEngine(boolean isBatchEngine) {
        this.isBatchEngine = isBatchEngine;
    }

    @Override
    public void setBatchExtendedFrame(boolean isBatchExtendedFrame) {
        this.isBatchExtendedFrame = isBatchExtendedFrame;
    }

    public void setLiveView(boolean liveView) {
        this.liveView = liveView;
    }

    @Override
    public void shiftFrame(long rowsLo) {
        assert framingMode == WindowExpression.FRAMING_ROWS && exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS;
        savedIsPartitioned = isPartitioned;
        savedPartitionByRecord = partitionByRecord;
        savedPartitionBySink = partitionBySink;
        savedFramingMode = framingMode;
        savedExclusionKind = exclusionKind;
        savedRowsLo = this.rowsLo;
        savedRowsHi = rowsHi;
        savedIsBatchEngine = isBatchEngine;
        savedIsBatchExtendedFrame = isBatchExtendedFrame;
        savedIsDesignatedTimestampRead = isDesignatedTimestampRead;
        savedIsTimestampOrderRead = isTimestampOrderRead;
        isPartitioned = false;
        partitionByRecord = null;
        partitionBySink = null;
        this.rowsLo = rowsLo;
        rowsHi = 0;
    }

    @Override
    public void validate(int position, boolean supportTNullsDesc) throws SqlException {
        if (isEmpty()) {
            throw SqlException.emptyWindowContext(position);
        }

        if (getNullsDescPos() > 0 && !supportTNullsDesc) {
            throw SqlException.$(getNullsDescPos(), "RESPECT/IGNORE NULLS is not supported for current window function");
        }

        if (!isDefaultFrame()) {
            if (rowsLo > 0) {
                throw SqlException.$(getRowsLoKindPos(), "frame start supports UNBOUNDED PRECEDING, _number_ PRECEDING and CURRENT ROW only");
            }
            if (rowsHi > 0) {
                if (rowsHi != Long.MAX_VALUE) {
                    throw unsupportedFrameEnd(getRowsHiKindPos());
                } else if (rowsLo != Long.MIN_VALUE) {
                    throw SqlException.$(getRowsHiKindPos(), "frame end supports UNBOUNDED FOLLOWING only when frame start is UNBOUNDED PRECEDING");
                }
            }
        }

        int exclusionKind = getExclusionKind();
        int exclusionKindPos = getExclusionKindPos();
        if (exclusionKind != WindowExpression.EXCLUDE_NO_OTHERS
                && exclusionKind != WindowExpression.EXCLUDE_CURRENT_ROW) {
            throw SqlException.$(exclusionKindPos, "only EXCLUDE NO OTHERS and EXCLUDE CURRENT ROW exclusion modes are supported");
        }

        if (exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW) {
            // assumes frame doesn't use 'following'
            if (rowsHi == Long.MAX_VALUE) {
                throw SqlException.$(exclusionKindPos, "EXCLUDE CURRENT ROW not supported with UNBOUNDED FOLLOWING frame boundary");
            }
        }

        if (getFramingMode() == WindowExpression.FRAMING_GROUPS) {
            throw SqlException.$(position, "function not implemented for given window parameters");
        }
    }
}
