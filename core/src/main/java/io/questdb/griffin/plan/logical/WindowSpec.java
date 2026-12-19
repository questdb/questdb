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

package io.questdb.griffin.plan.logical;

import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

/**
 * Bound keys and normalized frame parameters; no parser nodes or executable state.
 */
public final class WindowSpec implements PlanFactSource {
    public static final ObjectFactory<WindowSpec> FACTORY = WindowSpec::new;
    private final IntList orderByColumnIds = new IntList(0);
    private final ObjList<SortDirection> orderByDirections = new ObjList<>(0);
    private final ObjList<CharSequence> orderByNames = new ObjList<>(0);
    private final IntList orderByPositions = new IntList(0);
    private final ObjList<BoundExpression> partitionBy = new ObjList<>(0);
    private BoundExpression anchor;
    private long anchorDailyTimeUs;
    private CharSequence anchorDailyTimeZone;
    private byte anchorKind;
    private int anchorPosition;
    private String checkpointWindowName;
    private int exclusionKind;
    private int exclusionKindPos;
    private int framingMode;
    private boolean isEncoded;
    private boolean isIgnoreNulls;
    private boolean isSubsampleKeepFlag;
    private int nullsDescPos;
    private OrderSource orderSource;
    private String orderSignature;
    private String partitionSignature;
    private long rowsHi;
    private int rowsHiExprPos;
    private char rowsHiExprTimeUnit;
    private int rowsHiKind;
    private int rowsHiKindPos;
    private long rowsLo;
    private int rowsLoExprPos;
    private char rowsLoExprTimeUnit;
    private int rowsLoKind;
    private int rowsLoKindPos;
    private CharSequence windowName;

    /**
     * Appends an ORDER BY key: the input column it reads, or -1 for an expression that is not a column.
     */
    public void addOrderBy(int columnId, SortDirection direction, CharSequence name, int position) {
        orderByColumnIds.add(columnId);
        orderByDirections.add(direction);
        orderByNames.add(name);
        orderByPositions.add(position);
    }

    void ownNames() {
        OutputSchema.ownNames(orderByNames);
    }

    @Override
    public void clear() {
        orderByColumnIds.clear();
        orderByDirections.clear();
        orderByNames.clear();
        orderByPositions.clear();
        partitionBy.clear();
        anchor = null;
        anchorDailyTimeUs = 0;
        anchorDailyTimeZone = null;
        anchorKind = WindowExpression.ANCHOR_KIND_NONE;
        anchorPosition = 0;
        checkpointWindowName = null;
        exclusionKind = 0;
        exclusionKindPos = 0;
        framingMode = 0;
        isEncoded = false;
        isIgnoreNulls = false;
        isSubsampleKeepFlag = false;
        nullsDescPos = 0;
        orderSource = null;
        orderSignature = null;
        partitionSignature = null;
        rowsHi = 0;
        rowsHiExprPos = 0;
        rowsHiExprTimeUnit = 0;
        rowsHiKind = 0;
        rowsHiKindPos = 0;
        rowsLo = 0;
        rowsLoExprPos = 0;
        rowsLoExprTimeUnit = 0;
        rowsLoKind = 0;
        rowsLoKindPos = 0;
        windowName = null;
    }

    /**
     * The value of the live-view ANCHOR clause of the window, bound against the input of the window; null when the
     * window has none. An ANCHOR DAILY binds as the {@code timestamp_floor} call it stands for.
     */
    public BoundExpression getAnchor() {
        return anchor;
    }

    /**
     * The time of day, in microseconds, an ANCHOR DAILY window resets at.
     */
    public long getAnchorDailyTimeUs() {
        return anchorDailyTimeUs;
    }

    /**
     * The time zone an ANCHOR DAILY window follows; null for UTC.
     */
    public CharSequence getAnchorDailyTimeZone() {
        return anchorDailyTimeZone;
    }

    /**
     * How the ANCHOR clause of the window is spelled, one of the {@code WindowExpression.ANCHOR_KIND_*} constants.
     */
    public byte getAnchorKind() {
        return anchorKind;
    }

    /**
     * The position of the ANCHOR keyword.
     */
    public int getAnchorPosition() {
        return anchorPosition;
    }

    /**
     * The window name a live-view checkpoint identity carries: the lower-case name of the named window, empty for an
     * inline one; null outside a live view.
     */
    public String getCheckpointWindowName() {
        return checkpointWindowName;
    }

    public int getExclusionKind() {
        return exclusionKind;
    }

    public int getExclusionKindPos() {
        return exclusionKindPos;
    }

    public int getFramingMode() {
        return framingMode;
    }


    public int getNullsDescPos() {
        return nullsDescPos;
    }

    public IntList getOrderByColumnIds() {
        return orderByColumnIds;
    }

    public ObjList<SortDirection> getOrderByDirections() {
        return orderByDirections;
    }

    public ObjList<CharSequence> getOrderByNames() {
        return orderByNames;
    }

    public IntList getOrderByPositions() {
        return orderByPositions;
    }

    /**
     * The ORDER BY of the window as written, which a live-view checkpoint identity carries; null outside a live view.
     */
    public String getOrderSignature() {
        return orderSignature;
    }

    public ObjList<BoundExpression> getPartitionBy() {
        return partitionBy;
    }

    /**
     * The PARTITION BY of the window as written, which a live-view checkpoint identity carries; null outside a live
     * view.
     */
    public String getPartitionSignature() {
        return partitionSignature;
    }

    public long getRowsHi() {
        return rowsHi;
    }

    public int getRowsHiExprPos() {
        return rowsHiExprPos;
    }

    public char getRowsHiExprTimeUnit() {
        return rowsHiExprTimeUnit;
    }

    /**
     * How the frame end is spelled, one of {@code WindowExpression.PRECEDING}, {@code CURRENT} and {@code FOLLOWING}.
     */
    public int getRowsHiKind() {
        return rowsHiKind;
    }

    public int getRowsHiKindPos() {
        return rowsHiKindPos;
    }

    public long getRowsLo() {
        return rowsLo;
    }

    public int getRowsLoExprPos() {
        return rowsLoExprPos;
    }

    public char getRowsLoExprTimeUnit() {
        return rowsLoExprTimeUnit;
    }

    /**
     * How the frame start is spelled, one of {@code WindowExpression.PRECEDING}, {@code CURRENT} and
     * {@code FOLLOWING}.
     */
    public int getRowsLoKind() {
        return rowsLoKind;
    }

    public int getRowsLoKindPos() {
        return rowsLoKindPos;
    }

    /**
     * The name the WINDOW clause gives the named window the call reads, as that clause spells it; null for an inline
     * window.
     */
    public CharSequence getWindowName() {
        return windowName;
    }

    /**
     * Whether the frame runs from UNBOUNDED PRECEDING to the CURRENT ROW, the frame a live-view anchor resets.
     */
    public boolean isAnchorReset() {
        return rowsLoKind == WindowExpression.PRECEDING && rowsLo == Long.MIN_VALUE && rowsHiKind == WindowExpression.CURRENT;
    }

    /**
     * Whether a live-view ANCHOR clause owns the window.
     */
    public boolean isAnchored() {
        return anchorKind != WindowExpression.ANCHOR_KIND_NONE;
    }

    /**
     * Whether the window is a live view's: the binder records the identity of its functions' checkpoint state, see
     * {@link #ofCheckpointIdentity}, and its refresh, which reads the WAL-segment-local keys of the SYMBOL values each
     * commit adds, partitions it by the strings of SYMBOL keys.
     */
    public boolean isCheckpointed() {
        return checkpointWindowName != null;
    }

    /**
     * True when the cached window sorts the rows of this window by keys it encodes into bytes, see
     * {@link io.questdb.griffin.engine.orderby.SortKeyEncoder}, rather than by a compiled comparator: sorting by encoded
     * keys is enabled and every ORDER BY key has a type that encodes, as operator planning records with the window's
     * algorithm. False for a window the streaming factory evaluates, and for one with no ORDER BY or whose order its
     * input delivers, which sorts nothing.
     */
    public boolean isEncoded() {
        return isEncoded;
    }

    public boolean isIgnoreNulls() {
        return isIgnoreNulls;
    }

    /**
     * True when the input of the window delivers the rows in this window's ORDER BY, so the window need not order
     * them; operator planning decides it, see {@link OrderSource}, before which a read fails under
     * {@link io.questdb.ParanoiaState#PLAN_PARANOIA_MODE}.
     */
    public boolean isOrderDelivered() {
        PlanFacts.checkDecided(orderSource != null, "WindowSpec.orderSource");
        return orderSource == OrderSource.INPUT;
    }

    /**
     * True when the query order delivers the rows of each partition of the window in the window ORDER BY: the query
     * order starts with columns the window partitions by, in either direction, and goes on with the window ORDER BY.
     */
    public boolean isOrderedByQueryOrder(SortKeys queryOrder) {
        final int count = orderByColumnIds.size();
        if (count == 0) {
            return false;
        }
        for (int partitionKeyCount = 0, n = queryOrder.size() - count; partitionKeyCount <= n; partitionKeyCount++) {
            if (isQueryOrderAt(queryOrder, partitionKeyCount)) {
                return true;
            }
            if (!isPartitionColumn(queryOrder.getColumnIds().getQuick(partitionKeyCount))) {
                return false;
            }
        }
        return false;
    }

    /**
     * True when the frame holds the whole partition of a window with no ORDER BY, where every row of the partition is a
     * peer of the current row.
     */
    public boolean isPartitionFrame() {
        return rowsLo == Long.MIN_VALUE && (rowsHi == Long.MAX_VALUE || framingMode == WindowExpression.FRAMING_RANGE && rowsHi == 0);
    }

    public boolean isSubsampleKeepFlag() {
        return isSubsampleKeepFlag;
    }

    public void ofAnchor(
            BoundExpression anchor,
            byte anchorKind,
            int anchorPosition,
            long anchorDailyTimeUs,
            CharSequence anchorDailyTimeZone
    ) {
        this.anchor = anchor;
        this.anchorKind = anchorKind;
        this.anchorPosition = anchorPosition;
        this.anchorDailyTimeUs = anchorDailyTimeUs;
        this.anchorDailyTimeZone = anchorDailyTimeZone;
    }

    /**
     * Records the window part of the identity of the live-view checkpoint state of the call's function.
     */
    public void ofCheckpointIdentity(String checkpointWindowName, String partitionSignature, String orderSignature) {
        this.checkpointWindowName = checkpointWindowName;
        this.partitionSignature = partitionSignature;
        this.orderSignature = orderSignature;
    }

    public WindowSpec ofFrame(
            CharSequence windowName,
            int framingMode,
            long rowsLo,
            int rowsLoKind,
            int rowsLoKindPos,
            int rowsLoExprPos,
            char rowsLoExprTimeUnit,
            long rowsHi,
            int rowsHiKind,
            int rowsHiKindPos,
            int rowsHiExprPos,
            char rowsHiExprTimeUnit,
            int exclusionKind,
            int exclusionKindPos,
            boolean isIgnoreNulls,
            int nullsDescPos,
            boolean isSubsampleKeepFlag
    ) {
        this.exclusionKind = exclusionKind;
        this.exclusionKindPos = exclusionKindPos;
        this.framingMode = framingMode;
        this.isIgnoreNulls = isIgnoreNulls;
        this.isSubsampleKeepFlag = isSubsampleKeepFlag;
        this.nullsDescPos = nullsDescPos;
        this.rowsHi = rowsHi;
        this.rowsHiExprPos = rowsHiExprPos;
        this.rowsHiExprTimeUnit = rowsHiExprTimeUnit;
        this.rowsHiKind = rowsHiKind;
        this.rowsHiKindPos = rowsHiKindPos;
        this.rowsLo = rowsLo;
        this.rowsLoExprPos = rowsLoExprPos;
        this.rowsLoExprTimeUnit = rowsLoExprTimeUnit;
        this.rowsLoKind = rowsLoKind;
        this.rowsLoKindPos = rowsLoKindPos;
        this.windowName = windowName;
        return this;
    }

    /**
     * Takes the window name, frame, exclusion, null handling, anchor and checkpoint identity of the spec; the keys stay
     * empty.
     */
    public WindowSpec ofFrame(WindowSpec spec) {
        anchor = spec.anchor;
        anchorDailyTimeUs = spec.anchorDailyTimeUs;
        anchorDailyTimeZone = spec.anchorDailyTimeZone;
        anchorKind = spec.anchorKind;
        anchorPosition = spec.anchorPosition;
        checkpointWindowName = spec.checkpointWindowName;
        exclusionKind = spec.exclusionKind;
        exclusionKindPos = spec.exclusionKindPos;
        framingMode = spec.framingMode;
        isIgnoreNulls = spec.isIgnoreNulls;
        isSubsampleKeepFlag = spec.isSubsampleKeepFlag;
        nullsDescPos = spec.nullsDescPos;
        orderSignature = spec.orderSignature;
        partitionSignature = spec.partitionSignature;
        rowsHi = spec.rowsHi;
        rowsHiExprPos = spec.rowsHiExprPos;
        rowsHiExprTimeUnit = spec.rowsHiExprTimeUnit;
        rowsHiKind = spec.rowsHiKind;
        rowsHiKindPos = spec.rowsHiKindPos;
        rowsLo = spec.rowsLo;
        rowsLoExprPos = spec.rowsLoExprPos;
        rowsLoExprTimeUnit = spec.rowsLoExprTimeUnit;
        rowsLoKind = spec.rowsLoKind;
        rowsLoKindPos = spec.rowsLoKindPos;
        windowName = spec.windowName;
        return this;
    }

    /**
     * Takes the frame of a window with no frame clause: RANGE from the first row of the partition to the last.
     */
    public WindowSpec ofUnboundedFrame() {
        exclusionKind = WindowExpression.EXCLUDE_NO_OTHERS;
        framingMode = WindowExpression.FRAMING_RANGE;
        rowsHi = Long.MAX_VALUE;
        rowsHiKind = WindowExpression.FOLLOWING;
        rowsLo = Long.MIN_VALUE;
        rowsLoKind = WindowExpression.PRECEDING;
        return this;
    }

    public void setEncoded(boolean isEncoded) {
        this.isEncoded = isEncoded;
    }

    public void setOrderDelivered(boolean isOrderDelivered) {
        orderSource = isOrderDelivered ? OrderSource.INPUT : OrderSource.WINDOW;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        visitor.facts("orderByDirections", orderByDirections);
        visitor.facts("orderByNames", orderByNames);
        visitor.facts("orderByPositions", orderByPositions);
        visitor.fact("anchorDailyTimeUs", anchorDailyTimeUs);
        visitor.fact("anchorDailyTimeZone", anchorDailyTimeZone);
        visitor.fact("anchorKind", anchorKind);
        visitor.fact("anchorPosition", anchorPosition);
        visitor.fact("checkpointWindowName", checkpointWindowName);
        visitor.fact("exclusionKind", exclusionKind);
        visitor.fact("exclusionKindPos", exclusionKindPos);
        visitor.fact("framingMode", framingMode);
        visitor.fact("isEncoded", isEncoded);
        visitor.fact("isIgnoreNulls", isIgnoreNulls);
        visitor.fact("isSubsampleKeepFlag", isSubsampleKeepFlag);
        visitor.fact("nullsDescPos", nullsDescPos);
        visitor.fact("orderSignature", orderSignature);
        visitor.fact("orderSource", orderSource);
        visitor.fact("partitionSignature", partitionSignature);
        visitor.fact("rowsHi", rowsHi);
        visitor.fact("rowsHiExprPos", rowsHiExprPos);
        visitor.fact("rowsHiExprTimeUnit", rowsHiExprTimeUnit);
        visitor.fact("rowsHiKind", rowsHiKind);
        visitor.fact("rowsHiKindPos", rowsHiKindPos);
        visitor.fact("rowsLo", rowsLo);
        visitor.fact("rowsLoExprPos", rowsLoExprPos);
        visitor.fact("rowsLoExprTimeUnit", rowsLoExprTimeUnit);
        visitor.fact("rowsLoKind", rowsLoKind);
        visitor.fact("rowsLoKindPos", rowsLoKindPos);
        visitor.fact("windowName", windowName);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(partitionBy, visitor);
        PlanReads.columnIds(orderByColumnIds, orderByPositions, visitor);
        anchor = PlanReads.expression(anchor, visitor);
    }

    private boolean isPartitionColumn(int columnId) {
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (partitionBy.getQuick(i) instanceof ColumnExpression column && column.getColumnId() == columnId
                    && column.isDirectReference() && !column.isCast()) {
                return true;
            }
        }
        return false;
    }

    private boolean isQueryOrderAt(SortKeys queryOrder, int offset) {
        for (int i = 0, n = orderByColumnIds.size(); i < n; i++) {
            if (orderByColumnIds.getQuick(i) != queryOrder.getColumnIds().getQuick(offset + i)
                    || orderByDirections.getQuick(i) != queryOrder.getDirections().getQuick(offset + i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * What orders the rows a window function reads by the window's ORDER BY, which operator planning decides; null
     * until it has.
     */
    public enum OrderSource {
        /**
         * The input of the window delivers the order.
         */
        INPUT,
        /**
         * The window orders the rows itself.
         */
        WINDOW
    }
}
