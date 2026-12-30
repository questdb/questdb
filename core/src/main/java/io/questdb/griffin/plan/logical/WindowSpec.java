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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

/**
 * Bound keys and normalized frame parameters; no parser nodes or executable state.
 */
public final class WindowSpec implements PlanFactSource {
    // Explicit bound kinds matching NativeWindow.BOUND_* constants.
    public static final byte BOUND_CURRENT_ROW = 2;
    public static final byte BOUND_FOLLOWING = 3;
    public static final byte BOUND_PRECEDING = 1;
    public static final byte BOUND_UNBOUNDED_FOLLOWING = 4;
    public static final byte BOUND_UNBOUNDED_PRECEDING = 0;
    public static final ObjectFactory<WindowSpec> FACTORY = WindowSpec::new;
    private final IntList orderByColumnIds = new IntList(0);
    private final ObjList<SortDirection> orderByDirections = new ObjList<>(0);
    private final ObjList<CharSequence> orderByNames = new ObjList<>(0);
    private final ObjList<NullPlacement> orderByNullPlacements = new ObjList<>(0);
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
    private byte hiBoundKind = BOUND_CURRENT_ROW;
    private boolean isEncoded;
    private boolean isIgnoreNulls;
    private boolean isPeerRange;
    private boolean isSubsampleKeepFlag;
    private byte loBoundKind = BOUND_UNBOUNDED_PRECEDING;
    private int nullsDescPos;
    private OrderSource orderSource;
    private String orderSignature;
    private String partitionSignature;
    private long rangeHiL0;
    private long rangeHiL1;
    private long rangeHiL2;
    private long rangeHiL3;
    private long rangeLoL0;
    private long rangeLoL1;
    private long rangeLoL2;
    private long rangeLoL3;
    private int rangeOrderType = ColumnType.UNDEFINED;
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
        addOrderBy(columnId, direction, null, name, position);
    }

    /**
     * Appends an ORDER BY key with an optional explicit non-default NULL placement.
     */
    public void addOrderBy(
            int columnId,
            SortDirection direction,
            @Nullable NullPlacement nullPlacement,
            CharSequence name,
            int position
    ) {
        orderByColumnIds.add(columnId);
        orderByDirections.add(direction);
        orderByNullPlacements.add(nullPlacement);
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
        orderByNullPlacements.clear();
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
        hiBoundKind = BOUND_CURRENT_ROW;
        isEncoded = false;
        isIgnoreNulls = false;
        isPeerRange = false;
        isSubsampleKeepFlag = false;
        loBoundKind = BOUND_UNBOUNDED_PRECEDING;
        nullsDescPos = 0;
        orderSource = null;
        orderSignature = null;
        partitionSignature = null;
        rangeHiL0 = 0;
        rangeHiL1 = 0;
        rangeHiL2 = 0;
        rangeHiL3 = 0;
        rangeLoL0 = 0;
        rangeLoL1 = 0;
        rangeLoL2 = 0;
        rangeLoL3 = 0;
        rangeOrderType = ColumnType.UNDEFINED;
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

    public byte getHiBoundKind() {
        return hiBoundKind;
    }

    public byte getLoBoundKind() {
        return loBoundKind;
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

    public @Nullable NullPlacement getOrderByNullPlacement(int index) {
        return index < orderByNullPlacements.size() ? orderByNullPlacements.getQuick(index) : null;
    }

    public ObjList<NullPlacement> getOrderByNullPlacements() {
        return orderByNullPlacements;
    }

    public boolean hasNullPlacement() {
        for (int i = 0, n = orderByNullPlacements.size(); i < n; i++) {
            if (orderByNullPlacements.getQuick(i) != null) {
                return true;
            }
        }
        return false;
    }

    public boolean hasSameOrderNullPlacements(WindowSpec other) {
        final int n = orderByColumnIds.size();
        if (n != other.orderByColumnIds.size()) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (getOrderByNullPlacement(i) != other.getOrderByNullPlacement(i)) {
                return false;
            }
        }
        return true;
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
     * The last row of the frame over rows whose designated timestamp is of {@code timestampType}, see
     * {@link #getFrameLo}: {@link Long#MAX_VALUE} for UNBOUNDED FOLLOWING. A frame up to the current row that excludes
     * it ends one unit before: one row, or one timestamp tick, which excludes the rows of the current timestamp.
     */
    public long getFrameHi(int timestampType) {
        final long hi = inTimestampUnits(rowsHi, rowsHiExprTimeUnit, timestampType);
        return !isPeerRange && framingMode != WindowExpression.FRAMING_GROUPS
                && hiBoundKind != BOUND_FOLLOWING && hiBoundKind != BOUND_UNBOUNDED_FOLLOWING
                && hi == 0 && exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW ? -1 : hi;
    }

    /**
     * The first row of the frame over rows whose designated timestamp is of {@code timestampType}, as a distance from
     * the current row, below 0 before it: in rows, or for RANGE in the units of that timestamp, as the binder converted
     * the bound to validate it. {@link Long#MIN_VALUE} for UNBOUNDED PRECEDING.
     */
    public long getFrameLo(int timestampType) {
        return inTimestampUnits(rowsLo, rowsLoExprTimeUnit, timestampType);
    }

    /**
     * The PARTITION BY of the window as written, which a live-view checkpoint identity carries; null outside a live
     * view.
     */
    public String getPartitionSignature() {
        return partitionSignature;
    }

    public long getRangeHiL0() {
        return rangeHiL0;
    }

    public long getRangeHiL1() {
        return rangeHiL1;
    }

    public long getRangeHiL2() {
        return rangeHiL2;
    }

    public long getRangeHiL3() {
        return rangeHiL3;
    }

    public long getRangeLoL0() {
        return rangeLoL0;
    }

    public long getRangeLoL1() {
        return rangeLoL1;
    }

    public long getRangeLoL2() {
        return rangeLoL2;
    }

    public long getRangeLoL3() {
        return rangeLoL3;
    }

    public int getRangeOrderType() {
        return rangeOrderType;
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
     * Whether this window uses a frame shape supported exclusively by the Batch Query Engine
     * (GROUPS, FOLLOWING start or unbounded-following with bounded start, EXCLUDE GROUP/TIES,
     * EXCLUDE CURRENT ROW with FOLLOWING/UNBOUNDED FOLLOWING, or SQL:2011 peer-aware RANGE).
     */
    public boolean isBatchExtendedFrame() {
        if (framingMode == WindowExpression.FRAMING_GROUPS) {
            return true;
        }
        if (framingMode == WindowExpression.FRAMING_RANGE) {
            return isPeerRange;
        }
        if (exclusionKind == WindowExpression.EXCLUDE_GROUP || exclusionKind == WindowExpression.EXCLUDE_TIES) {
            return true;
        }
        if (loBoundKind == BOUND_FOLLOWING) {
            return true;
        }
        if (hiBoundKind == BOUND_UNBOUNDED_FOLLOWING) {
            return loBoundKind != BOUND_UNBOUNDED_PRECEDING || exclusionKind != WindowExpression.EXCLUDE_NO_OTHERS;
        }
        return hiBoundKind == BOUND_FOLLOWING && exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW;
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
     * True when the input of the window delivers the rows in this window's ORDER BY on the legacy engine too, see
     * {@link OrderSource#INPUT}.
     */
    public boolean isLegacyOrderDelivered() {
        PlanFacts.checkDecided(orderSource != null, "WindowSpec.orderSource");
        return orderSource == OrderSource.INPUT;
    }

    /**
     * True when the input of the window delivers the rows in this window's ORDER BY, so the window need not order
     * them; operator planning decides it, see {@link OrderSource}, before which a read fails under
     * {@link io.questdb.ParanoiaState#PLAN_PARANOIA_MODE}.
     */
    public boolean isOrderDelivered() {
        PlanFacts.checkDecided(orderSource != null, "WindowSpec.orderSource");
        return orderSource != OrderSource.WINDOW;
    }

    /**
     * True when the query order delivers the rows of each partition of the window in the window ORDER BY: the query
     * order starts with columns the window partitions by, in either direction, and goes on with the window ORDER BY.
     */
    public boolean isOrderedByQueryOrder(SortKeys queryOrder) {
        final int count = orderByColumnIds.size();
        if (count == 0 || hasNullPlacement()) {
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
        return exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS
                && loBoundKind == BOUND_UNBOUNDED_PRECEDING
                && (hiBoundKind == BOUND_UNBOUNDED_FOLLOWING
                || framingMode == WindowExpression.FRAMING_RANGE && !isPeerRange && hiBoundKind == BOUND_CURRENT_ROW);
    }

    public boolean isPeerRange() {
        return isPeerRange;
    }

    /**
     * Whether the other window has the frame of this one, and orders by as many columns in the same directions: what the
     * two windows compare apart from their columns and expressions.
     */
    public boolean isSameFrame(WindowSpec other) {
        return framingMode == other.framingMode
                && loBoundKind == other.loBoundKind && hiBoundKind == other.hiBoundKind
                && isPeerRange == other.isPeerRange && rangeOrderType == other.rangeOrderType
                && rowsLo == other.rowsLo && rowsHi == other.rowsHi
                && rangeLoL0 == other.rangeLoL0 && rangeLoL1 == other.rangeLoL1
                && rangeLoL2 == other.rangeLoL2 && rangeLoL3 == other.rangeLoL3
                && rangeHiL0 == other.rangeHiL0 && rangeHiL1 == other.rangeHiL1
                && rangeHiL2 == other.rangeHiL2 && rangeHiL3 == other.rangeHiL3
                && rowsLoExprTimeUnit == other.rowsLoExprTimeUnit && rowsHiExprTimeUnit == other.rowsHiExprTimeUnit
                && exclusionKind == other.exclusionKind && isIgnoreNulls == other.isIgnoreNulls
                && isSubsampleKeepFlag == other.isSubsampleKeepFlag
                && anchorKind == other.anchorKind && anchorDailyTimeUs == other.anchorDailyTimeUs
                && Chars.equalsNullable(anchorDailyTimeZone, other.anchorDailyTimeZone)
                && orderByDirections.equals(other.orderByDirections)
                && hasSameOrderNullPlacements(other);
    }

    public boolean isSubsampleKeepFlag() {
        return isSubsampleKeepFlag;
    }

    /**
     * Takes the frame of the spec, see {@link #ofFrame(WindowSpec)}, and its keys.
     */
    public WindowSpec of(WindowSpec spec) {
        ofFrame(spec);
        partitionBy.addAll(spec.partitionBy);
        orderByColumnIds.addAll(spec.orderByColumnIds);
        orderByDirections.addAll(spec.orderByDirections);
        orderByNullPlacements.addAll(spec.orderByNullPlacements);
        orderByNames.addAll(spec.orderByNames);
        orderByPositions.addAll(spec.orderByPositions);
        return this;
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
        final byte loKind = rowsLo == Long.MIN_VALUE ? BOUND_UNBOUNDED_PRECEDING
                : rowsLoKind == WindowExpression.PRECEDING ? BOUND_PRECEDING
                  : rowsLoKind == WindowExpression.FOLLOWING ? BOUND_FOLLOWING
                    : BOUND_CURRENT_ROW;
        final byte hiKind = rowsHi == Long.MAX_VALUE ? BOUND_UNBOUNDED_FOLLOWING
                : rowsHiKind == WindowExpression.PRECEDING ? BOUND_PRECEDING
                  : rowsHiKind == WindowExpression.FOLLOWING ? BOUND_FOLLOWING
                    : BOUND_CURRENT_ROW;
        return ofFrame(
                windowName,
                framingMode,
                rowsLo, loKind, rowsLoKind, rowsLoKindPos, rowsLoExprPos, rowsLoExprTimeUnit,
                rowsHi, hiKind, rowsHiKind, rowsHiKindPos, rowsHiExprPos, rowsHiExprTimeUnit,
                exclusionKind, exclusionKindPos,
                isIgnoreNulls, nullsDescPos, isSubsampleKeepFlag
        );
    }

    public WindowSpec ofFrame(
            CharSequence windowName,
            int framingMode,
            long rowsLo,
            byte loBoundKind,
            int rowsLoKind,
            int rowsLoKindPos,
            int rowsLoExprPos,
            char rowsLoExprTimeUnit,
            long rowsHi,
            byte hiBoundKind,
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
        this.hiBoundKind = hiBoundKind;
        this.isIgnoreNulls = isIgnoreNulls;
        this.isPeerRange = false;
        this.isSubsampleKeepFlag = isSubsampleKeepFlag;
        this.loBoundKind = loBoundKind;
        this.nullsDescPos = nullsDescPos;
        this.rangeHiL0 = 0;
        this.rangeHiL1 = 0;
        this.rangeHiL2 = 0;
        this.rangeHiL3 = 0;
        this.rangeLoL0 = 0;
        this.rangeLoL1 = 0;
        this.rangeLoL2 = 0;
        this.rangeLoL3 = 0;
        this.rangeOrderType = ColumnType.UNDEFINED;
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
        hiBoundKind = spec.hiBoundKind;
        isIgnoreNulls = spec.isIgnoreNulls;
        isPeerRange = spec.isPeerRange;
        isSubsampleKeepFlag = spec.isSubsampleKeepFlag;
        loBoundKind = spec.loBoundKind;
        nullsDescPos = spec.nullsDescPos;
        orderSignature = spec.orderSignature;
        partitionSignature = spec.partitionSignature;
        rangeHiL0 = spec.rangeHiL0;
        rangeHiL1 = spec.rangeHiL1;
        rangeHiL2 = spec.rangeHiL2;
        rangeHiL3 = spec.rangeHiL3;
        rangeLoL0 = spec.rangeLoL0;
        rangeLoL1 = spec.rangeLoL1;
        rangeLoL2 = spec.rangeLoL2;
        rangeLoL3 = spec.rangeLoL3;
        rangeOrderType = spec.rangeOrderType;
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
        hiBoundKind = BOUND_UNBOUNDED_FOLLOWING;
        isPeerRange = false;
        loBoundKind = BOUND_UNBOUNDED_PRECEDING;
        rangeHiL0 = 0;
        rangeHiL1 = 0;
        rangeHiL2 = 0;
        rangeHiL3 = 0;
        rangeLoL0 = 0;
        rangeLoL1 = 0;
        rangeLoL2 = 0;
        rangeLoL3 = 0;
        rangeOrderType = ColumnType.UNDEFINED;
        rowsHi = Long.MAX_VALUE;
        rowsHiKind = WindowExpression.FOLLOWING;
        rowsLo = Long.MIN_VALUE;
        rowsLoKind = WindowExpression.PRECEDING;
        return this;
    }

    public void setEncoded(boolean isEncoded) {
        this.isEncoded = isEncoded;
    }

    public void setLegacyRangeBounds(long rowsLo, byte loBoundKind, long rowsHi, byte hiBoundKind) {
        this.isPeerRange = false;
        this.rangeOrderType = ColumnType.UNDEFINED;
        this.rangeLoL0 = 0;
        this.rangeLoL1 = 0;
        this.rangeLoL2 = 0;
        this.rangeLoL3 = 0;
        this.rangeHiL0 = 0;
        this.rangeHiL1 = 0;
        this.rangeHiL2 = 0;
        this.rangeHiL3 = 0;
        this.rowsLo = rowsLo;
        this.loBoundKind = loBoundKind;
        this.rowsHi = rowsHi;
        this.hiBoundKind = hiBoundKind;
    }

    public void setOrderDelivered(boolean isOrderDelivered) {
        orderSource = isOrderDelivered ? OrderSource.INPUT : OrderSource.WINDOW;
    }

    public void setOrderSource(OrderSource orderSource) {
        this.orderSource = orderSource;
    }

    public void setPeerRange(
            byte loBoundKind,
            byte hiBoundKind,
            long rowsLo,
            long rowsHi,
            int rangeOrderType,
            long loL0,
            long loL1,
            long loL2,
            long loL3,
            long hiL0,
            long hiL1,
            long hiL2,
            long hiL3
    ) {
        this.isPeerRange = true;
        this.loBoundKind = loBoundKind;
        this.hiBoundKind = hiBoundKind;
        this.rowsLo = rowsLo;
        this.rowsHi = rowsHi;
        this.rangeOrderType = rangeOrderType;
        this.rangeLoL0 = loL0;
        this.rangeLoL1 = loL1;
        this.rangeLoL2 = loL2;
        this.rangeLoL3 = loL3;
        this.rangeHiL0 = hiL0;
        this.rangeHiL1 = hiL1;
        this.rangeHiL2 = hiL2;
        this.rangeHiL3 = hiL3;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        visitor.facts("orderByDirections", orderByDirections);
        visitor.facts("orderByNames", orderByNames);
        visitor.facts("orderByNullPlacements", orderByNullPlacements);
        visitor.facts("orderByPositions", orderByPositions);
        visitor.fact("anchorDailyTimeUs", anchorDailyTimeUs);
        visitor.fact("anchorDailyTimeZone", anchorDailyTimeZone);
        visitor.fact("anchorKind", anchorKind);
        visitor.fact("anchorPosition", anchorPosition);
        visitor.fact("checkpointWindowName", checkpointWindowName);
        visitor.fact("exclusionKind", exclusionKind);
        visitor.fact("exclusionKindPos", exclusionKindPos);
        visitor.fact("framingMode", framingMode);
        visitor.fact("hiBoundKind", hiBoundKind);
        visitor.fact("isEncoded", isEncoded);
        visitor.fact("isIgnoreNulls", isIgnoreNulls);
        visitor.fact("isPeerRange", isPeerRange);
        visitor.fact("isSubsampleKeepFlag", isSubsampleKeepFlag);
        visitor.fact("loBoundKind", loBoundKind);
        visitor.fact("nullsDescPos", nullsDescPos);
        visitor.fact("orderSignature", orderSignature);
        visitor.fact("orderSource", orderSource);
        visitor.fact("partitionSignature", partitionSignature);
        visitor.fact("rangeHiL0", rangeHiL0);
        visitor.fact("rangeHiL1", rangeHiL1);
        visitor.fact("rangeHiL2", rangeHiL2);
        visitor.fact("rangeHiL3", rangeHiL3);
        visitor.fact("rangeLoL0", rangeLoL0);
        visitor.fact("rangeLoL1", rangeLoL1);
        visitor.fact("rangeLoL2", rangeLoL2);
        visitor.fact("rangeLoL3", rangeLoL3);
        visitor.fact("rangeOrderType", rangeOrderType);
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

    private static long inTimestampUnits(long bound, char unit, int timestampType) {
        return unit != 0 && ColumnType.isTimestamp(timestampType) ? ColumnType.getTimestampDriver(timestampType).from(bound, unit) : bound;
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
         * The input of the window delivers the order on both engines.
         */
        INPUT,
        /**
         * The input of the window delivers the order on the batch engine alone.
         */
        BATCH_INPUT,
        /**
         * The window orders the rows itself.
         */
        WINDOW
    }
}
