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

package io.questdb.griffin.model;

import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.ObjectPool;

public final class WindowExpression extends QueryColumn {
    // Live-view ANCHOR clause kinds. NONE means no ANCHOR was specified — the
    // default for any non-live-view query and also the live-view default unless the
    // user wrote ANCHOR EXPRESSION or ANCHOR DAILY.
    public static final byte ANCHOR_KIND_DAILY = 2;
    public static final byte ANCHOR_KIND_EXPRESSION = 1;
    public static final byte ANCHOR_KIND_NONE = 0;
    public static final int CURRENT = 3;
    public static final int EXCLUDE_CURRENT_ROW = 1;
    public static final int EXCLUDE_GROUP = 2;
    public static final int EXCLUDE_NO_OTHERS = 4;
    public static final int EXCLUDE_TIES = 3;
    public final static ObjectFactory<WindowExpression> FACTORY = WindowExpression::new;
    public static final int FOLLOWING = 2;
    public static final int FRAMING_RANGE = 1; // 1
    public static final int FRAMING_ROWS = FRAMING_RANGE + 1; // 2
    public static final int FRAMING_GROUPS = FRAMING_ROWS + 1; // 3
    public static final int PRECEDING = 1;
    public static final char TIME_UNIT_DAY = 'd';
    public static final char TIME_UNIT_HOUR = 'h';
    public static final char TIME_UNIT_MICROSECOND = 'u';
    public static final char TIME_UNIT_MILLISECOND = 'T';
    public static final char TIME_UNIT_MINUTE = 'm';
    public static final char TIME_UNIT_NANOSECOND = 'n';
    public static final char TIME_UNIT_SECOND = 's';
    private final ObjList<ExpressionNode> orderBy = new ObjList<>(0);
    private final IntList orderByDirection = new IntList(0);
    private final IntList orderByNullsPos = new IntList(0);
    private final ObjList<ExpressionNode> partitionBy = new ObjList<>(0);
    // ANCHOR clause state. Set only for live-view WINDOW specs; null/zero
    // for everything else.
    private ExpressionNode anchorExpression;
    private byte anchorKind = ANCHOR_KIND_NONE;
    private int anchorPosition;
    // ANCHOR DAILY '<HH:MM>' [tz], whose anchorExpression is the call the parser builds for it
    private long anchorDailyTimeUs;
    private CharSequence anchorDailyTimeZone;
    private int anchorDailyTimeZonePosition;
    // For window inheritance: WINDOW w2 AS (w1 ROWS ...) — stores the base window name
    private CharSequence baseWindowName;
    private int baseWindowNamePosition;
    private int exclusionKind = EXCLUDE_NO_OTHERS;
    private int exclusionKindPos;
    private int frameModePos;
    private int framingMode = FRAMING_RANGE; // default mode is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT
    private boolean ignoreNulls = false;
    private int nullsDescPos = 0;
    // Binding clones this recipe before every validation/parse.
    private ExpressionNode pendingSubsample;
    private boolean hasSubsampleSourceTimestamp;
    private int subsamplePosition;
    private long rowsHi = Long.MAX_VALUE;
    private ExpressionNode rowsHiExpr;
    private int rowsHiExprPos;
    private char rowsHiExprTimeUnit;
    private int rowsHiKind = CURRENT;
    private int rowsHiKindPos = 0;
    private long rowsLo = Long.MIN_VALUE;
    private ExpressionNode rowsLoExpr;
    private int rowsLoExprPos;
    private char rowsLoExprTimeUnit;
    private int rowsLoKind = PRECEDING;
    private int rowsLoKindPos = 0;
    // Set ONLY by SampleByBinder#bindSubsample on the internal __keep_subsample keep-flag column.
    // Marks this window column as the desugared SUBSAMPLE keep flag, which the outer projection above
    // the WHERE filter is guaranteed to drop (its boolean never surfaces in output). The keep-flag
    // filter fusion in code generation fuses ONLY a function carrying this marker; a hand-written
    // window query that projects a row-selecting keep boolean must NOT fuse, because the fused cursor
    // skips writing the boolean and a projected copy would read false for every kept row.
    private boolean subsampleKeepFlag = false;
    // For OVER window_name syntax - stores the referenced window name
    private CharSequence windowName;
    private int windowNamePosition;
    // The name the WINDOW clause gives the window OVER window_name resolves to, which the binder keeps
    // after it expands the reference and clears windowName.
    private CharSequence resolvedWindowName;

    private WindowExpression() {
    }

    /**
     * SQL keyword for a {@code TIME_UNIT_*} code, so a message can name the unit the
     * user wrote instead of the internal char ({@code 'T'} for milliseconds,
     * {@code 'u'} for microseconds). Callers that render a frame bound prefix it with
     * a space themselves. A unit code of 0 means the bound carries no unit at all,
     * which has no keyword; callers must not reach here with it.
     */
    public static CharSequence timeUnitName(char timeUnit) {
        return switch (timeUnit) {
            case TIME_UNIT_NANOSECOND -> "nanosecond";
            case TIME_UNIT_MICROSECOND -> "microsecond";
            case TIME_UNIT_MILLISECOND -> "millisecond";
            case TIME_UNIT_SECOND -> "second";
            case TIME_UNIT_MINUTE -> "minute";
            case TIME_UNIT_HOUR -> "hour";
            case TIME_UNIT_DAY -> "day";
            default -> "[unknown unit]";
        };
    }

    public void addOrderBy(ExpressionNode node, int direction) {
        addOrderBy(node, direction, 0);
    }

    public void addOrderBy(ExpressionNode node, int direction, int nullsPos) {
        orderBy.add(node);
        orderByDirection.add(direction);
        orderByNullsPos.add(nullsPos);
    }

    @Override
    public void clear() {
        super.clear();
        anchorKind = ANCHOR_KIND_NONE;
        anchorExpression = null;
        anchorPosition = 0;
        anchorDailyTimeUs = 0;
        anchorDailyTimeZone = null;
        anchorDailyTimeZonePosition = 0;
        baseWindowName = null;
        baseWindowNamePosition = 0;
        partitionBy.clear();
        orderBy.clear();
        orderByDirection.clear();
        orderByNullsPos.clear();
        rowsLoExpr = null;
        rowsLoExprPos = 0;
        rowsLoExprTimeUnit = 0;
        rowsHiExpr = null;
        rowsHiExprPos = 0;
        rowsHiExprTimeUnit = 0;
        rowsLoKind = PRECEDING;
        rowsLoKindPos = 0;
        rowsHiKind = CURRENT;
        rowsHiKindPos = 0;
        framingMode = FRAMING_RANGE;
        frameModePos = 0;
        rowsLo = Long.MIN_VALUE;
        rowsHi = Long.MAX_VALUE;
        exclusionKind = EXCLUDE_NO_OTHERS;
        exclusionKindPos = 0;
        ignoreNulls = false;
        nullsDescPos = 0;
        subsampleKeepFlag = false;
        pendingSubsample = null;
        hasSubsampleSourceTimestamp = false;
        subsamplePosition = 0;
        windowName = null;
        windowNamePosition = 0;
        resolvedWindowName = null;
    }

    /**
     * Takes the ANCHOR clause of the window, sharing its expression.
     */
    public void copyAnchorFrom(WindowExpression source) {
        anchorKind = source.anchorKind;
        anchorExpression = source.anchorExpression;
        anchorPosition = source.anchorPosition;
        anchorDailyTimeUs = source.anchorDailyTimeUs;
        anchorDailyTimeZone = source.anchorDailyTimeZone;
        anchorDailyTimeZonePosition = source.anchorDailyTimeZonePosition;
    }

    /**
     * Copies the window specification (partition by, order by, frame) from another WindowExpression.
     * Used when resolving named window references in the optimizer.
     * <p>
     * ExpressionNode references in partition-by, order-by, and frame bound lists are deep-cloned
     * so that each referencing window function gets independent copies. This prevents mutation
     * from one window function's literal rewriting pass (e.g., recursiveReplace) from corrupting
     * another function that references the same named window.
     *
     * @param source the named window definition to copy from
     * @param pool   the expression node pool used for deep-cloning
     */
    public void copySpecFrom(WindowExpression source, ObjectPool<ExpressionNode> pool) {
        this.partitionBy.clear();
        for (int i = 0, n = source.partitionBy.size(); i < n; i++) {
            this.partitionBy.add(ExpressionNode.deepClone(pool, source.partitionBy.getQuick(i)));
        }

        this.orderBy.clear();
        for (int i = 0, n = source.orderBy.size(); i < n; i++) {
            this.orderBy.add(ExpressionNode.deepClone(pool, source.orderBy.getQuick(i)));
        }
        this.orderByDirection.clear();
        this.orderByDirection.addAll(source.orderByDirection);
        this.orderByNullsPos.clear();
        this.orderByNullsPos.addAll(source.orderByNullsPos);

        this.framingMode = source.framingMode;
        this.frameModePos = source.frameModePos;
        this.rowsLo = source.rowsLo;
        this.rowsLoExpr = ExpressionNode.deepClone(pool, source.rowsLoExpr);
        this.rowsLoExprPos = source.rowsLoExprPos;
        this.rowsLoExprTimeUnit = source.rowsLoExprTimeUnit;
        this.rowsLoKind = source.rowsLoKind;
        this.rowsLoKindPos = source.rowsLoKindPos;
        this.rowsHi = source.rowsHi;
        this.rowsHiExpr = ExpressionNode.deepClone(pool, source.rowsHiExpr);
        this.rowsHiExprPos = source.rowsHiExprPos;
        this.rowsHiExprTimeUnit = source.rowsHiExprTimeUnit;
        this.rowsHiKind = source.rowsHiKind;
        this.rowsHiKindPos = source.rowsHiKindPos;

        this.exclusionKind = source.exclusionKind;
        this.exclusionKindPos = source.exclusionKindPos;

        // ignoreNulls and nullsDescPos are NOT copied - they are function-specific

        this.windowName = null;
        this.windowNamePosition = 0;
    }

    public WindowExpression deepClone(
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<ExpressionNode> expressionNodePool
    ) {
        final WindowExpression dst = copySpec(windowExpressionPool, expressionNodePool, ExpressionNode.deepClone(expressionNodePool, getAst()));
        if (dst.getAst() != null) {
            dst.getAst().windowExpression = dst;
        }
        return dst;
    }

    /**
     * A copy of the window with its own specification over the same window call.
     */
    public WindowExpression deepCloneSpec(
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<ExpressionNode> expressionNodePool
    ) {
        return copySpec(windowExpressionPool, expressionNodePool, getAst());
    }

    public long getAnchorDailyTimeUs() {
        return anchorDailyTimeUs;
    }

    public CharSequence getAnchorDailyTimeZone() {
        return anchorDailyTimeZone;
    }

    public int getAnchorDailyTimeZonePosition() {
        return anchorDailyTimeZonePosition;
    }

    public ExpressionNode getAnchorExpression() {
        return anchorExpression;
    }

    public byte getAnchorKind() {
        return anchorKind;
    }

    public int getAnchorPosition() {
        return anchorPosition;
    }

    public CharSequence getBaseWindowName() {
        return baseWindowName;
    }

    public int getBaseWindowNamePosition() {
        return baseWindowNamePosition;
    }

    public int getExclusionKind() {
        return exclusionKind;
    }

    public int getExclusionKindPos() {
        return exclusionKindPos;
    }

    public int getFrameModePos() {
        return frameModePos;
    }

    public int getFramingMode() {
        return framingMode;
    }

    public int getNullsDescPos() {
        return nullsDescPos;
    }

    public ObjList<ExpressionNode> getOrderBy() {
        return orderBy;
    }

    public IntList getOrderByDirection() {
        return orderByDirection;
    }

    public IntList getOrderByNullsPos() {
        return orderByNullsPos;
    }

    public ObjList<ExpressionNode> getPartitionBy() {
        return partitionBy;
    }

    public long getRowsHi() {
        return rowsHi;
    }

    public ExpressionNode getPendingSubsample() {
        return pendingSubsample;
    }

    public int getSubsamplePosition() {
        return subsamplePosition;
    }

    public boolean hasSubsampleSourceTimestamp() {
        return hasSubsampleSourceTimestamp;
    }

    public ExpressionNode getRowsHiExpr() {
        return rowsHiExpr;
    }

    public int getRowsHiExprPos() {
        return rowsHiExprPos;
    }

    public char getRowsHiExprTimeUnit() {
        return rowsHiExprTimeUnit;
    }

    public int getRowsHiKind() {
        return rowsHiKind;
    }

    public int getRowsHiKindPos() {
        return rowsHiKindPos;
    }

    public long getRowsLo() {
        return rowsLo;
    }

    public CharSequence getResolvedWindowName() {
        return resolvedWindowName;
    }

    public ExpressionNode getRowsLoExpr() {
        return rowsLoExpr;
    }

    public int getRowsLoExprPos() {
        return rowsLoExprPos;
    }

    public char getRowsLoExprTimeUnit() {
        return rowsLoExprTimeUnit;
    }

    public int getRowsLoKind() {
        return rowsLoKind;
    }

    public int getRowsLoKindPos() {
        return rowsLoKindPos;
    }

    public CharSequence getWindowName() {
        return windowName;
    }

    public int getWindowNamePosition() {
        return windowNamePosition;
    }

    public boolean hasBaseWindow() {
        return baseWindowName != null;
    }

    public boolean hasOffset() {
        return ((rowsLoKind == PRECEDING || rowsLoKind == FOLLOWING) && rowsLoExpr != null)
                || ((rowsHiKind == PRECEDING || rowsHiKind == FOLLOWING) && rowsHiExpr != null);
    }

    public boolean isIgnoreNulls() {
        return ignoreNulls;
    }

    public boolean isNamedWindowReference() {
        return windowName != null;
    }

    public boolean isNonDefaultFrame() {
        // default mode is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS
        // anything other than that is custom
        return framingMode != FRAMING_RANGE
                || rowsLoKind != PRECEDING
                || rowsHiKind != CURRENT
                || rowsHiExpr != null
                || rowsLoExpr != null
                || exclusionKind != EXCLUDE_NO_OTHERS;
    }

    /**
     * @return {@code true} iff this window column is the internal {@code __keep_subsample} keep flag
     * created by {@code SampleByBinder#bindSubsample}. Only such columns may be
     * fused by the keep-flag filter fusion in code generation.
     */
    public boolean isSubsampleKeepFlag() {
        return subsampleKeepFlag;
    }

    @Override
    public boolean isWindowExpression() {
        return true;
    }

    @Override
    public WindowExpression of(CharSequence alias, ExpressionNode ast) {
        return (WindowExpression) super.of(alias, ast);
    }

    /**
     * Replaces the value of the ANCHOR clause, of either kind.
     */
    public void replaceAnchorExpression(ExpressionNode expression) {
        this.anchorExpression = expression;
    }

    /**
     * Sets an ANCHOR DAILY clause, whose value is {@code expression}, the call the clause stands for.
     */
    public void setAnchorDaily(ExpressionNode expression, long timeUs, CharSequence timeZone, int timeZonePosition, int position) {
        this.anchorKind = ANCHOR_KIND_DAILY;
        this.anchorExpression = expression;
        this.anchorDailyTimeUs = timeUs;
        this.anchorDailyTimeZone = timeZone;
        this.anchorDailyTimeZonePosition = timeZonePosition;
        this.anchorPosition = position;
    }

    public void setAnchorExpression(ExpressionNode expression, int position) {
        this.anchorKind = ANCHOR_KIND_EXPRESSION;
        this.anchorExpression = expression;
        this.anchorPosition = position;
    }

    public void setBaseWindowName(CharSequence baseWindowName, int baseWindowNamePosition) {
        this.baseWindowName = baseWindowName;
        this.baseWindowNamePosition = baseWindowNamePosition;
    }

    public void setExclusionKind(int exclusionKind, int exclusionKindPos) {
        this.exclusionKind = exclusionKind;
        this.exclusionKindPos = exclusionKindPos;
    }

    public void setFrameModePos(int frameModePos) {
        this.frameModePos = frameModePos;
    }

    public void setFramingMode(int framingMode) {
        this.framingMode = framingMode;
    }

    public void setIgnoreNulls(boolean ignoreNulls) {
        this.ignoreNulls = ignoreNulls;
    }

    public void setNullsDescPos(int nullsDescPos) {
        this.nullsDescPos = nullsDescPos;
    }

    /**
     * Marks this window column as the internal {@code __keep_subsample} keep flag. Called ONLY by
     * {@code SampleByBinder#bindSubsample}; see {@link #isSubsampleKeepFlag()}.
     */
    public void setSubsampleKeepFlag(boolean subsampleKeepFlag) {
        this.subsampleKeepFlag = subsampleKeepFlag;
    }

    public void setPendingSubsample(ExpressionNode pendingSubsample, int position, boolean hasSourceTimestamp) {
        this.pendingSubsample = pendingSubsample;
        this.subsamplePosition = position;
        this.hasSubsampleSourceTimestamp = hasSourceTimestamp;
    }

    public void setRowsHi(long rowsHi) {
        this.rowsHi = rowsHi;
    }

    public void setRowsHiExpr(ExpressionNode rowsHiExpr, int rowsHiExprPos) {
        this.rowsHiExpr = rowsHiExpr;
        this.rowsHiExprPos = rowsHiExprPos;
    }

    public void setRowsHiExprTimeUnit(char rowsHiExprTimeUnit) {
        this.rowsHiExprTimeUnit = rowsHiExprTimeUnit;
    }

    public void setRowsHiKind(int rowsHiKind, int rowsHiKindPos) {
        this.rowsHiKind = rowsHiKind;
        this.rowsHiKindPos = rowsHiKindPos;
    }

    public void setRowsLo(long rowsLo) {
        this.rowsLo = rowsLo;
    }

    public void setRowsLoExpr(ExpressionNode rowsLoExpr, int rowsLoExprPos) {
        this.rowsLoExpr = rowsLoExpr;
        this.rowsLoExprPos = rowsLoExprPos;
    }

    public void setRowsLoExprTimeUnit(char rowsLoExprTimeUnit) {
        this.rowsLoExprTimeUnit = rowsLoExprTimeUnit;
    }

    public void setRowsLoKind(int rowsLoKind, int rowsLoKindPos) {
        this.rowsLoKind = rowsLoKind;
        this.rowsLoKindPos = rowsLoKindPos;
    }

    public void setResolvedWindowName(CharSequence resolvedWindowName) {
        this.resolvedWindowName = resolvedWindowName;
    }

    public void setWindowName(CharSequence windowName, int windowNamePosition) {
        this.windowName = windowName;
        this.windowNamePosition = windowNamePosition;
    }

    /**
     * Copies this window for one read of a declared variable whose value holds it, see
     * {@link ExpressionNode#deepCloneSharingQueries}. {@code ast} is the read's clone of the function
     * call this window belongs to. The copy clones the window's expressions the same way, so it
     * shares their sub-query nodes, and copies every other field as it stands.
     */
    WindowExpression deepCloneSharingQueries(
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<ExpressionNode> expressionNodePool,
            ExpressionNode ast
    ) {
        final WindowExpression dst = windowExpressionPool.next();
        dst.of(null, ast, isIncludeIntoWildcard(), getColumnType());
        dst.setAlias(getAlias(), getAliasPosition());
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            dst.partitionBy.add(ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, partitionBy.getQuick(i)));
        }
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            dst.orderBy.add(ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, orderBy.getQuick(i)));
        }
        dst.orderByDirection.addAll(orderByDirection);
        dst.orderByNullsPos.addAll(orderByNullsPos);
        dst.anchorExpression = ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, anchorExpression);
        dst.anchorKind = anchorKind;
        dst.anchorPosition = anchorPosition;
        dst.anchorDailyTimeUs = anchorDailyTimeUs;
        dst.anchorDailyTimeZone = anchorDailyTimeZone;
        dst.anchorDailyTimeZonePosition = anchorDailyTimeZonePosition;
        dst.baseWindowName = baseWindowName;
        dst.baseWindowNamePosition = baseWindowNamePosition;
        dst.exclusionKind = exclusionKind;
        dst.exclusionKindPos = exclusionKindPos;
        dst.frameModePos = frameModePos;
        dst.framingMode = framingMode;
        dst.ignoreNulls = ignoreNulls;
        dst.nullsDescPos = nullsDescPos;
        dst.pendingSubsample = ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, pendingSubsample);
        dst.hasSubsampleSourceTimestamp = hasSubsampleSourceTimestamp;
        dst.subsamplePosition = subsamplePosition;
        dst.rowsHi = rowsHi;
        dst.rowsHiExpr = ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, rowsHiExpr);
        dst.rowsHiExprPos = rowsHiExprPos;
        dst.rowsHiExprTimeUnit = rowsHiExprTimeUnit;
        dst.rowsHiKind = rowsHiKind;
        dst.rowsHiKindPos = rowsHiKindPos;
        dst.rowsLo = rowsLo;
        dst.rowsLoExpr = ExpressionNode.deepCloneSharingQueries(expressionNodePool, windowExpressionPool, rowsLoExpr);
        dst.rowsLoExprPos = rowsLoExprPos;
        dst.rowsLoExprTimeUnit = rowsLoExprTimeUnit;
        dst.rowsLoKind = rowsLoKind;
        dst.rowsLoKindPos = rowsLoKindPos;
        dst.subsampleKeepFlag = subsampleKeepFlag;
        dst.windowName = windowName;
        dst.windowNamePosition = windowNamePosition;
        dst.resolvedWindowName = resolvedWindowName;
        return dst;
    }

    private WindowExpression copySpec(
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<ExpressionNode> expressionNodePool,
            ExpressionNode ast
    ) {
        final WindowExpression dst = windowExpressionPool.next();
        dst.of(getAlias(), ast);
        dst.setIncludeIntoWildcard(isIncludeIntoWildcard());
        dst.copySpecFrom(this, expressionNodePool);
        dst.ignoreNulls = this.ignoreNulls;
        dst.nullsDescPos = this.nullsDescPos;
        dst.baseWindowName = this.baseWindowName;
        dst.baseWindowNamePosition = this.baseWindowNamePosition;
        dst.windowName = this.windowName;
        dst.windowNamePosition = this.windowNamePosition;
        dst.resolvedWindowName = this.resolvedWindowName;
        dst.anchorKind = this.anchorKind;
        dst.anchorExpression = ExpressionNode.deepClone(expressionNodePool, anchorExpression);
        dst.anchorDailyTimeUs = this.anchorDailyTimeUs;
        dst.anchorDailyTimeZone = this.anchorDailyTimeZone;
        dst.anchorDailyTimeZonePosition = this.anchorDailyTimeZonePosition;
        dst.anchorPosition = this.anchorPosition;
        dst.subsampleKeepFlag = this.subsampleKeepFlag;
        dst.pendingSubsample = ExpressionNode.deepClone(expressionNodePool, pendingSubsample);
        dst.hasSubsampleSourceTimestamp = hasSubsampleSourceTimestamp;
        dst.subsamplePosition = subsamplePosition;
        return dst;
    }
}
