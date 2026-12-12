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

package io.questdb.griffin.bind;

import io.questdb.cairo.lv.LiveViewCheckpointContracts.DependencyKind;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.window.LiveViewCheckpointFunctionCompiler;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;

/**
 * The rules the windows of a live view's SELECT answer to, read on the windows as the binder binds them: those of an
 * ANCHOR, so that the code generator can build the anchor the refresh resets window state by, and those of the window
 * calls, so that the refresh can bound the out-of-order repair of the state the calls keep. The binder applies them to
 * a window before it binds a call over it, so that a reject, rather than an error of the function's factory, names the
 * call. No overload is chosen then, so the rules read the traits the factories of the call's name declare.
 */
final class LiveViewWindowRules {

    private LiveViewWindowRules() {
    }

    /**
     * The position of the ANCHOR of the second anchored window the WINDOW clause of a block declares, where the reject
     * of a block with more than one points, or -1 when it declares at most one. An inline window takes no ANCHOR, so
     * these are all the anchored windows of the block.
     */
    static int secondAnchorPosition(@NotNull LowerCaseCharSequenceObjHashMap<WindowExpression> windows) {
        final ObjList<CharSequence> names = windows.keys();
        boolean hasAnchor = false;
        for (int i = 0, n = names.size(); i < n; i++) {
            final WindowExpression window = windows.get(names.getQuick(i));
            if (window.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
                if (hasAnchor) {
                    return window.getAnchorPosition();
                }
                hasAnchor = true;
            }
        }
        return -1;
    }

    /**
     * Rejects at CREATE an anchored window whose anchor the code generator cannot build: the window must be the only
     * anchored window of its block, partition its rows by columns of its input and keep the default frame, which the
     * anchor resets. The code generator builds the anchor of a window in any block of the SELECT, so the rules apply to
     * the windows of a sub-query too. The binder applies them before it binds the value of the ANCHOR, which answers
     * to rules of its own.
     *
     * @param window               the window of a call, with its PARTITION BY bound
     * @param position             the position of the ANCHOR of the window
     * @param secondAnchorPosition the {@link #secondAnchorPosition} of the block
     * @param input                the input of the window
     */
    static void validateAnchor(
            @NotNull WindowSpec window,
            int position,
            int secondAnchorPosition,
            @NotNull OutputSchema input
    ) throws SqlException {
        final ObjList<BoundExpression> partitionBy = window.getPartitionBy();
        validateAnchoredWindow(window, position, partitionBy.size(), secondAnchorPosition);
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            final BoundExpression key = partitionBy.getQuick(i);
            if (!(key instanceof ColumnExpression column) || column.isCast()) {
                throw SqlException.$(key.getPosition(), "live view ANCHOR currently requires PARTITION BY to reference base columns directly");
            }
            assert input.getColumnIndexById(column.getColumnId()) > -1 : "a PARTITION BY key binds over the input of its window";
        }
    }

    /**
     * Rejects at CREATE a window call whose out-of-order repair the refresh cannot bound. In order:
     * <ul>
     *     <li>a named window must ORDER BY the designated timestamp, see {@link #validateNamedWindowOrder};</li>
     *     <li>an unanchored window over the default frame with a PARTITION BY keeps per-partition state for a
     *     partition count that grows without bound, so it needs an ANCHOR, unless the window orders its rows and the
     *     call is {@link #hasStatelessCurrentRowShape stateless}; an unordered default RANGE frame makes every row a
     *     peer of every other and compiles to the whole-partition {@code last_value}, which keeps a map after all;</li>
     *     <li>a call that {@link FunctionFactoryCache#isLookingAhead looks ahead}, as {@code lead()} does, reads rows
     *     the refresh has not seen yet;</li>
     *     <li>unanchored, a ranking function has no finite out-of-order influence: a late row shifts the rank of every
     *     row after it;</li>
     *     <li>unanchored, a frame starting at UNBOUNDED PRECEDING has none either: a late row joins the frame of every
     *     row after it. A call taking the {@link FunctionFactoryCache#isFrameEndValue frame-end value} respecting
     *     nulls, as {@code last_value} does, is the exception when the frame end bounds its state, see
     *     {@link #hasLaggingRowsEnd} and {@link #hasStatelessCurrentRowShape}.</li>
     * </ul>
     * An anchored window resets at each segment end, which bounds both of the last two. The rules read the bound
     * frame, so a named window reads as its definition, and an inherited one as the frame it inherits.
     *
     * @param window               the bound window of the call
     * @param functionName         the name of the call, as the statement spells it
     * @param functionFactoryCache the factories, whose traits tell the calls apart
     * @param input                the input of the window
     * @param position             the position of the call
     */
    static void validateCall(
            @NotNull WindowSpec window,
            @NotNull CharSequence functionName,
            @NotNull FunctionFactoryCache functionFactoryCache,
            @NotNull OutputSchema input,
            int position
    ) throws SqlException {
        final boolean isFrameEndValue = functionFactoryCache.isFrameEndValue(functionName);
        if (window.getWindowName() != null) {
            validateNamedWindowOrder(window, input, positionOfWindow(window, position));
        }
        if (!window.isAnchored() && window.getPartitionBy().size() > 0 && isDefaultFrame(window)
                && (window.getOrderByColumnIds().size() == 0 || !hasStatelessCurrentRowShape(isFrameEndValue, window))) {
            throw bareUnboundedWindow(positionOfWindow(window, position));
        }
        if (functionFactoryCache.isLookingAhead(functionName)) {
            throw SqlException.$(position, Chars.toLowerCaseAscii(functionName))
                    .put("() is not supported in live views; use lag() for lookback");
        }
        if (window.isAnchored()) {
            return;
        }
        if (functionFactoryCache.isPrefixCount(functionName)) {
            throw SqlException.$(position, "live view select cannot use ").put(functionName)
                    .put("() without an anchored WINDOW; it has no finite out-of-order influence boundary. ")
                    .put("Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
        }
        if (window.getRowsLoKind() == WindowExpression.PRECEDING && window.getRowsLo() == Long.MIN_VALUE
                && !hasLaggingRowsEnd(isFrameEndValue, window) && !hasStatelessCurrentRowShape(isFrameEndValue, window)) {
            throw SqlException.$(position, "live view select cannot use ").put(functionName)
                    .put("() over a frame starting at UNBOUNDED PRECEDING; it has no finite out-of-order influence boundary, ")
                    .put("so a late row would replay the whole history. ")
                    .put("Bound the frame, e.g. ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW, or add an ANCHOR to reset per segment, ")
                    .put("e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
        }
    }

    /**
     * Rejects a {@code RANGE W PRECEDING} frame ending at or below the current row that is not ordered by the
     * designated timestamp ascending, since its width would not bound a repair. Other RANGE shapes produce no finite
     * RANGE descriptor and keep their behavior.
     *
     * @param input    the input of the window
     * @param position the position of the window function's call
     */
    static void validateRange(
            @NotNull WindowSpec window,
            @NotNull CharSequence functionName,
            @NotNull FunctionFactoryCache functionFactoryCache,
            @NotNull OutputSchema input,
            int position
    ) throws SqlException {
        if (LiveViewCheckpointFunctionCompiler.dependencyKind(functionFactoryCache.isPrefixCount(functionName),
                functionFactoryCache.isFrameEndValue(functionName), window)
                == DependencyKind.RANGE_W_PRECEDING_BOUNDED_HI
                && !LiveViewCheckpointFunctionCompiler.isOrderedByDesignatedTimestampAsc(window, input)) {
            // ExpressionParser requires exactly one ORDER BY column of a RANGE frame with an offset
            assert window.getOrderByPositions().size() == 1 : "a RANGE offset without one ORDER BY column";
            throw SqlException.$(window.getOrderByPositions().getQuick(0),
                            "live view RANGE window function must ORDER BY the designated timestamp ASC [function=")
                    .put(functionName).put("()]");
        }
    }

    /**
     * Rejects at CREATE an anchored named window no window call reads by the rules {@link #validateAnchor} applies to
     * its definition, before {@link #validateUnreadWindow} rejects it for being unread. Its PARTITION BY does not bind,
     * since no call reads it.
     *
     * @param syntax               the window as its WINDOW clause defines it, with an ANCHOR
     * @param window               the frame of the window
     * @param secondAnchorPosition the {@link #secondAnchorPosition} of the block
     */
    static void validateUnreadAnchor(
            @NotNull WindowExpression syntax,
            @NotNull WindowSpec window,
            int secondAnchorPosition
    ) throws SqlException {
        validateAnchoredWindow(window, syntax.getAnchorPosition(), syntax.getPartitionBy().size(), secondAnchorPosition);
    }

    /**
     * Rejects at CREATE a named window no window call reads. Its ORDER BY answers to the rule of the named windows
     * calls read, see {@link #validateNamedWindowOrder}. An ANCHOR bounds the state of the calls over its window, so an
     * anchored window no call reads anchors nothing: the refresh would find no function to reset and fail every cycle
     * until the flush-retry budget invalidated the view. A window inheriting from it does not carry its ANCHOR. An
     * unanchored window over the default frame with a PARTITION BY keeps the bare-unbounded reject: only a call can
     * show that it keeps no per-partition state.
     *
     * @param name           the name the WINDOW clause gives the window
     * @param syntax         the window as its WINDOW clause defines it
     * @param window         the frame of the window and its ORDER BY columns, bound over {@code input}; neither its
     *                       PARTITION BY nor its ANCHOR binds, since no call reads them
     * @param selectPosition the position of the SELECT, where the reject of a window with neither ANCHOR, PARTITION BY
     *                       nor ORDER BY points
     * @param input          the input of the window
     */
    static void validateUnreadWindow(
            @NotNull CharSequence name,
            @NotNull WindowExpression syntax,
            @NotNull WindowSpec window,
            int selectPosition,
            @NotNull OutputSchema input
    ) throws SqlException {
        final int position = positionOfWindow(syntax, selectPosition);
        validateNamedWindowOrder(window, input, position);
        if (syntax.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
            throw SqlException.$(position, "live view anchored WINDOW '").put(name)
                    .put("' is not referenced by any window function; an ANCHOR bounds the state of the calls over its window, so it has nothing to reset. A window inheriting from it, e.g. WINDOW w2 AS (")
                    .put(name)
                    .put(" ORDER BY ts), does not carry its ANCHOR either - the call has to name it directly, e.g. OVER ")
                    .put(name);
        }
        if (syntax.getPartitionBy().size() > 0 && isDefaultFrame(window)) {
            throw bareUnboundedWindow(position);
        }
    }

    private static SqlException bareUnboundedWindow(int position) {
        return SqlException.$(position, "live view unbounded window must have an ANCHOR clause; bare unbounded windows are not supported. " +
                "Add an ANCHOR to bound per-partition state, e.g. ANCHOR EXPRESSION timestamp_floor('1d', ts)");
    }

    /**
     * Whether the call takes the frame-end value respecting nulls over a ROWS frame ending below the current row:
     * it emits the single row its frame end names and accumulates nothing, so its state is the rows between that end
     * and the current row however far back the frame starts, and a late row moves only the outputs those rows reach.
     * {@code EXCLUDE CURRENT ROW} is the same shape with the smallest lag: the runtime moves the frame end one row below
     * the current one. {@code IGNORE NULLS} scans back to the frame start like an accumulator, and a RANGE end is a
     * timestamp offset, which names no row for the state to be. {@code 0 PRECEDING} passes and compiles to the
     * {@link #hasStatelessCurrentRowShape stateless} family.
     */
    private static boolean hasLaggingRowsEnd(boolean isFrameEndValue, WindowSpec window) {
        assert window.getRowsHiKind() != WindowExpression.PRECEDING || window.getRowsHi() != Long.MIN_VALUE
                : "ExpressionParser refuses a frame ending at UNBOUNDED PRECEDING";
        return isFrameEndValue && !window.isIgnoreNulls()
                && window.getFramingMode() == WindowExpression.FRAMING_ROWS
                && (window.getRowsHiKind() == WindowExpression.PRECEDING
                || window.getRowsHiKind() == WindowExpression.CURRENT && window.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW);
    }

    /**
     * Whether the call takes the frame-end value respecting nulls over a frame ending at the current row: it reads
     * the argument off the row it is handed, so it keeps no state and a late row moves no output but its own, however
     * far back the frame starts. {@code EXCLUDE CURRENT ROW} moves the frame end one row back, which
     * {@link #hasLaggingRowsEnd} admits instead.
     */
    private static boolean hasStatelessCurrentRowShape(boolean isFrameEndValue, WindowSpec window) {
        return isFrameEndValue && !window.isIgnoreNulls()
                && window.getRowsHiKind() == WindowExpression.CURRENT
                && window.getExclusionKind() != WindowExpression.EXCLUDE_CURRENT_ROW;
    }

    /**
     * Whether the frame is the default one, {@code RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW}, spelled out or
     * left implicit.
     */
    private static boolean isDefaultFrame(WindowSpec window) {
        return window.getFramingMode() == WindowExpression.FRAMING_RANGE && window.isAnchorReset();
    }

    /**
     * Where a reject of the whole window points: at its ANCHOR, else at its first PARTITION BY or ORDER BY expression,
     * else at {@code position}.
     */
    private static int positionOfWindow(WindowSpec window, int position) {
        if (window.getAnchorPosition() > 0) {
            return window.getAnchorPosition();
        }
        if (window.getPartitionBy().size() > 0) {
            return window.getPartitionBy().getQuick(0).getPosition();
        }
        if (window.getOrderByPositions().size() > 0) {
            return window.getOrderByPositions().getQuick(0);
        }
        return position;
    }

    /**
     * {@link #positionOfWindow(WindowSpec, int)} of a window whose PARTITION BY and ANCHOR did not bind.
     */
    private static int positionOfWindow(WindowExpression window, int position) {
        if (window.getAnchorPosition() > 0) {
            return window.getAnchorPosition();
        }
        if (window.getPartitionBy().size() > 0) {
            return window.getPartitionBy().getQuick(0).position;
        }
        if (window.getOrderBy().size() > 0) {
            return window.getOrderBy().getQuick(0).position;
        }
        return position;
    }

    /**
     * The rules on the definition of an anchored window. The live view window runtime resets the partitions of one
     * anchor, keyed on the partition, so a block has one anchored window, which partitions its rows. A bounded frame
     * bounds the state itself and leaves the anchor nothing to reset.
     */
    private static void validateAnchoredWindow(WindowSpec window, int position, int partitionCount, int secondAnchorPosition)
            throws SqlException {
        if (secondAnchorPosition > -1) {
            throw SqlException.$(secondAnchorPosition, "live view supports at most one anchored WINDOW in V1");
        }
        if (partitionCount == 0) {
            throw SqlException.$(position, "live view anchored WINDOW requires PARTITION BY");
        }
        if (!isDefaultFrame(window)) {
            throw SqlException.$(position, "ANCHOR is incompatible with bounded frames; use a separate WINDOW without ANCHOR for ROWS / RANGE windows");
        }
    }

    /**
     * Rejects a named window that does not order its rows by the designated timestamp ascending, the order in which
     * the refresh reads the WAL rows. The rule reads the column the ORDER BY binds to, so an alias or a qualified name
     * of the designated timestamp passes; an expression binds to no column and does not. Over an input without a
     * designated timestamp the rule passes, and the check of the view's designated timestamp names what is missing.
     *
     * @param position where to report a window without ORDER BY
     */
    private static void validateNamedWindowOrder(WindowSpec window, OutputSchema input, int position) throws SqlException {
        final int timestampIndex = input.getTimestampIndex();
        if (timestampIndex < 0) {
            return;
        }
        final CharSequence timestampName = input.getColumnName(timestampIndex);
        final IntList positions = window.getOrderByPositions();
        if (positions.size() == 0) {
            throw SqlException.$(position, "live view named WINDOW must ORDER BY ").put(timestampName);
        }
        if (positions.size() > 1) {
            throw SqlException.$(positions.getQuick(1), "live view named WINDOW must ORDER BY a single column (")
                    .put(timestampName).put(')');
        }
        if (window.getOrderByColumnIds().getQuick(0) != input.getTimestampColumnId()) {
            throw SqlException.$(positions.getQuick(0), "live view named WINDOW must ORDER BY ").put(timestampName);
        }
        if (window.getOrderByDirections().getQuick(0) != SortDirection.ASCENDING) {
            throw SqlException.$(positions.getQuick(0), "live view named WINDOW must ORDER BY ").put(timestampName).put(" ASC");
        }
    }
}
